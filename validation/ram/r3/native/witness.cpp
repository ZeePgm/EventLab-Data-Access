#include "hbf_eventlab/data/ram_store.hpp"
#include "hbf_eventlab/data/ssd_store.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <stdexcept>
using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
namespace fs=std::filesystem;
namespace {
using Page=std::array<std::uint8_t,4096>;
using Clock=std::chrono::steady_clock;
const PhysicalNandAddress p0{0,0,0,0,0,0}, p1{0,0,0,0,1,0};
const DluKey d0{0,LocalDlu{0}};
const ContentKey content{{0,0,0,0},17};
void need(bool test,const std::string& why) { if (!test) throw std::runtime_error(why); }
auto host_ns() { return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count(); }
Page load(const fs::path& fixture,unsigned version,unsigned page=0) {
    std::ifstream in(fixture/"F-BYTES"/("object-1-v"+std::to_string(version)+".bin"),std::ios::binary);
    in.seekg(page*4096);
    Page data;
    need(bool(in.read(reinterpret_cast<char*>(data.data()),data.size())),"fixture page");
    return data;
}
void dump(const fs::path& path,const std::uint8_t* data,std::size_t n) {
    std::ofstream out(path,std::ios::binary);
    out.write(reinterpret_cast<const char*>(data),n);
    out.close();
    need(bool(out),"archive bytes");
}
struct Trace {
    fs::path dir;
    std::ofstream stream;
    explicit Trace(const fs::path& path):dir(path),stream(dir/"witness.tsv") {
        stream<<"wall_ns\tevent\tid\ta\tb\tc\tdetail\n";
    }
    void emit(const char* event,std::uint64_t id=0,std::uint64_t a=0,std::uint64_t b=0,std::uint64_t c=0,
              const std::string& detail="") {
        stream<<host_ns()<<'\t'<<event<<'\t'<<id<<'\t'<<a<<'\t'<<b<<'\t'<<c<<'\t'<<detail<<std::endl;
        need(bool(stream),"witness trace");
    }
    void usage(const char* label,ByteStore& store) {
        const auto u=store.usage();
        emit(label,u.extents,u.jobs,u.buffers,u.working_pages,std::to_string(u.outstanding_jobs));
    }
};
SimulationConfiguration config(const fs::path& fixture,const std::string& scenario) {
    std::ifstream f(fixture/"F-MODEL"/"small.ini");
    auto cfg=read_configuration(f);
    cfg.host.hints=ReadHintMode::AllRegular;
    cfg.host.writes=scenario=="pending"?WriteCommandMode::Fragment64:WriteCommandMode::Burst4096;
    cfg.host.retained_fragments=scenario=="missing"?127:128;
    cfg.host.max_resident_fragments=128;
    cfg.host.max_replay_passes=1;
    if (scenario=="full" || scenario=="missing" || scenario=="mixed") cfg.faults.fail_sequence={1};
    return cfg;
}
struct Session {
    ByteStore& store;
    Trace& t;
    WriteLifecycle w;
    ReadLifecycle r;
    SimulationSession sim;
    std::map<GlobalRequestId,unsigned> calls;
    Session(ByteStore& media,Trace& tr,SimulationConfiguration cfg):store(media),t(tr),
      w(store,WriteLimits{32768,16,2,256}),r(store,w,ReadLimits{2,128}),sim(resolve_configuration(cfg)) {
        sim.set_data_port(r);
        sim.set_completion_handler([&](const GlobalCompletion& done){
            ++calls[done.result.id];
            t.emit("callback",done.result.id.value,sim.now().value,(unsigned)done.result.state,calls[done.result.id],done.result.reason);
        });
    }
    template<typename F> void until(F fn) {
        auto deadline=Clock::now()+std::chrono::seconds(10);
        while (!fn()) {
            auto next=sim.next_event_time();
            need(next.has_value() && Clock::now()<deadline,"model progress timeout");
            sim.advance_before(Tick{checked_add(next->value,1)});
        }
    }
    void done(unsigned id) { until([&]{return calls.count(GlobalRequestId{id})>0;}); }
    GlobalRequest request(unsigned id,Op op,unsigned at,unsigned bytes,unsigned v=0) {
        GlobalRequest req{GlobalRequestId{id},op,GlobalByteAddress{at},bytes,v};
        req.not_before=Tick{checked_add(sim.now().value,1)};
        return req;
    }
    void write(unsigned id,unsigned at,const std::uint8_t* src,unsigned bytes,unsigned v=17) {
        auto req=request(id,Op::Write,at,bytes,v);
        req.bytes_source=w.try_capture(src,bytes).value();
        need(sim.try_submit(req).disposition==InputDisposition::Registered,"write admission");
        t.emit("offer-write",id,at,bytes,v);
    }
    void read(unsigned id,unsigned at,unsigned version) {
        auto req=request(id,Op::Read,at,64);
        req.expected_content=version;
        need(sim.try_submit(req).disposition==InputDisposition::Registered,"read admission");
        t.emit("offer-read",id,at,64,version);
    }
    void write_result(unsigned id,WriteTicketState expected) {
        done(id);
        r.drain_io();
        auto result=w.take(GlobalRequestId{id});
        need(result && result->state==expected && calls.at(GlobalRequestId{id})==1 && !w.take(GlobalRequestId{id}),"write terminal");
        t.emit("write-terminal",id,(unsigned)expected);
    }
    void read_result(unsigned id,ReadTicketState expected) {
        done(id);
        r.drain_io();
        auto key=GlobalRequestId{id};
        auto result=r.peek(key);
        need(result && result->state==expected && calls.at(key)==1,"read terminal");
        t.emit("read-terminal",id,(unsigned)expected,result->bytes.size(),result->fragments.size(),result->reason);
        dump(t.dir/("read-"+std::to_string(id)+".bin"),result->bytes.data(),result->bytes.size());
        if (expected==ReadTicketState::Ready) {
            const auto& f=result->fragments.at(0);
            need(f.extent.has_value(),"missing source identity");
            t.emit("returned-extent",id,f.extent->session,f.extent->slot,f.extent->generation);
            t.emit("returned-source",id,(unsigned)f.source,f.generation.value,f.epoch);
        }
        need(r.consume(key) && !r.consume(key),"duplicate consumer");
        t.emit("consume",id);
    }
    void close(bool success) {
        sim.close_input();
        auto report=sim.run_to_completion();
        r.drain_io();
        need(report.run.status==RunStatus::Completed && report.run.host.drained() && report.run.device.drained()
             && report.run.workload_success==success && !w.tickets() && !r.outstanding_results(),"model/request drain");
        t.usage("request-drain",store);
        t.emit("retained",0,sim.host().retained().size(),w.captured_bytes(),r.result_bytes());
    }
};
void pending(Session& s,const fs::path& f) {
    auto a=load(f,17);
    {
        auto initial=s.request(1,Op::Write,0,64,17), suffix=s.request(4,Op::Write,64,4032,17);
        initial.bytes_source=s.w.try_capture(a.data(),64).value();
        suffix.bytes_source=s.w.try_capture(a.data()+64,4032).value();
        suffix.not_before=Tick{500000};
        need(s.sim.try_submit({initial,suffix}).disposition==InputDisposition::Registered,"bounded partial batch admission");
        s.t.emit("offer-write",1,0,64,17);
        s.t.emit("delayed-suffix",4,64,4032,500000);
    }
    s.until([&]{return bool(s.w.pending(d0));});
    s.r.drain_io();
    const auto admitted=s.w.pending(d0).value();
    s.t.emit("pending-owner",1,admitted.extent.id().slot,admitted.extent.id().generation,admitted.generation.value);
    s.read(2,0,17);
    s.read_result(2,ReadTicketState::Ready);
    s.read(3,64,17);
    s.read_result(3,ReadTicketState::ModelError);
    s.write_result(1,WriteTicketState::Committed);
    s.write_result(4,WriteTicketState::Committed);
    s.close(false);
}
void retire(Session& s,const fs::path& f,bool warm) {
    auto a=load(f,17), b=load(f,18);
    s.write(1,0,a.data(),4096);
    s.write_result(1,WriteTicketState::Committed);
    auto old=s.w.nand(p0)->extent.id();
    if(warm) {s.read(6,0,17);s.read_result(6,ReadTicketState::Ready);}
    const auto senses=s.sim.device().statistics().senses,hits=s.sim.device().statistics().cache_hits;
    s.r.hold_reads(true);
    s.read(2,64,17);
    s.done(2);
    need(!s.r.peek(GlobalRequestId{2}),"old read exposed under pre-action hold");
    s.t.emit("held-old-action",2,old.slot,old.generation,s.sim.device().statistics().senses-senses,
             std::to_string(s.sim.device().statistics().cache_hits-hits));
    s.write(3,0,b.data(),4096,18);
    s.write_result(3,WriteTicketState::Committed);
    auto latest=s.w.nand(p0).value();
    need(!s.sim.device().cache().contains(p0) && latest.extent.id()!=old,"old mapping remained active");
    s.t.emit("replacement",3,latest.extent.id().slot,latest.extent.id().generation,latest.epoch);
    s.read(4,64,18);
    s.done(4);
    need(!s.r.peek(GlobalRequestId{4}),"new read exposed before action");
    s.t.emit("release-reads",2);
    s.r.hold_reads(false);
    s.read_result(2,ReadTicketState::Ready);
    s.read_result(4,ReadTicketState::Ready);
    s.close(true);
}
void dual(Session& s,const fs::path& f) {
    auto a=load(f,17);
    s.write(1,0,a.data(),4096);
    s.write_result(1,WriteTicketState::Committed);
    s.store.pause_after_issue(true);
    s.read(2,64,17);
    s.until([&]{return bool(s.r.read_io(GlobalRequestId{2}));});
    const auto issued=s.r.read_io(GlobalRequestId{2}).value();
    need(s.store.wait_issued(issued),"worker issue gate");
    s.done(2);
    need(!s.r.peek(GlobalRequestId{2}),"publish before payload");
    s.t.emit("model-only",2,issued.session,issued.slot,issued.generation);
    const auto old=s.sim.host().results().at(GlobalRequestId{2});
    bool duplicate=false;
    try { s.r.global_finished(old,s.sim.now()); } catch(const std::logic_error&) { duplicate=true; }
    need(duplicate && !s.r.peek(old.id),"duplicate model terminal escaped");
    s.t.emit("duplicate-model-rejected",2);
    s.store.pause_after_issue(false);
    s.read_result(2,ReadTicketState::Ready);
    s.read(3,128,17);
    s.until([&]{return bool(s.r.read_io(GlobalRequestId{3}));});
    auto tick=s.sim.now();
    s.r.drain_io();
    need(!s.r.peek(GlobalRequestId{3}) && !s.calls.count(GlobalRequestId{3}) && tick==s.sim.now(),"publish before model");
    s.t.emit("payload-only",3,tick.value);
    s.r.global_finished(old,tick);
    need(!s.r.peek(old.id) && !s.r.peek(GlobalRequestId{3}),"old model callback resurrected retired request");
    s.t.emit("late-old-model",3,old.id.value);
    s.read_result(3,ReadTicketState::Ready);
    s.close(true);
}
Page direct(ByteStore& store,const StoreExtent& extent) {
    Page out;
    auto done=store.wait(store.try_read(extent).value(),out.data(),out.size());
    need(done.status==StoreStatus::Ok && done.actual_bytes==out.size(),"independent store read");
    return out;
}
void recovery(Session& s,const fs::path& f,bool missing,bool mixed,bool ram) {
    auto a=load(f,17), b=load(f,17,1), fresh=load(f,18);
    s.write(1,0,a.data(),4096);
    s.write_result(1,WriteTicketState::Committed);
    // The witness retains an actual data allocation. The model retains its own independent fragment records.
    auto old=s.w.nand(p0).value();
    s.t.emit("old-page-pinned",1,old.extent.id().slot,old.extent.id().generation,old.epoch);
    s.write(2,4096,b.data(),4096);
    s.until([&]{return s.w.stats().program_issued==2;});
    s.r.drain_io();
    need(!s.w.take(GlobalRequestId{2}) && s.w.stats().program_data_ready==2 && s.w.stats().program_finished==1,
         "candidate published before model authorization");
    s.t.emit("candidate-bytes-only",2,s.w.stats().program_data_ready,s.w.stats().program_finished,s.sim.now().value);
    for(unsigned page=0;page<2;++page) for(unsigned n=0;n<64;++n) {
        bool held=s.sim.host().retained().find(content,page,n).has_value();
        s.t.emit("retention-bit",2,page,n,held);
    }
    s.write_result(2,missing?WriteTicketState::ModelError:WriteTicketState::Committed);
    const auto& task=s.sim.host().recovery().tasks().at(content);
    const auto& stats=s.sim.host().statistics();
    s.t.emit("recovery-outcome",2,stats.replay_passes,stats.recovered_fragments,s.w.stats().program_issued,task.failure);
    auto residual=direct(s.store,old.extent);
    dump(s.t.dir/"old-residual.bin",residual.data(),residual.size());
    s.t.emit("old-page-read",1,old.extent.id().slot,old.extent.id().generation,old.epoch);
    if(!missing) {
        auto zero=s.w.nand(p0).value(), one=s.w.nand(p1).value();
        for(auto pair : {std::make_pair(0,zero),std::make_pair(1,one)}) {
            auto bytes=direct(s.store,pair.second.extent);
            dump(s.t.dir/("restored-"+std::to_string(pair.first)+".bin"),bytes.data(),bytes.size());
            s.t.emit("recovered-page",pair.first,pair.second.extent.id().slot,pair.second.extent.id().generation,pair.second.epoch);
        }
    } else need(!s.w.nand(p1) && task.failure=="MissingRecoveryData","residual page authorized missing recovery");
    // A subsequent independently legal write to the next logical block competes for snapshot credit.
    // Filling credit via bounded temporary captures also avoids pinning data in the recovery model.
    auto retry=s.request(11,Op::Write,16384,4096,18);
    std::vector<std::uint8_t> fill(4096,0x5a);
    std::vector<ByteSlice> blockers;
    while(auto part=s.w.try_capture(fill.data(),fill.size())) blockers.push_back(std::move(*part));
    s.t.emit("retry-full",11,s.w.captured_bytes(),s.w.tickets(),s.sim.now().value);
    need(s.w.try_submit_page(s.sim,retry,fresh.data(),fresh.size()).disposition==InputDisposition::Backpressured,
         "snapshot pressure did not reject next legal write");
    s.t.emit("retry-rejected",11,s.w.captured_bytes(),s.w.tickets(),s.sim.now().value);
    blockers.clear();
    need(s.w.try_submit_page(s.sim,retry,fresh.data(),fresh.size()).disposition==InputDisposition::Registered,
         "same legal write failed after space returned");
    s.t.emit("retry-admitted",11,retry.address.value,retry.bytes,retry.content);
    s.write_result(11,WriteTicketState::Committed);
    if(mixed) {
        s.t.usage("before-temporary",s.store);
        {
            auto temporary=s.store.allocate(StoreRegion::Temporary).value();
            auto scratch=s.store.try_working_page();
            need(bool(scratch),"temporary scratch");
            auto copy=s.store.try_copy(old.extent,temporary).value();
            need(s.store.wait(copy).status==StoreStatus::Ok,"temporary full-page copy");
            auto fetched=s.store.wait(s.store.try_read(temporary).value(),scratch->data(),scratch->size());
            need(fetched.status==StoreStatus::Ok && fetched.actual_bytes==4096,"temporary page read");
            dump(s.t.dir/"temporary.bin",scratch->data(),scratch->size());
            s.t.emit("temporary-page",copy.session,temporary.id().slot,temporary.id().generation,copy.generation);
            s.t.usage("temporary-held",s.store);
        }
        s.t.usage("temporary-released",s.store);
        auto key=GlobalRequestId{12};
        s.store.pause_after_issue(true);
        s.read(12,16384,18);
        s.until([&]{return bool(s.r.read_io(key));});
        auto armed=s.r.read_io(key).value();
        need(s.store.wait_issued(armed) && s.r.cancel(key)==RequestCancel::Accepted,"in-flight cancel");
        s.t.emit("mixed-cancel",12,armed.session,armed.slot,armed.generation);
        s.done(12);
        s.store.pause_after_issue(false);
        s.read_result(12,ReadTicketState::Cancelled);
        s.read(13,16448,18);
        s.read_result(13,ReadTicketState::Ready);
        s.r.inject_next_read(ram?StoreFault::Error:StoreFault::ShortRead);
        s.read(14,16512,18);
        s.read_result(14,ReadTicketState::BackendError);
    }
    old={};
    s.t.emit("witness-pin-released",1);
    s.close(!missing);
}
void write_error(Session& s,const fs::path& f,bool ram) {
    auto a=load(f,17);
    s.store.pause();
    s.w.inject_next_program(ram?StoreFault::Error:StoreFault::ShortWrite);
    s.write(1,0,a.data(),4096);
    s.done(1);
    need(s.w.status(GlobalRequestId{1})==WriteTicketState::AwaitPayload,"model write ignored payload");
    s.t.emit("write-model-only",1,s.sim.now().value);
    s.store.resume();
    s.write_result(1,WriteTicketState::BackendError);
    const auto stop=s.store.stop_reason().value();
    s.t.emit("store-error",1,(unsigned)stop.status,stop.expected_bytes,stop.actual_bytes);
    s.close(true);
}
void backend_error(Session& s,const fs::path& f,bool ram) {
    auto a=load(f,17);
    s.write(1,0,a.data(),4096);
    s.write_result(1,WriteTicketState::Committed);
    s.store.pause_after_issue(true);
    s.r.inject_next_read(ram?StoreFault::Error:StoreFault::ShortRead);
    s.read(2,0,17);
    s.until([&]{return bool(s.r.read_io(GlobalRequestId{2}));});
    auto job=s.r.read_io(GlobalRequestId{2}).value();
    need(s.store.wait_issued(job),"backend failure did not reach worker");
    s.done(2);
    need(!s.r.peek(GlobalRequestId{2}),"premature backend success");
    s.t.emit("failure-model-only",2,job.session,job.slot,job.generation);
    s.store.pause_after_issue(false);
    s.read_result(2,ReadTicketState::BackendError);
    const auto stop=s.store.stop_reason().value();
    s.t.emit("store-error",2,(unsigned)stop.status,stop.expected_bytes,stop.actual_bytes);
    s.close(true);
}
void stale(ByteStore& store,Trace& trace,const fs::path& f) {
    auto a=load(f,17), b=load(f,18);
    auto one=store.allocate(StoreRegion::Nand).value();
    const auto original=one.id();
    auto first=store.try_write(one,a.data()).value();
    need(store.wait(first).status==StoreStatus::Ok,"first terminal");
    auto data=direct(store,one);
    dump(trace.dir/"before.bin",data.data(),data.size());
    auto pin=one;
    need(!store.try_renew(one),"renewed live alias");
    pin={};
    need(store.try_renew(one) && one.id().slot==original.slot && one.id().generation>original.generation,"exact retired slot renewal");
    trace.emit("renewed",one.id().session,one.id().slot,original.generation,one.id().generation);
    store.pause();
    auto current=store.try_write(one,b.data()).value();
    auto wrong_session=current;
    ++wrong_session.session;
    for(auto bad:{first,wrong_session}) {
        bool rejected=false;
        try { (void)store.try_take(bad); } catch(const std::invalid_argument&) {rejected=true;}
        need(rejected && !store.cancel(bad) && !store.abandon(bad) && !store.try_take(current),"stale ticket affected replacement");
        trace.emit("stale-refused",bad.session,bad.slot,bad.generation,current.generation);
    }
    need(first.slot==current.slot && first.generation<current.generation,"job slot was not recycled");
    store.resume();
    need(store.wait(current).status==StoreStatus::Ok,"new terminal after stale notification");
    data=direct(store,one);
    dump(trace.dir/"after.bin",data.data(),data.size());
    trace.emit("fresh-terminal",current.session,current.slot,current.generation,one.id().generation);
}
}
int main(int argc,char** argv) try {
    need(argc==5,"BACKEND CASE FIXTURES NEW_DIR");
    std::string medium=argv[1], scenario=argv[2];
    fs::path fixture=argv[3], dir=argv[4];
    need(fs::create_directory(dir),"fresh directory required");
    Trace trace(dir);
    StoreConfig cap;
    cap.region_pages={8,8,16,2,2};
    cap.jobs=cap.buffers=cap.working_pages=8;
    std::unique_ptr<ByteStore> store;
    if(medium=="ram") store=std::make_unique<RamStore>(dir/"medium",cap,147456);
    else if(medium=="ssd") store=std::make_unique<SsdStore>(dir/"medium",cap);
    else throw std::invalid_argument("backend");
    trace.emit("open",store->session());
    if(scenario=="stale") stale(*store,trace,fixture);
    else {
        Session session(*store,trace,config(fixture,scenario));
        if(scenario=="pending") pending(session,fixture);
        else if(scenario=="cold" || scenario=="warm") retire(session,fixture,scenario=="warm");
        else if(scenario=="dual") dual(session,fixture);
        else if(scenario=="full" || scenario=="missing" || scenario=="mixed")
            recovery(session,fixture,scenario=="missing",scenario=="mixed",medium=="ram");
        else if(scenario=="backend-error") backend_error(session,fixture,medium=="ram");
        else if(scenario=="write-error") write_error(session,fixture,medium=="ram");
        else throw std::invalid_argument("scenario");
    }
    store->close();
    trace.usage("closed",*store);
    auto u=store->usage();
    need(!u.extents && !u.jobs && !u.buffers && !u.working_pages && !u.outstanding_jobs,"close retains owners");
    if(auto* ram=dynamic_cast<RamStore*>(store.get())) {
        auto m=ram->memory();
        need(!m.backing_bytes && !m.registered_bytes && !m.staging_bytes && !m.audit_failed,"RAM close retains allocations");
    }
    return 0;
} catch(const std::exception& e) { std::cerr<<e.what()<<'\n'; return 1; }
