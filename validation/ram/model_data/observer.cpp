#include "hbf_eventlab/data/ssd_store.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#ifdef MODEL_OBSERVER_HAS_RAM
#include "hbf_eventlab/data/ram_store.hpp"
#endif
#include <algorithm>
#include <chrono>
#include <fstream>
#include <iostream>
#include <map>

namespace fs = std::filesystem;
using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
namespace {

void require(bool ok, const std::string& reason) { if (!ok) throw std::runtime_error(reason); }
std::uint64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

std::vector<std::uint8_t> load(const fs::path& file) {
    std::ifstream stream(file,std::ios::binary);
    require(bool(stream),"cannot open fixture "+file.string());
    std::vector<std::uint8_t> bytes{std::istreambuf_iterator<char>(stream),std::istreambuf_iterator<char>()};
    require(bytes.size()==2*dlu_bytes,"input fixture must have two pages");
    return bytes;
}

void save(const fs::path& file, const std::uint8_t* data, std::size_t bytes) {
    std::ofstream out(file,std::ios::binary);
    out.write(reinterpret_cast<const char*>(data),bytes);
    out.close();
    require(bool(out),"could not write result bytes");
}

ResolvedSimulationConfiguration configuration(const fs::path& fixture) {
    std::ifstream input(fixture/"F-MODEL"/"small.ini");
    auto cfg=read_configuration(input);
    cfg.host.writes=WriteCommandMode::Burst4096;
    cfg.host.hints=ReadHintMode::AllRegular;
    cfg.host.max_resident_fragments=128;
    cfg.host.retained_fragments=128;
    cfg.host.max_replay_passes=1;
    return resolve_configuration(cfg);
}

struct Borrowed final : ByteSource {
    const std::uint8_t* bytes;
    explicit Borrowed(const std::uint8_t* data):bytes(data){}
    std::uint64_t size() const noexcept override {return dlu_bytes;}
};

class Observer {
public:
    Observer(ByteStore& store,const fs::path& fixture,const fs::path& output):
        store_(store),out_(output),writes_(store,WriteLimits{32768,16,2,256}),reads_(store,writes_,ReadLimits{2,128}),
        sim_(configuration(fixture)),events_(output/"client.tsv"),fragments_(output/"results.tsv") {
        events_<<"host_ns\ttick\tevent\tid\taddress\tbytes\textents\tjobs\tbuffers\tworking_pages\toutstanding\taccepted";
#ifdef MODEL_OBSERVER_HAS_RAM
        events_<<"\tcaptured_bytes\tresult_slots\tresult_bytes";
#endif
        events_<<'\n';
        fragments_<<"id\trequest_offset\tcommand\tsource\tgeneration\tepoch\tallocation_slot\tallocation_generation\n";
        sim_.set_data_port(reads_);
        sim_.set_completion_handler([this](const GlobalCompletion& done) {
            ++callbacks_[done.result.id];
            trace("model-callback",done.result.id.value);
        });
    }
    void trace(const char* event,std::uint64_t id,std::uint64_t address=0,std::size_t bytes=0) {
        const auto s=store_.usage();
        events_<<now_ns()<<'\t'<<sim_.now().value<<'\t'<<event<<'\t'<<id<<'\t'<<address<<'\t'<<bytes
               <<'\t'<<s.extents<<'\t'<<s.jobs<<'\t'<<s.buffers<<'\t'<<s.working_pages<<'\t'<<s.outstanding_jobs
               <<'\t'<<sim_.device().statistics().accepted;
#ifdef MODEL_OBSERVER_HAS_RAM
        events_<<'\t'<<writes_.captured_bytes()<<'\t'<<reads_.outstanding_results()<<'\t'<<reads_.result_bytes();
#endif
        events_<<'\n';
    }
    void write(std::uint64_t id,std::uint64_t address,std::uint64_t version,const std::uint8_t* input,bool first) {
        auto r=request(id,Op::Write,address,dlu_bytes,version);
        std::vector<std::uint8_t> caller(input,input+dlu_bytes);
        if(first) {
            // A non-owning producer deliberately attempts to pass a caller address to the model port.
            auto bad=r;
            bad.bytes_source={std::make_shared<Borrowed>(caller.data()),0,dlu_bytes};
            bool rejected=false;
            try { (void)sim_.try_submit(bad); }
            catch(const std::invalid_argument&) { rejected=true; }
            require(rejected,"foreign borrowed bytes were accepted");
            trace("borrowed-rejected",id);
            std::vector<std::uint8_t> filler(32768,0x5b);
            auto full=writes_.try_capture(filler.data(),filler.size());
            require(full.has_value(),"failed to fill capture quota");
            trace("capture-full",id);
            auto refused=writes_.try_submit_page(sim_,r,caller.data(),caller.size());
            require(refused.disposition==InputDisposition::Backpressured,"capture limit did not reject");
            trace("capture-backpressured",id);
            full.reset();
        }
        store_.pause();
        auto own=writes_.try_capture(caller.data(),caller.size());
        require(own.has_value(),"capture refused");
        trace("capture-complete",id,address,dlu_bytes);
        std::fill(caller.begin(),caller.end(),0xe3);
        if(first) save(out_/"borrowed-after-overwrite.bin",caller.data(),caller.size());
        std::vector<std::uint8_t>().swap(caller);
        trace("caller-freed",id,address,dlu_bytes);
        r.bytes_source=std::move(*own);
        require(sim_.try_submit(r).disposition==InputDisposition::Registered,"write admission refused");
        r.bytes_source={};
        model_done(id);
        require(writes_.status(r.id)==WriteTicketState::AwaitPayload,"model completed without waiting for bytes");
        trace("release-actual-actions",id,address,dlu_bytes);
        store_.resume();
        reads_.drain_io();
        const auto result=writes_.take(r.id);
        require(result && result->state==WriteTicketState::Committed && !writes_.take(r.id),"write terminal not unique");
        trace("write-committed",id,address,dlu_bytes);
    }
    GlobalRequest offer(std::uint64_t id,std::uint64_t address,std::uint64_t bytes) {
        auto r=request(id,Op::Read,address,bytes,0);
        require(sim_.try_submit(r).disposition==InputDisposition::Registered,"read refused");
        trace("read-accepted",id,address,bytes);
        return r;
    }
    void read(std::uint64_t id,std::uint64_t address,std::size_t bytes) {
        auto r=offer(id,address,bytes);
        model_done(id);
        reads_.drain_io();
        consume(r);
    }
    void out_of_order(std::uint64_t id) {
        // Both touch the already-filled page. Hold the first physical child while the second can progress.
        reads_.hold_read(GlobalRequestId{id});
        auto first=offer(id,4096,64);
        auto second=offer(id+1,4160,64);
        model_done(id);
        model_done(id+1);
        reads_.drain_io();
        require(!reads_.peek(first.id) && reads_.peek(second.id),"out-of-order actual completion not observed");
        auto third=request(id+2,Op::Read,4224,64,0);
        trace("result-full",id+2);
        require(sim_.try_submit(third).disposition==InputDisposition::Backpressured,"result limit not enforced");
        trace("result-backpressured",id+2);
        consume(second);
        require(sim_.try_submit(third).disposition==InputDisposition::Registered,"retry refused");
        trace("result-retry-registered",id+2);
        reads_.hold_read({});
        model_done(id+2);
        reads_.drain_io();
        consume(first);
        consume(third);
    }
    void close() {
        sim_.close_input();
        auto report=sim_.run_to_completion();
        reads_.drain_io();
        require(report.run.status==RunStatus::Completed && report.run.workload_success &&
                report.run.host.drained() && report.run.device.drained() && writes_.tickets()==0 &&
                store_.usage().outstanding_jobs==0,"request-drain failed");
        trace("request-drain",0);
    }
private:
    GlobalRequest request(std::uint64_t id,Op op,std::uint64_t at,std::size_t bytes,std::uint64_t version) const {
        GlobalRequest r{GlobalRequestId{id},op,GlobalByteAddress{at},bytes,version};
        r.not_before=Tick{checked_add(sim_.now().value,1)};
        return r;
    }
    void model_done(std::uint64_t id) {
        const auto key=GlobalRequestId{id};
        for (unsigned n=0;callbacks_.find(key)==callbacks_.end();++n) {
            auto next=sim_.next_event_time();
            require(next && n<100000,"model did not reach callback "+std::to_string(id));
            sim_.advance_before(Tick{checked_add(next->value,1)});
        }
        require(callbacks_.at(key)==1,"duplicate model callback");
    }
    void consume(const GlobalRequest& r) {
        const auto* ready=reads_.peek(r.id);
        require(ready && ready->state==ReadTicketState::Ready && ready->bytes.size()==r.bytes,
                "incomplete or failed parent "+std::to_string(r.id.value));
        save(out_/("read-"+std::to_string(r.id.value)+".bin"),ready->bytes.data(),ready->bytes.size());
        for (const auto& f:ready->fragments) {
            require(f.extent && f.status==ReadStatus::Success,"missing source fragment");
            fragments_<<r.id.value<<'\t'<<f.request_offset<<'\t'<<f.command.value<<'\t'<<static_cast<unsigned>(f.source)
                      <<'\t'<<f.generation.value<<'\t'<<f.epoch<<'\t'<<f.extent->slot<<'\t'<<f.extent->generation<<'\n';
        }
        require(reads_.consume(r.id) && !reads_.consume(r.id),"result consumed twice");
        trace("consumed",r.id.value,r.address.value,r.bytes);
    }
    ByteStore& store_;
    fs::path out_;
    WriteLifecycle writes_;
    ReadLifecycle reads_;
    SimulationSession sim_;
    std::map<GlobalRequestId,unsigned> callbacks_;
    std::ofstream events_,fragments_;
};

void execute(ByteStore& store,const fs::path& fixtures,const fs::path& out,unsigned object) {
    Observer session(store,fixtures,out);
    for(unsigned version:{17u,18u}) {
        const auto data=load(fixtures/"F-BYTES"/("object-"+std::to_string(object)+"-v"+std::to_string(version)+".bin"));
        const unsigned id=(version-17)*100+1;
        session.write(id,0,version,data.data(),version==17);
        session.write(id+1,4096,version,data.data()+4096,false);
        session.read(id+2,0,4096);
        session.read(id+20,0,4096);
        session.read(id+3,4096,4096);
        session.read(id+21,4096,4096);
        session.read(id+4,4032,128);
        session.read(id+5,4096,64);
        session.out_of_order(id+6);
    }
    session.close();
}
}

int main(int argc,char** argv) try {
    if(argc!=5)throw std::invalid_argument("expected backend, fixture data directory, new output directory, object");
    const std::string backend=argv[1];
    const fs::path fixtures=argv[2],out=argv[3];
    const unsigned object=static_cast<unsigned>(std::stoul(argv[4]));
    require(object==1 || object==2,"unsupported object");
    require(fs::create_directory(out),"fresh output directory required");
    StoreConfig config;
    config.region_pages={8,8,16,2,2};
    config.jobs=config.buffers=config.working_pages=8;
    if(backend=="ssd") {
        SsdStore store(out/"backing",config);
        execute(store,fixtures,out,object);
        store.close();
    }
#ifdef MODEL_OBSERVER_HAS_RAM
    else if(backend=="ram") {
        RamStore store(out/"backing",config,147456);
        execute(store,fixtures,out,object);
        store.close();
        const auto usage=store.usage();
        const auto mem=store.memory();
        std::ofstream report(out/"close.tsv");
        report<<"extents\tjobs\tbuffers\tworking\tbacking_bytes\tstaging_bytes\tpeak_backing_bytes\n"
              <<usage.extents<<'\t'<<usage.jobs<<'\t'<<usage.buffers<<'\t'<<usage.working_pages<<'\t'
              <<mem.backing_bytes<<'\t'<<mem.staging_bytes<<'\t'<<mem.peak_backing_bytes<<'\n';
        require(!usage.extents && !usage.jobs && !usage.buffers && !usage.working_pages &&
                !mem.backing_bytes && !mem.staging_bytes,"RAM close retained session allocations");
    }
#endif
    else throw std::invalid_argument("unsupported backend");
    return 0;
} catch(const std::exception& e) {
    std::cerr<<e.what()<<'\n';
    return 1;
}
