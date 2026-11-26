#include "hbf_eventlab/runtime/simulation_session.hpp"
#include "hbf_eventlab/statistics/event_stream.hpp"
#ifdef RAM_LIVE
#include "hbf_eventlab/data/ram_store.hpp"
#include "hbf_eventlab/data/ssd_store.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include "ssd_test_support.hpp"
#endif
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
using namespace hbf_eventlab;
namespace fs=std::filesystem;

namespace {
void require(bool v,const char* msg) { if(!v) throw std::runtime_error(msg); }

ResolvedSimulationConfiguration settings(const fs::path& dir) {
    std::ifstream cfg(dir/"F-MODEL/small.ini");
    auto source=read_configuration(cfg);
    apply_configuration_override(source,"host.write_mode","burst4096");
    return resolve_configuration(source);
}

GlobalRequest make_request(std::uint64_t id,std::uint64_t offset,Tick offered,Tick admitted) {
    GlobalRequest r{GlobalRequestId{id},id==1?Op::Write:Op::Read,GlobalByteAddress{offset},id==1?4096ULL:64ULL};
    if (id==1) r.content=17;
    else r.expected_content=17;
    r.not_before=admitted;
    r.offered_at=offered;
    return r;
}

void finish(SimulationSession& sim, StatisticsEventStream& trace) {
    sim.close_input();
    const auto last=sim.run_to_completion();
    require(last.run.status==RunStatus::Completed && last.run.workload_success &&
            last.run.host.drained() && last.run.device.drained(),"incomplete model run");
    trace.finish(sim.now(),to_string(last.run.status));
}

#ifdef RAM_LIVE
void live(const std::string& backend,const fs::path& fixture,const fs::path& out) {
    namespace d=hbf_eventlab::data;
    d::StoreConfig cap;
    cap.region_pages={8,8,16,2,2};
    cap.jobs=cap.buffers=cap.working_pages=8;
    auto store=d::open_byte_store(backend,"Host",out/"backing.bin",cap,147456);
    if(backend=="physical-ssd") ssd_test::record(static_cast<const d::SsdStore&>(*store).info(),out/"backing.bin");
    std::ofstream log(out/"producer.tsv");
    log<<"event\tparent\toffset\toffered\trequested\tbefore\tafter\taccepted_at_floor\n";
    log.exceptions(std::ios::badbit|std::ios::failbit);
    {
        d::WriteLifecycle writes(*store,{32768,16,2,256});
        d::ReadLifecycle reads(*store,writes,{1,128});
        std::ofstream output(out/"online.jsonl",std::ios::binary);
        StatisticsEventStream trace(output);
        SimulationSession sim(settings(fixture),&trace);
        sim.set_data_port(reads);
        auto event=[&](const char* what, std::uint64_t id, std::uint64_t addr, std::uint64_t offered,
                       std::uint64_t requested,std::uint64_t before,std::uint64_t after,bool floor=true) {
            log<<what<<'\t'<<id<<'\t'<<addr<<'\t'<<offered<<'\t'<<requested<<'\t'<<before<<'\t'<<after<<'\t'<<floor<<'\n';
        };
        auto submit=[&](std::uint64_t id,std::uint64_t off,Tick first,bool expect) {
            auto req=make_request(id,off,first,sim.now());
            if(id==1) {
                std::ifstream stream(fixture/"F-BYTES/object-1-v17.bin",std::ios::binary);
                std::array<std::uint8_t,4096> caller{};
                require(bool(stream.read(reinterpret_cast<char*>(caller.data()),caller.size())),"input page");
                req.bytes_source=writes.try_capture(caller.data(),caller.size()).value();
            }
            auto res=sim.try_submit(req);
            event(res.disposition==InputDisposition::Registered?"accepted":"backpressured",id,off,first.value,
                  req.not_before.value,sim.now().value,sim.now().value);
            require(res.disposition==(expect?InputDisposition::Registered:InputDisposition::Backpressured),"unexpected admission");
        };
        auto advance=[&](std::uint64_t tick) {
            auto before=sim.now();
            auto res=sim.advance_before(Tick{tick});
            event("advance",0,0,0,tick,before.value,sim.now().value,res.accepts_at_floor);
            require(sim.now().value==tick && res.accepts_at_floor,"crossed known arrival or closed its Tick");
        };
        auto consume=[&](std::uint64_t id) {
            reads.drain_io();
            const auto* r=reads.peek(GlobalRequestId{id});
            require(r && r->state==d::ReadTicketState::Ready && r->bytes.size()==64,"missing retained result");
            auto value=r->bytes.at(8);
            std::ofstream bytes(out/("read-"+std::to_string(id)+".bin"),std::ios::binary);
            bytes.write(reinterpret_cast<const char*>(r->bytes.data()),r->bytes.size());
            require(reads.consume(GlobalRequestId{id}),"consuming slot");
            event("ack",id,0,0,sim.now().value,sim.now().value,sim.now().value);
            return value;
        };
        submit(1,0,Tick{0},true);
        advance(2000000);
        reads.drain_io();
        require(writes.take(GlobalRequestId{1})->state==d::WriteTicketState::Committed,"init did not commit");
        event("write-ack",1,0,0,sim.now().value,sim.now().value,sim.now().value);
        submit(2,0,sim.now(),true);
        submit(3,64,sim.now(),false);
        advance(2500000);
        submit(3,64,Tick{2000000},false);
        const auto next=128ULL+64ULL*(consume(2)%4);
        submit(3,64,Tick{2000000},true);
        submit(4,next,sim.now(),false);
        advance(3000000);
        consume(3);
        submit(4,next,Tick{2500000},true);
        event("close",0,0,0,sim.now().value,sim.now().value,sim.now().value);
        finish(sim,trace);
        consume(4);
        require(!writes.tickets() && !reads.outstanding_results() && !store->usage().outstanding_jobs,"host request drain");
    }
    store->close();
    require(!store->usage().extents,"host close");
}
#else
// Accept only the recorded producer input. No medium, physical result, or timing frontend
// is linked to this target. Rejected offers and post-result ACKs do not enter core.
void replay(const fs::path& producer,const fs::path& fixture,const fs::path& out) {
    std::ifstream input(producer);
    std::ofstream output(out/"online.jsonl",std::ios::binary);
    StatisticsEventStream trace(output);
    SimulationSession sim(settings(fixture),&trace);
    std::string line;
    std::getline(input,line);
    bool closed=false;
    while(std::getline(input,line)) {
        std::istringstream fields(line);
        std::string event;
        std::uint64_t id,off,offered,requested,before,after,floor;
        require(bool(fields>>event>>id>>off>>offered>>requested>>before>>after>>floor),"bad producer row");
        if(event=="advance") {
            require(before==sim.now().value && before<=requested,"replay time discontinuity");
            auto report=sim.advance_before(Tick{requested});
            require(report.input_floor.value==after && report.accepts_at_floor==bool(floor),"exclusive boundary differs");
        } else if(event=="accepted") {
            auto req=make_request(id,off,Tick{offered},Tick{requested});
            require(sim.now().value==before && sim.try_submit(req).disposition==InputDisposition::Registered,"replay admission differs");
        } else if(event=="close") {
            finish(sim,trace);
            closed=true;
        } else require(event=="ack" || event=="backpressured" || event=="write-ack","unknown input");
    }
    require(closed,"replay lacks close");
}
#endif
}
int main(int argc,char** argv) try {
    require(argc==4,"expected backend or producer.tsv, fixture, output directory");
#ifdef RAM_LIVE
    live(argv[1],argv[2],argv[3]);
#else
    replay(argv[1],argv[2],argv[3]);
#endif
    return 0;
} catch(const std::exception& e) { std::cerr<<e.what()<<'\n'; return 5; }
