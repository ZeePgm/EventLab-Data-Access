#include "hbf_eventlab/data/ram_store.hpp"
#include "hbf_eventlab/data/ssd_store.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include <algorithm>
#include <chrono>
#include <fstream>
#include <iostream>
#include <map>

using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
namespace fs = std::filesystem;
namespace {
void check(bool ok,const char* reason) { if (!ok) throw std::runtime_error(reason); }
std::uint64_t wall() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}
ResolvedSimulationConfiguration config(const fs::path& fixtures) {
    std::ifstream ini(fixtures/"F-MODEL/small.ini");
    check(bool(ini),"missing model fixture");
    auto cfg=read_configuration(ini);
    cfg.host.writes=WriteCommandMode::Burst4096;
    cfg.host.hints=ReadHintMode::AllRegular;
    cfg.host.max_resident_fragments=128;
    cfg.host.retained_fragments=128;
    cfg.host.max_replay_passes=1;
    return resolve_configuration(cfg);
}
class Case {
public:
    Case(ByteStore& medium,const fs::path& fixtures,const fs::path& directory)
        : store(medium),out(directory),writes(store,WriteLimits{32768,16,2,256}),
          reads(store,writes,ReadLimits{1,64}),sim(config(fixtures)),stream(out/"client.tsv") {
        stream<<"wall_ns\ttick\tevent\tread_id\tread_jobs\tparent_slots\tresult_bytes\texternal_ready\textents\n";
        sim.set_data_port(reads);
        sim.set_completion_handler([this](const GlobalCompletion& done){ ++callbacks[done.result.id]; });
        std::ifstream file(fixtures/"F-BYTES/object-1-v17.bin",std::ios::binary);
        file.read(reinterpret_cast<char*>(page.data()),page.size());
        check(file.gcount()==dlu_bytes,"missing data fixture");
    }
    void run(const std::string& position) {
        const bool before=position=="before-queue",issued=position=="issued",
                   hidden=position=="ready-unpublished",unclaimed=position=="published-unclaimed",
                   consuming=position=="consuming";
        check(before||issued||hidden||unclaimed||consuming,"unknown position");
        preload(before);
        const GlobalRequestId id{2};
        if (issued) store.pause_after_issue(true);
        if (hidden) reads.hold_publication(id);
        const auto main=request(id.value,Op::Read);
        check(sim.try_submit(main).disposition==InputDisposition::Registered,"read admission");
        if (before) {
            check(!reads.read_io(id) && store.usage().outstanding_jobs==0,"worker already owns a job");
            log("before-queue",id);
            accept_cancel(id);
        }
        model_done(id);
        if (issued) {
            const auto job=reads.read_io(id);
            check(job && store.wait_issued(*job),"gate did not hold a worker-issued source read");
            log("issued-held",id);
            accept_cancel(id);
            const auto pinned=reads.read_io(id);
            check(pinned && pinned->session==job->session && pinned->generation==job->generation &&
                  pinned->slot==job->slot && store.usage().outstanding_jobs==1 &&
                  reads.outstanding_results()==1 && !reads.consume(id),"cancel prematurely reclaimed issued read");
            log("issued-still-owned",id);
            log("release-worker",id);
            store.pause_after_issue(false);
        }
        reads.drain_io();
        if (hidden) {
            check(reads.delivery_ready(id) && !reads.peek(id) && !reads.try_claim(id),"hidden result visible");
            log("ready-hidden",id);
            accept_cancel(id);
            reads.hold_publication({});
            reads.poll();
        }
        if (unclaimed || consuming) {
            check(reads.status(id)==ReadTicketState::Ready,"CPU publication missing");
            std::optional<ReadResultClaim> claim;
            if (consuming) {
                claim=reads.try_claim(id);
                check(claim && reads.peek(*claim),"missing claim");
                reads.publish(*claim);
                save("during-consumption",reads.peek(*claim)->bytes);
                log("consumer-reading",id);
            } else log("published-unclaimed",id);
            check(reads.cancel(id)==RequestCancel::TooLate,"published result revoked");
            check(sim.try_submit(request(3,Op::Read)).disposition==InputDisposition::Backpressured,
                  "occupied single consumer slot reused");
            log("consumer-slot-held",id);
            auto* result=claim ? reads.peek(*claim) : reads.peek(id);
            check(result && result->state==ReadTicketState::Ready,"published bytes lost after cancel");
            save("published",result->bytes);
            if (claim) {
                check(!reads.consume(id) && reads.consume(*claim) && !reads.consume(*claim),"claim last use");
            } else check(reads.consume(id),"unclaimed result consumption");
        } else {
            const auto* result=reads.peek(id);
            check(result && result->state==ReadTicketState::Cancelled && result->bytes.empty(),"invalid cancellation result");
            save("cancelled",result->bytes);
            check(reads.stats().external_ready==0 && reads.consume(id),"cancelled result delivered success");
        }
        check(!reads.consume(id) && reads.cancel(id)==RequestCancel::Unknown,"retired result still live");
        log("last-use",id);
        const auto next=request(3,Op::Read);
        check(sim.try_submit(next).disposition==InputDisposition::Registered,"single slot not reusable");
        check(reads.cancel(id)==RequestCancel::Unknown,"old cancellation addressed the reused slot");
        model_done(next.id);
        reads.drain_io();
        const auto* result=reads.peek(next.id);
        check(result && result->state==ReadTicketState::Ready && result->fragments.at(0).source==ReadSource::Cache,
              "cancel broke required Cache fill");
        save("next-cache",result->bytes);
        check(reads.consume(next.id),"next result consumption");
        log("drain-start",next.id);
        sim.close_input();
        const auto report=sim.run_to_completion();
        reads.drain_io();
        check(report.run.status==RunStatus::Completed && report.run.workload_success && report.run.host.drained() &&
              report.run.device.drained() && store.usage().outstanding_jobs==0 && !writes.tickets() &&
              !reads.outstanding_results() && !reads.result_bytes(),"request drain retained work");
        log("request-drain",next.id);
    }
private:
    GlobalRequest request(std::uint64_t id,Op op) const {
        GlobalRequest r{GlobalRequestId{id},op,GlobalByteAddress{op==Op::Write ? 0u : 192u},
                        op==Op::Write ? dlu_bytes : host_unit_bytes,17};
        r.not_before=Tick{checked_add(sim.now().value,1)};
        return r;
    }
    void preload(bool cancelled) {
        const auto r=request(1,Op::Write);
        check(writes.try_submit_page(sim,r,page.data(),page.size()).disposition==InputDisposition::Registered,
              "preload write admission");
        if (cancelled) {
            check(writes.cancel(r.id)==RequestCancel::Accepted && writes.cancel(r.id)==RequestCancel::AlreadyCancelled &&
                  writes.status(r.id)==WriteTicketState::Cancelled && !writes.take(r.id),"early write cancellation");
        }
        model_done(r.id);
        reads.drain_io();
        if (!cancelled) check(writes.cancel(r.id)==RequestCancel::TooLate,"committed write revoked");
        auto done=writes.take(r.id);
        check(done && done->state==(cancelled ? WriteTicketState::Cancelled : WriteTicketState::Committed) &&
              !writes.take(r.id) && writes.cancel(r.id)==RequestCancel::Unknown,"write terminal");
    }
    void accept_cancel(GlobalRequestId id) {
        check(reads.cancel(id)==RequestCancel::Accepted && reads.cancel(id)==RequestCancel::AlreadyCancelled &&
              reads.status(id)==ReadTicketState::Cancelled,"incorrect cancel verdict");
    }
    void model_done(GlobalRequestId id) {
        for (unsigned i=0; !callbacks.count(id);++i) {
            const auto next=sim.next_event_time();
            check(next && i<100000,"model callback timeout");
            sim.advance_before(Tick{checked_add(next->value,1)});
        }
        check(callbacks.at(id)==1,"duplicate callback");
    }
    void save(const char* name,const std::vector<std::uint8_t>& bytes) {
        std::ofstream file(out/(std::string(name)+".bin"),std::ios::binary);
        file.write(reinterpret_cast<const char*>(bytes.data()),bytes.size());
        file.close();
        check(bool(file),"payload artifact write failed");
    }
    void log(const char* event,GlobalRequestId id) {
        const auto u=store.usage();
        stream<<wall()<<'\t'<<sim.now().value<<'\t'<<event<<'\t'<<id.value<<'\t'
              <<u.outstanding_jobs<<'\t'<<reads.outstanding_results()<<'\t'<<reads.result_bytes()<<'\t'
              <<reads.stats().external_ready<<'\t'<<u.extents<<std::endl;
        check(bool(stream),"client audit failed");
    }
    ByteStore& store;
    fs::path out;
    WriteLifecycle writes;
    ReadLifecycle reads;
    SimulationSession sim;
    std::map<GlobalRequestId,unsigned> callbacks;
    std::ofstream stream;
    std::array<std::uint8_t,dlu_bytes> page{};
};
}
int main(int argc,char** argv) try {
    if (argc!=5) throw std::invalid_argument("requires BACKEND POSITION FIXTURE NEW-DIRECTORY");
    const fs::path out=argv[4];
    check(fs::create_directory(out),"new raw directory required");
    StoreConfig cfg;
    cfg.region_pages={8,8,16,2,2};
    cfg.jobs=cfg.buffers=cfg.working_pages=8;
    auto store=open_byte_store(argv[1],"Host",out/"backing",cfg,147456);
    if (const auto* ssd=dynamic_cast<const SsdStore*>(store.get())) {
        const auto& i=ssd->info();
        std::ofstream info(out/"direct.tsv");
        info<<"path\tvolume\tserial\tbytes\tlogical_sector\tphysical_sector\talignment\n"
            <<i.final_path.string()<<'\t'<<i.volume_guid_path.string()<<'\t'<<i.volume_serial<<'\t'
            <<i.file_bytes<<'\t'<<i.logical_sector_bytes<<'\t'<<i.physical_sector_bytes<<'\t'<<i.alignment_bytes<<'\n';
    }
    { Case session(*store,argv[3],out); session.run(argv[2]); }
    const auto start=wall();
    store->close();
    const auto u=store->usage();
    std::ofstream close(out/"close.tsv");
    close<<"extents\tjobs\tbuffers\tworking\toutstanding\tclose_ns\n"
         <<u.extents<<'\t'<<u.jobs<<'\t'<<u.buffers<<'\t'<<u.working_pages<<'\t'<<u.outstanding_jobs<<'\t'<<wall()-start<<'\n';
    check(!u.extents && !u.jobs && !u.buffers && !u.working_pages && !u.outstanding_jobs,"close retained credits");
    return 0;
} catch (const std::exception& ex) {
    std::cerr<<ex.what()<<'\n';
    return 1;
}
