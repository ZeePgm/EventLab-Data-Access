#include "hbf_eventlab/data/ram_store.hpp"
#include "hbf_eventlab/data/ssd_store.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include "hbf_eventlab/data/read_transfer_probe.hpp"
#include "ssd_test_support.hpp"
#include <atomic>
#include <thread>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif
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
struct MediumProbe final : ReadTransferProbe {
    ReadTransferObservation sample{};
    std::atomic<bool> entered{false}, released{false};
    bool qualified = false;
    void observe(ReadTransferObservation s) noexcept override {
        sample=s;
        entered.store(true,std::memory_order_release);
        while (!released.load(std::memory_order_acquire)) std::this_thread::yield();
    }
    unsigned event_state() const {
#ifdef _WIN32
        if (sample.completion_event) return WaitForSingleObject(sample.completion_event,0);
#endif
        return 0;
    }
};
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
    void run(const std::string& position,MediumProbe& probe) {
        struct Release {
            MediumProbe& probe;
            ~Release() { probe.released.store(true,std::memory_order_release); }
        } release{probe};
        const bool inside=position=="medium-active";
        const bool before=position=="before-queue",issued=position=="issued" || inside,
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
            if (inside) {
                store.pause_after_issue(false);
                const auto deadline=wall()+10'000'000'000ull;
                while (!probe.entered.load(std::memory_order_acquire))
                    check(wall()<deadline,"worker never entered actual medium");
                const auto s=probe.sample;
                check(s.destination && s.operation && s.bytes == 4096, "unexpected observed NAND request");
                const auto pre=wall();
                const auto pre_state=probe.event_state();
                const auto verdict=reads.cancel(id);
                const auto post_state=probe.event_state();
                const auto post=wall();
                check(verdict==RequestCancel::Accepted && reads.cancel(id)==RequestCancel::AlreadyCancelled &&
                      reads.status(id)==ReadTicketState::Cancelled,"in-medium cancel verdict");
                const char* observation = nullptr;
                switch (s.kind) {
                case ReadTransferKind::WindowsOverlapped:
                    observation = "windows-overlapped";
                    probe.qualified = s.completion_event && s.submit_error==997 && pre_state==258 && post_state==258;
                    break;
                case ReadTransferKind::RamPartialCopy:
                    observation = "ram-partial-copy";
                    check(!s.completion_event && s.copied == s.bytes/2, "invalid RAM midpoint");
                    probe.qualified = true;
                    save("partial-destination",{s.destination,s.destination+s.bytes});
                    break;
                case ReadTransferKind::LinuxSynchronous:
                    observation = "linux-pread-returned";
                    probe.qualified = !s.completion_event && !s.submit_error && s.copied==s.bytes && s.bytes==4096;
                    if (probe.qualified) save("pread-destination",{s.destination,s.destination+s.copied});
                    break;
                }
                const auto attempt=sim.try_submit(request(3,Op::Read));
                const auto prematurely_taken=store.try_take(*job).has_value();
                std::ofstream evidence(out/"medium.tsv");
                evidence<<"job\tslot\tsession\toffset\tbytes\tcopied\toperation\tdestination\tevent\tsubmit_error\tpre_state\tpost_state\tpre_ns\tpost_ns\tattempt_blocked\tjob_taken\tobservation\n"
                        <<job->generation<<'\t'<<job->slot<<'\t'<<job->session<<'\t'<<s.offset<<'\t'<<s.bytes<<'\t'<<s.copied<<'\t'
                        <<std::hex<<reinterpret_cast<std::uintptr_t>(s.operation)<<'\t'
                        <<reinterpret_cast<std::uintptr_t>(s.destination)<<'\t'
                        <<reinterpret_cast<std::uintptr_t>(s.completion_event)<<std::dec<<'\t'
                        <<s.submit_error<<'\t'<<pre_state<<'\t'<<post_state<<'\t'<<pre<<'\t'<<post<<'\t'
                        <<(attempt.disposition==InputDisposition::Backpressured)<<'\t'<<prematurely_taken<<'\t'<<observation<<'\n';
                check(attempt.disposition==InputDisposition::Backpressured && !prematurely_taken,
                      "in-medium job or parent reused before last use");
            } else accept_cancel(id);
            const auto pinned=reads.read_io(id);
            check(pinned && pinned->session==job->session && pinned->generation==job->generation &&
                  pinned->slot==job->slot && store.usage().outstanding_jobs==1 &&
                  reads.outstanding_results()==1 && !reads.consume(id),"cancel prematurely reclaimed issued read");
            log("issued-still-owned",id);
            log("release-worker",id);
            probe.released.store(true,std::memory_order_release);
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
        if (inside) {
            auto tail=request(4,Op::Read);
            tail.address=GlobalByteAddress{2048};
            tail.bytes=2048;
            check(sim.try_submit(tail).disposition==InputDisposition::Registered,"tail admission");
            model_done(tail.id);
            reads.drain_io();
            const auto* full=reads.peek(tail.id);
            check(full && full->state==ReadTicketState::Ready,"tail unavailable");
            save("completed-tail",full->bytes);
            check(reads.consume(tail.id),"tail not consumed");
        }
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
    auto probe=std::make_shared<MediumProbe>();
    const bool inside=std::string(argv[2])=="medium-active";
    if (inside) cfg.nand_read_probe=probe;
    auto store=open_byte_store(argv[1],"Host",out/"backing",cfg,147456);
    if (const auto* ssd=dynamic_cast<const SsdStore*>(store.get())) {
        const auto& i=ssd->info();
        std::ofstream info(out/"direct.tsv");
#ifdef __linux__
        info<<"path\tbytes\tdevice_id\tinode\tmemory_alignment_bytes\toffset_alignment_bytes\n"
            <<ssd_test::utf8_path(i.final_path)<<'\t'<<i.file_bytes<<'\t'<<i.device_id<<'\t'<<i.inode<<'\t'
            <<i.memory_alignment_bytes<<'\t'<<i.offset_alignment_bytes<<'\n';
#else
        info<<"path\tvolume\tserial\tbytes\tlogical_sector\tphysical_sector\talignment\n"
            <<ssd_test::utf8_path(i.final_path)<<'\t'<<ssd_test::utf8_path(i.volume_guid_path)<<'\t'<<i.volume_serial<<'\t'
            <<i.file_bytes<<'\t'<<i.logical_sector_bytes<<'\t'<<i.physical_sector_bytes<<'\t'<<i.alignment_bytes<<'\n';
#endif
    }
    { Case session(*store,argv[3],out); session.run(argv[2],*probe); }
    const auto start=wall();
    store->close();
    const auto u=store->usage();
    std::ofstream close(out/"close.tsv");
    close<<"extents\tjobs\tbuffers\tworking\toutstanding\tclose_ns\n"
         <<u.extents<<'\t'<<u.jobs<<'\t'<<u.buffers<<'\t'<<u.working_pages<<'\t'<<u.outstanding_jobs<<'\t'<<wall()-start<<'\n';
    check(!u.extents && !u.jobs && !u.buffers && !u.working_pages && !u.outstanding_jobs,"close retained credits");
    return inside && !probe->qualified ? 77 : 0;
} catch (const std::exception& ex) {
    std::cerr<<ex.what()<<'\n';
    return 1;
}
