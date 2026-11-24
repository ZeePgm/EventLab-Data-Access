#pragma once
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include "ssd_test_support.hpp"
#include <algorithm>

namespace ssd_quota_test {
using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
using ssd_test::Page;
using ssd_test::require;

inline bool same_usage(SsdUsage a, SsdUsage b) {
    return a.extents==b.extents && a.jobs==b.jobs && a.buffers==b.buffers &&
           a.working_pages==b.working_pages && a.outstanding_jobs==b.outstanding_jobs;
}

enum class Limit { Retention, Nand, Untaken };
inline void check_idle_owners(const std::filesystem::path& root,const Page& a,const Page& b,
                              Limit limit,bool read_port) {
    const char* kind=limit==Limit::Retention?"retention":limit==Limit::Nand?"nand":"untaken";
    const auto file=ssd_test::fresh_file(root,std::string("p5-owner-")+kind+(read_port?"-composite":"-write"));
    SsdConfig cfg;
    cfg.jobs=cfg.buffers=cfg.working_pages=2;
    cfg.region_pages={limit==Limit::Nand?2u:1u,1u,(limit==Limit::Nand?1u:2u)+unsigned(read_port),2,1};
    SsdStore store(file,cfg);
    ssd_test::record(store.info(),file);
    WriteLifecycle writes(store);
    std::optional<ReadLifecycle> reads;
    SimulationConfiguration config;
    config.device.geometry.host_channels=1;
    config.host.retained_fragments=limit==Limit::Retention?64:0;
    config.host.writes=WriteCommandMode::Burst4096;
    SimulationSession sim(resolve_configuration(config));
    if (read_port) {
        reads.emplace(store,writes);
        sim.set_data_port(*reads);
    } else sim.set_data_port(writes);
    auto request=[&](unsigned id,unsigned content,const Page& value){
        GlobalRequest r{GlobalRequestId{id},Op::Write,{},4096,content};
        r.not_before=Tick{checked_add(sim.now().value,1)};
        r.bytes_source=writes.try_capture(value.data(),value.size()).value();
        return r;
    };
    const auto old=request(1,17,a);
    auto external=store.allocate(SsdRegion::Pending).value();
    require(sim.try_submit(old).disposition==InputDisposition::Backpressured && !sim.next_event_time(),
            "an external extent lease was wrongly classified permanent");
    external={};
    require(sim.try_submit(old).disposition==InputDisposition::Registered,"old owner fixture cannot initialize");
    sim.advance_until_yield();
    writes.drain_io();
    auto newer=request(2,18,b);
    const auto before=store.usage();
    if(limit==Limit::Untaken)
        require(sim.try_submit(newer).disposition==InputDisposition::Backpressured &&
                same_usage(before,store.usage()) && !sim.next_event_time(),
                "an unconsumed old ticket became a permanent owner");
    const auto first=writes.take(old.id);
    require(first && first->state==WriteTicketState::Committed,"first owner was never committed");
    if(limit==Limit::Untaken) {
        require(sim.try_submit(newer).disposition==InputDisposition::Registered,"taking old input did not permit retry");
        sim.close_input();
        require(sim.run_to_completion().run.workload_success,"released input changed the model outcome");
        writes.drain_io();
        const auto second=writes.take(newer.id);
        require(second && second->state==WriteTicketState::Committed,"retried version not committed");
    } else {
        const auto idle=store.usage();
        BlockReservation reservation;
        for(unsigned trial=0;trial<2;++trial) {
            require(sim.try_submit(newer).disposition==InputDisposition::TooLarge &&
                    writes.reserve_block({DluKey{0,LocalDlu{0}}},18,reservation)==InputDisposition::TooLarge &&
                    !sim.next_event_time() && same_usage(idle,store.usage()) &&
                    !sim.host().results().count(newer.id),"idle owner floor caused a permanent retry or partial registration");
        }
    }
    auto current=writes.nand({0,0,0,0,0,0}).value();
    auto job=store.try_read(current.extent).value();
    Page bytes{};
    require(store.wait(job,bytes.data(),bytes.size()).status==SsdStatus::Ok &&
            bytes==(limit==Limit::Untaken?b:a),"admission altered the model's published physical bytes");
    std::cout<<"idle owner "<<kind<<" composite="<<read_port<<" retained="
             <<sim.host().storage().retained<<" physical publication verified\n";
}

inline void quota_contract(const std::filesystem::path& file,const std::filesystem::path& fixtures) {
    const auto bytes = ssd_test::oracle(fixtures,"page-0-v17.bin");
    Page first{};
    std::copy_n(bytes.begin(),host_unit_bytes,first.begin());
    const auto bit = std::uint64_t{1};
    const DluKey dlu{0,LocalDlu{0}};
    std::uint64_t first_offset = 0, last_offset = 0;
    {
        SsdConfig capacity;
        capacity.region_pages = {2,2,4,4,2};
        capacity.jobs = capacity.buffers = capacity.working_pages = 2;
        SsdStore store(file,capacity);
        ssd_test::record(store.info(),file);
        WriteLifecycle writes(store);
        ReadLifecycle reads(store,writes,ReadLimits{2,128});
        SimulationConfiguration cfg;
        cfg.device.geometry.host_channels = 2;
        cfg.address.interleave_bytes = 4096;
        cfg.host.max_timeout_retries = 0;
        cfg.host.writes = WriteCommandMode::Fragment64;
        SimulationSession sim(resolve_configuration(cfg));
        sim.set_data_port(reads);
        const auto write = [&](std::uint64_t id, std::uint64_t address,
                               const std::uint8_t* input, std::size_t length){
            GlobalRequest r{GlobalRequestId{id},Op::Write,GlobalByteAddress{address},length,17};
            r.bytes_source = writes.try_capture(input,length).value();
            return r;
        };
        {
            std::vector<GlobalRequest> impossible{write(1,0,bytes.data(),4096),
                write(2,4096,bytes.data(),4096),{GlobalRequestId{3},Op::Read,{},64}};
            const auto before = store.usage();
            require(sim.try_submit(impossible).disposition==InputDisposition::TooLarge &&
                    same_usage(store.usage(),before) && !writes.tickets() && sim.host().results().empty() &&
                    !sim.next_event_time(),"mixed batch with three concurrent resource obligations partially registered");
        }
        {
            auto head=write(1,0,bytes.data(),64);
            auto tail=write(2,64,bytes.data()+64,4032);
            tail.not_before=Tick{500000};
            require(sim.try_submit({head,tail}).disposition==InputDisposition::Registered,
                    "full immutable input page could not be registered");
        }
        // Both Global payloads are captured, but the model will only receive
        // the head before tick 500000. Materialize Input now so its 63 valid,
        // nonzero tail fragments can detect an unmasked physical copy.
        reads.drain_io();
        store.pause_after_issue(true);
        sim.advance_before(Tick{100000});
        const auto snapshot=writes.pending_io(dlu);
        require(snapshot && store.wait_issued(*snapshot),"first actual Input-to-Pending snapshot did not issue");
        auto pending=writes.pending(dlu).value();
        require(pending.received_mask==bit && !pending.ready_mask,"first snapshot did not fix only the head");
        auto witness=store.allocate(SsdRegion::Temporary).value();
        first_offset=witness.offset();
        last_offset=pending.extent.offset();
        // FIFO fixes a witness between those two physical writes. Only the
        // first snapshot has issued; subsequent accepts must not mutate it.
        auto saved=store.try_copy(pending.extent,witness).value();
        sim.advance_before(Tick{1000000});
        auto full=writes.pending(dlu);
        require(full && full->received_mask==UINT64_MAX && !full->ready_mask &&
                writes.pending_io(dlu)->generation==snapshot->generation,
                "later model input failed to advance independently of the paused physical copy");
        store.pause_after_issue(false);
        require(store.wait(saved).status==SsdStatus::Ok,"could not persist the first physical snapshot");
        reads.drain_io();
        sim.advance_until_yield();
        reads.drain_io();
        for (auto id:{1u,2u}) {
            auto joined=writes.take(GlobalRequestId{id});
            require(joined && joined->state==WriteTicketState::Committed,"write failed after worker resumed");
        }
        require(store.usage().working_pages==0 && store.usage().jobs==0,"idle write retained progress credit");

        auto other=PendingPage::try_open(store);
        auto occupied=store.try_working_page();
        require(other && occupied && !store.try_working_page() && store.usage().jobs==1,
                "P2 Pending staging and reads do not share the working-page pool");
        GlobalRequest read{GlobalRequestId{3},Op::Read,GlobalByteAddress{64},64};
        read.not_before=Tick{checked_add(sim.now().value,1)};
        const auto before=store.usage();
        const auto tick=sim.now();
        require(sim.try_submit(read).disposition==InputDisposition::Backpressured &&
                same_usage(store.usage(),before) && sim.now()==tick &&
                !sim.host().results().count(read.id) && !sim.next_event_time(),
                "transient working-page exhaustion changed native or model state");
        occupied.reset();
        require(sim.try_submit(read).disposition==InputDisposition::Registered,
                "releasing one working page did not admit the identical read");
        sim.close_input();
        const auto report=sim.run_to_completion();
        require(report.run.status==RunStatus::Completed && report.run.workload_success,
                "mixed pressure changed the model workload");
        reads.drain_io();
        const auto* result=reads.peek(read.id);
        require(result && result->state==ReadTicketState::Ready && result->bytes.size()==64 &&
                std::equal(result->bytes.begin(),result->bytes.end(),bytes.begin()+64) && reads.consume(read.id),
                "retried read did not return the independent tail bytes");
        other.reset();
        const auto peak=store.peak();
        require(peak.jobs==2 && peak.outstanding_jobs==2 && peak.buffers==2 && peak.working_pages==2 && !store.usage().jobs &&
                !store.usage().buffers && !store.usage().working_pages,"native or working-page pool leaked");
    }
    DirectFile reopened(file,DirectFileMode::OpenReadOnly);
    AlignedPage actual(reopened.info().alignment_bytes);
    require(reopened.read(first_offset,actual.data(),4096)==4096 &&
            std::equal(first.begin(),first.end(),actual.data()),"unreceived Input tail escaped into first Pending snapshot");
    require(reopened.read(last_offset,actual.data(),4096)==4096 &&
            std::equal(bytes.begin(),bytes.end(),actual.data()),"second physical snapshot lost arrived fragments");
    std::cout<<"snapshot-1 received=0x1, snapshot-2 received=0xffffffffffffffff; independently reopened offsets "
             <<first_offset<<", "<<last_offset<<"; working/jobs/buffers peak 2/2/2\n";
    const auto replacement=ssd_test::oracle(fixtures,"page-0-v18.bin");
    for (bool composite:{false,true})
        for (auto kind:{Limit::Retention,Limit::Nand,Limit::Untaken})
            check_idle_owners(file.parent_path().parent_path(),bytes,replacement,kind,composite);
}
} // namespace ssd_quota_test
