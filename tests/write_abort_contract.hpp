#pragma once
#include "hbf_eventlab/data/write_lifecycle.hpp"
#include "ssd_test_support.hpp"
#include <algorithm>

namespace ssd_test {
inline void write_abort_contract(const fs::path& directory, const fs::path& fixtures) {
    using namespace hbf_eventlab;
    using namespace hbf_eventlab::data;
    const auto dir = directory / "aborted-write";
    require(fs::create_directory(dir), "fresh write-abort directory required");
    const auto file = dir / "backing.bin";
    const auto a = oracle(fixtures, "page-0-v17.bin");
    const auto b = oracle(fixtures, "page-0-v18.bin");
    const auto c = oracle(fixtures, "page-1-v17.bin");
    {
        SsdConfig capacity;
        capacity.region_pages = {1,1,2,0,0};
        capacity.jobs = capacity.buffers = 3;
        SsdStore store(file,capacity);
        record(store.info(),file);
        WriteLifecycle bytes(store);
        SimulationConfiguration cfg;
        cfg.device.geometry.host_channels = 1;
        cfg.host.writes = WriteCommandMode::Burst4096;
        cfg.host.retained_fragments = 0;
        SimulationSession sim(resolve_configuration(cfg));
        sim.set_data_port(bytes);
        std::vector<GlobalRequestId> successes;
        sim.set_completion_handler([&](const GlobalCompletion& completed){
            require(completed.result.state==LogicalResult::Success,"abort changed a model write outcome");
            successes.push_back(completed.result.id);
        });
        const GlobalRequest first{GlobalRequestId{1},Op::Write,GlobalByteAddress{},4096,17};
        require(bytes.try_submit_page(sim,first,a.data(),a.size()).disposition==InputDisposition::Registered,
                "initial page admission failed");
        sim.advance_until_yield();
        bytes.drain_io();
        const auto committed = bytes.take(first.id);
        require(committed && committed->state==WriteTicketState::Committed && committed->model_tick,
                "initial page did not commit");
        auto original = bytes.nand({0,0,0,0,0,0}).value();
        require(original.ready && original.extent.offset()==2*4096,"unexpected initial physical page");

        GlobalRequest second{GlobalRequestId{2},Op::Write,GlobalByteAddress{},4096,18};
        second.not_before=Tick{checked_add(sim.now().value,1)};
        Page caller = b;
        require(bytes.try_submit_page(sim,second,caller.data(),caller.size()).disposition==InputDisposition::Registered,
                "replacement page admission failed");
        caller.fill(0xff);
        auto next_batch = [&]{
            const auto next = sim.next_event_time();
            require(bool(next),"no event before expected write boundary");
            sim.advance_before(Tick{checked_add(next->value,1)});
        };
        const DluKey key{0,LocalDlu{0}};
        while (!bytes.pending(key)) next_batch();
        bytes.drain_io();
        require(bytes.pending(key)->ready_mask==UINT64_MAX && bytes.stats().program_issued==1,
                "replacement Pending page must be materialized before program issue");

        store.pause_after_issue(true);
        while (!bytes.program_io(key)) next_batch();
        require(store.wait_issued(*bytes.program_io(key)), "program copy did not reach physical action gate");
        bytes.abort();
        const auto cancelled = bytes.take(second.id);
        require(cancelled && cancelled->state==WriteTicketState::Cancelled && !cancelled->model_tick &&
                !bytes.take(second.id) && successes.size()==1, "early cancellation did not complete exactly once");
        sim.close_input();
        const auto final = sim.run_to_completion();
        require(final.run.status==RunStatus::Completed && final.run.workload_success &&
                final.run.host.drained() && final.run.device.drained() &&
                successes==std::vector<GlobalRequestId>{first.id,second.id} &&
                sim.device().statistics().programs==2 && bytes.stats().external_commits==1 &&
                !bytes.take(second.id) && bytes.tickets()==0,
                "late model terminal changed cancellation or leaked the parent ticket");
        require(!store.allocate(SsdRegion::Nand), "issued cancelled copy lost its destination lease");
        store.pause_after_issue(false);
        store.wait_dispatch_idle();
        bytes.poll();
        auto reuse = store.allocate(SsdRegion::Nand).value();
        require(reuse.offset()==3*4096 && reuse.id().generation>1,
                "expected reuse of the released, previously isolated destination");
        auto read = store.try_read(reuse).value();
        Page actual{};
        require(store.wait(read,actual.data(),actual.size()).status==SsdStatus::Ok && actual==b,
                "cancelled, already-issued copy did not finish with captured bytes");
        auto overwrite = store.try_write(reuse,c.data()).value();
        require(store.wait(overwrite).status==SsdStatus::Ok,"next physical generation write failed");
        original.extent = {};
        reuse = {};
        store.close();
        const auto used = store.usage();
        require(used.extents==0 && used.jobs==0 && used.buffers==0,"aborted write leaked physical resources");
    }
    DirectFile independent(file,DirectFileMode::OpenReadOnly);
    AlignedPage buffer(independent.info().alignment_bytes);
    for (const auto& [offset, expected] : {std::pair<std::uint64_t,const Page*>{2*4096,&a},{3*4096,&c}}) {
        require(independent.read(offset,buffer.data(),dlu_bytes)==dlu_bytes &&
                std::equal(expected->begin(),expected->end(),buffer.data()),"aborted copy overwrote a different generation");
    }
    std::cout << "cancelled issued physical program before model finish; one external cancellation, two model successes; "
                 "old SSD action pinned its target through completion, zero outstanding physical resources\n";
}
} // namespace ssd_test
