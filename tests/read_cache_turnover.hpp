#pragma once
#include "read_test_support.hpp"

namespace ssd_read_test {
inline void read_cache_turnover(const fs::path& root,const fs::path& oracle,WriteLifecycle& foreign) {
    auto ssd = storage();
    ssd.region_pages[static_cast<unsigned>(SsdRegion::Cache)] = 2;
    Session s(ssd_test::fresh_file(root,"p4-cache-turnover"),1,{},ssd,0,false);
    const auto before = s.store.usage();
    bool rejected = false;
    try { ReadLifecycle mismatch(s.store,foreign); }
    catch (const std::invalid_argument& e) { rejected = std::string(e.what()).find("same store") != std::string::npos; }
    require(rejected,"foreign write port must be rejected before any reservation");
    SimulationSession two_banks(config(2));
    rejected = false;
    try { two_banks.set_data_port(s.reads); }
    catch (const std::invalid_argument& e) { rejected = std::string(e.what()).find("two pages per model bank") != std::string::npos; }
    require(rejected && s.store.usage().extents==before.extents && s.store.usage().jobs==before.jobs &&
            s.store.usage().buffers==before.buffers,"insufficient physical Cache silently changed the model");
    // A failed installation leaves the second model available on its original path.
    two_banks.submit(GlobalRequest{GlobalRequestId{1},Op::Read,GlobalByteAddress{},64});
    two_banks.close_input();
    require(two_banks.run_to_completion().run.status==RunStatus::Completed,"failed port installation mutated the model");
    s.sim.set_data_port(s.reads);

    std::array<Page,3> pages{ssd_test::oracle(oracle,"page-0-v17.bin"),ssd_test::oracle(oracle,"page-1-v17.bin"),
                             ssd_test::oracle(oracle,"page-0-v18.bin")};
    std::vector<std::uint8_t> input;
    for (const auto& p : pages) input.insert(input.end(),p.begin(),p.end());
    s.write(1,0,input.data(),input.size());
    s.committed(1);
    s.reads.hold_reads(true);
    // Reverse parent IDs deliberately. Neither ID ordering nor physical
    // dispatch order can stand in for the model's Cache-generation chain.
    const std::array<std::uint64_t,6> ids{60,50,40,30,20,10};
    const std::array<unsigned,6> addresses{0,4096,3*4096,2*4096,2*4096+64,0};
    for (std::size_t i=0;i<ids.size();++i) {
        s.submit(s.read(ids[i],addresses[i]));
        s.model_done(ids[i]);
    }
    require(s.reads.stats().senses==5 && s.reads.stats().cache_bound==1 && !s.reads.stats().nand_reads,
            "model did not retire and replace Cache generations while physical actions were held");
    s.reads.hold_reads(false);
    s.reads.drain_io();
    auto check_results = [&] {
        for (std::size_t i=0;i<ids.size();++i) {
            const auto* r = s.reads.peek(GlobalRequestId{ids[i]});
            require(r,"deferred Cache generation lost progress after a later unwritten sense");
            if (i==2)
                require(r->state==ReadTicketState::ModelError && r->bytes.empty() && r->error_offset==0 &&
                        r->fragments.front().status==ReadStatus::UnwrittenPage,"unwritten sense produced bytes");
            else check_bytes(*r,pages[addresses[i]/4096].data()+addresses[i]%4096,64);
        }
    };
    check_results();
    const auto* saved = s.reads.peek(GlobalRequestId{60});
    SimulationSession second(config(1));
    rejected = false;
    try { second.set_data_port(s.reads); }
    catch (const std::logic_error& e) { rejected = std::string(e.what()).find("already belongs") != std::string::npos; }
    require(rejected && saved == s.reads.peek(GlobalRequestId{60}),"a second model acquired the same physical session");
    // Use an ID live in the physical session. An accidental half-attachment
    // would collide with or overwrite its published result.
    second.submit(GlobalRequest{GlobalRequestId{60},Op::Read,GlobalByteAddress{},64});
    second.close_input();
    require(second.run_to_completion().run.status==RunStatus::Completed,"rejected second model cannot progress independently");
    check_results();
    require(s.reads.stats().nand_reads==5 && s.reads.stats().cache_reads==1 && s.reads.stats().cache_writes==4,
            "deferred generations duplicated or omitted a physical read/fill");
    s.reads.abort();
    check_results();
    require(s.sim.try_submit(s.read(70,0)).disposition==InputDisposition::BackendError,
            "aborted session accepted additional work");
    for (auto id : ids) s.consume(id);
    std::cout<<"two physical Cache pages preserved six held model results through replacement, error and abort\n";
}
} // namespace ssd_read_test
