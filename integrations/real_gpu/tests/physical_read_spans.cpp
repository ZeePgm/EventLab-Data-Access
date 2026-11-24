#include "hbflab/backend.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include "ssd_test_support.hpp"
#include <algorithm>

namespace {
using namespace hbf_eventlab::data;
using ssd_test::require;
namespace fs = std::filesystem;

std::vector<std::uint8_t> gather(const std::vector<std::uint8_t>& input,
                                 const std::vector<hbflab::ReadSpan>& spans) {
    std::vector<std::uint8_t> expected;
    for (const auto& span:spans)
        expected.insert(expected.end(),input.begin()+span.logical,input.begin()+span.logical+span.bytes);
    return expected;
}

void physical_credit(const fs::path& root,const fs::path& oracle,bool oversized) {
    const auto a=ssd_test::oracle(oracle,"page-0-v17.bin"), c=ssd_test::oracle(oracle,"page-1-v17.bin");
    std::vector<std::uint8_t> initial(a.begin(),a.end());
    initial.insert(initial.end(),c.begin(),c.end());
    SsdConfig config;
    config.region_pages={4,4,5,2,2};
    config.jobs=config.buffers=8;
    const auto file=ssd_test::fresh_file(root,oversized?"frontend_read_too_large":"frontend_read_credit");
    SsdStore store(file,config);
    ssd_test::record(store.info(),file);
    WriteLifecycle writes(store);
    ReadLifecycle reads(store,writes,ReadLimits{1,oversized?1u:64u});
    hbflab::BackendOptions options;
    options.geometry={1,1,1,2,4,1};
    hbflab::TimingBackend backend(options,reads);
    backend.reserve_bytes(initial.data(),initial.size());
    const auto before=backend.statistics();
    const auto start=backend.now_ps();
    const hbflab::TimedRead valid{start+1,{{0,1},{4096,1}}};
    const hbflab::TimedRead too_large{start+1,{{0,1},{4096,71}}};
    auto reject=[&](auto action) {
        bool rejected=false;
        try { action(); }
        catch(const std::length_error& error) { rejected=std::string(error.what()).find("TooLarge")!=std::string::npos; }
        const auto after=backend.statistics();
        require(rejected && backend.now_ps()==start && after.requests==before.requests &&
                after.sectors==before.sectors && after.registered_globals==before.registered_globals &&
                after.completed_globals==before.completed_globals && after.backpressure==before.backpressure &&
                after.registered_fragments==before.registered_fragments,
                "static TooLarge changed the clock, counters or registered a prefix");
    };
    if(oversized)
        reject([&]{backend.read_batch({valid,too_large});});
    backend.begin_stream(1);
    if(oversized) reject([&]{backend.submit_read(7,too_large);});
    store.pause();
    backend.submit_read(7,valid);
    unsigned pumps=0;
    while(backend.advance_before(UINT64_MAX)) require(++pumps<128,"paused SSD caused a model retry loop");
    const auto paused=backend.statistics();
    require(paused.completed_globals==before.completed_globals+1 && paused.registered_globals==paused.completed_globals &&
            backend.take_completed().empty(),"second page bypassed the sole physical result slot");
    const auto floor=backend.now_ps();
    store.resume();
    reads.drain_io();
    require(backend.take_completed().empty(),"first read range escaped as a complete parent");
    backend.advance_before(floor+1);
    require(backend.now_ps()==floor && backend.statistics().registered_globals==paused.registered_globals,
            "retry crossed the exclusive watermark or entered a closed Tick");
    while(backend.advance_before(UINT64_MAX)) require(++pumps<256,"released SSD could not progress");
    reads.drain_io();
    const auto done=backend.take_completed();
    const std::vector<std::uint8_t> expected{a[0],c[0]};
    require(done.size()==1 && done.front().id==7 && done.front().result.bytes==expected &&
            done.front().result.status==hbflab::Status::Ok && done.front().result.end_ps>floor &&
            backend.statistics().registered_globals==before.registered_globals+2,
            "closed feedback lost the cross-page physical read retry");
    backend.end_stream();
    const auto sync=backend.read_batch({{backend.now_ps(),valid.spans}}).front();
    require(sync.status==hbflab::Status::Ok && sync.bytes==expected && backend.drained(),
            "synchronous cross-page read stalled with one result slot");
    backend.finish();
    std::cout << "physical read parent limit=1 first Tick=" << floor << " second end=" << done[0].result.end_ps
              << " accepted model Globals=2 TooLarge preflight checked=" << oversized << '\n';
}

void check(const fs::path& file, const fs::path& oracle) {
    const auto a=ssd_test::oracle(oracle,"page-0-v17.bin");
    const auto c=ssd_test::oracle(oracle,"page-1-v17.bin");
    std::vector<std::uint8_t> original(a.begin(),a.end());
    original.insert(original.end(),c.begin(),c.end());
    SsdConfig config;
    config.region_pages={8,8,9,16,8};
    config.jobs=config.buffers=16;
    SsdStore store(file,config);
    ssd_test::record(store.info(),file);
    WriteLifecycle writes(store);
    ReadLifecycle reads(store,writes);
    hbflab::BackendOptions options;
    options.geometry={1,1,1,2,4,1};
    hbflab::TimingBackend physical(options,reads), symbolic(options);
    auto caller=original;
    physical.reserve_bytes(caller.data(),caller.size());
    std::fill(caller.begin(),caller.end(),0xee);
    symbolic.reserve(original.size());
    require(physical.now_ps()==symbolic.now_ps(),"different initialization Tick");

    // Four distinct model sectors grouped into three page-local Globals.
    // Application order revisits both ends of an unaligned page crossing.
    const std::vector<hbflab::ReadSpan> spans{{4094,5},{63,3},{4095,3},{33,9},{4080,19}};
    const auto expected=gather(original,spans);
    const hbflab::TimedRead request{physical.now_ps()+1,spans};
    const auto control=symbolic.read_batch({request}).front();
    require(control.status==hbflab::Status::Ok && control.sectors==4,"unexpected control");
    const auto before=physical.statistics();
    physical.begin_stream(1);
    store.pause();
    physical.submit_read(7,request);
    while (physical.advance_before(UINT64_MAX)) {}
    const auto at=physical.statistics();
    require(at.completed_globals==before.completed_globals+3 && at.registered_globals==at.completed_globals &&
            at.registered_fragments==before.registered_fragments+4 && reads.stats().senses!=0,
            "model range deduplication or model completion changed");
    require(physical.take_completed().empty(),"model completion escaped paused byte join");
    const auto tick=physical.now_ps();
    store.resume();
    reads.drain_io();
    auto done=physical.take_completed();
    require(done.size()==1 && done.front().id==7,"stream completion lost or duplicated");
    const auto& result=done.front().result;
    require(result.status==hbflab::Status::Ok && result.bytes==expected && result.sectors==4 &&
            result.begin_ps==control.begin_ps && result.end_ps==control.end_ps && physical.now_ps()==tick,
            "span order/overlap or model Tick mismatch");
    require(physical.take_completed().empty(),"repeat physical result");
    physical.end_stream();

    const std::vector<hbflab::TimedRead> batch{{tick,{{4,13},{2,6}}},{tick,{{4128,5}}},{tick,{}}};
    const auto control_batch=symbolic.read_batch(batch);
    auto results=physical.read_batch(batch);
    require(results.size()==batch.size(),"batch size changed");
    for(std::size_t i=0;i<batch.size();++i) {
        require(results[i].status==hbflab::Status::Ok && results[i].bytes==gather(original,batch[i].spans) &&
                results[i].end_ps==control_batch[i].end_ps,"batch ownership, order or Tick mismatch");
    }
    const auto errors=physical.statistics().host.attempt_errors;
    reads.inject_next_read(SsdFault::ShortRead);
    const auto error=physical.read(17,1);
    require(error.status==hbflab::Status::BackendError && error.bytes.empty() && store.failed() &&
            physical.statistics().host.attempt_errors==errors,"short read produced bytes or changed model status");
    require(done.front().result.bytes==expected && results[0].bytes==gather(original,batch[0].spans),
            "consumed CPU envelopes lost ownership");
    physical.finish();
    std::cout << "original spans=5 unique model sectors=4 Globals=3 result_bytes=" << expected.size()
              << " read model end=" << control.end_ps << " short read -> BackendError\n";
}
}

int main(int argc,char** argv) try {
    require(argc==3,"expected SSD root and frozen oracle");
    check(ssd_test::fresh_file(argv[1],"frontend_read_spans"),argv[2]);
    physical_credit(argv[1],argv[2],false);
    physical_credit(argv[1],argv[2],true);
    return 0;
} catch(const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
