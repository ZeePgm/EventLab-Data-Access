#include "hbf_eventlab/data/write_lifecycle.hpp"
#include "ssd_test_support.hpp"
#include "write_host_contract.hpp"
#include "write_abort_contract.hpp"
#include <algorithm>
#include <map>

using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
using ssd_test::require;
using ssd_test::Page;
namespace fs = std::filesystem;

namespace {
SsdConfig storage(std::size_t pages = 4) {
    SsdConfig config;
    config.region_pages.fill(pages);
    config.jobs = config.buffers = 3 * pages;
    return config;
}

ResolvedSimulationConfiguration model(WriteCommandMode mode, ChannelId channels = 1) {
    SimulationConfiguration config;
    config.device.geometry.host_channels = channels;
    config.address.interleave_bytes = 64;
    config.host.writes = mode;
    config.host.max_timeout_retries = 0;
    return resolve_configuration(config);
}

GlobalRequest request(std::uint64_t id, std::uint64_t at, std::size_t length, std::uint64_t content = 17) {
    return {GlobalRequestId{id},Op::Write,GlobalByteAddress{at},length,content};
}

struct Session {
    SsdStore store;
    WriteLifecycle bytes;
    SimulationSession sim;
    std::map<GlobalRequestId,std::size_t> callbacks;
    explicit Session(const fs::path& file, WriteCommandMode mode, ChannelId channels = 1,
                     SsdConfig config = storage())
        : store(file,config), bytes(store), sim(model(mode,channels)) {
        ssd_test::record(store.info(),file);
        sim.set_data_port(bytes);
        sim.set_completion_handler([this](const GlobalCompletion& g){ ++callbacks[g.result.id]; });
    }
    InputAdmission submit(GlobalRequest r, const std::uint8_t* input) {
        r.bytes_source = bytes.try_capture(input,r.bytes).value();
        return sim.try_submit(r);
    }
    void checked_model_done() {
        sim.close_input();
        auto report = sim.run_to_completion();
        require(report.run.status == RunStatus::Completed && report.run.workload_success &&
                report.run.host.drained() && report.run.device.drained(), "model did not drain successfully");
    }
    void verify_page(const Page& expected, ChannelId channel = 0) {
        auto chosen = bytes.nand({channel,0,0,0,0,0});
        require(chosen && chosen->ready, "expected materialized NAND version");
        Page actual{};
        auto job = store.try_read(chosen->extent).value();
        auto read = store.wait(job,actual.data(),actual.size());
        require(read.status == SsdStatus::Ok && read.actual_bytes == 4096 && actual == expected,
                "NAND physical bytes did not match independent page");
    }
    void verify_commit(std::uint64_t parent) {
        auto id = GlobalRequestId{parent};
        require(callbacks[id] == 1 && bytes.status(id) == WriteTicketState::Committed,
                "expected one model completion and one external commit");
        auto done = bytes.take(id);
        require(done && done->state == WriteTicketState::Committed && done->model_tick &&
                !bytes.take(id), "ticket was missing, early, or delivered twice");
    }
};

void partial(const fs::path& file, const fs::path& fixture) {
    const auto a = ssd_test::oracle(fixture,"page-0-v17.bin");
    auto caller = a;
    Session session(file,WriteCommandMode::Fragment64);
    require(session.submit(request(1,0,64),caller.data()).disposition == InputDisposition::Registered,
            "first captured fragment not submitted");
    std::fill_n(caller.begin(),64,0xff);
    session.sim.advance_before(Tick{100000});
    auto first = session.bytes.pending({0,LocalDlu{0}});
    require(first && first->received_mask == 1 && session.bytes.stats().program_issued == 0 &&
            !session.bytes.take(GlobalRequestId{1}), "first fragment reported success or was not accepted");
    auto rest = request(2,64,4032);
    rest.not_before = session.sim.now();
    require(session.submit(rest,caller.data()+64).disposition == InputDisposition::Registered,
            "supplemental fragments were stalled by the first ticket");
    caller.fill(0xfe);
    session.checked_model_done();
    session.bytes.drain_io();
    require(session.bytes.stats().program_issued == 1 && session.bytes.stats().accepted_fragments == 64,
            "incorrect program or accepted fragment count");
    session.verify_commit(1);
    session.verify_commit(2);
    session.verify_page(a);
    auto other = ssd_test::fresh_file(file.parent_path().parent_path(),"p3-full-page");
    Session full(other,WriteCommandMode::Burst4096);
    const Page b = ssd_test::oracle(fixture,"page-0-v18.bin");
    caller = b;
    require(full.bytes.try_submit_page(full.sim,request(1,0,4096,18),caller.data(),caller.size()).disposition
            == InputDisposition::Registered, "complete page submission rejected");
    caller.fill(0);
    full.checked_model_done();
    full.bytes.drain_io();
    full.verify_commit(1);
    full.verify_page(b);
    std::cout << "64-byte admission before supplement; full-page ticket captures and commits once\n";
}

void interleave(const fs::path& file, const fs::path& fixture) {
    const Page page[2]{ssd_test::oracle(fixture,"page-0-v17.bin"),ssd_test::oracle(fixture,"page-1-v17.bin")};
    for (auto mode : {WriteCommandMode::Fragment64,WriteCommandMode::Burst4096}) {
        auto path = mode == WriteCommandMode::Fragment64 ? file :
            ssd_test::fresh_file(file.parent_path().parent_path(),"p3-burst-channels");
        Session s(path,mode,2);
        std::vector<GlobalRequest> batch;
        // Multiplication by 37 permutes all 64 slot numbers. Alternate the two
        // 64-byte channel stripes explicitly, independently of the splitter.
        for (unsigned i = 0; i < 64; ++i) {
            const auto slot = (37*i+11) % 64;
            for (unsigned ch = 0; ch < 2; ++ch) {
                auto r = request(1+batch.size(),(2*slot+ch)*64,64);
                r.bytes_source = s.bytes.try_capture(page[ch].data()+64*slot,64).value();
                batch.push_back(std::move(r));
            }
        }
        require(s.sim.try_submit(batch).disposition == InputDisposition::Registered, "interleave batch rejected");
        batch.clear();
        s.checked_model_done();
        s.bytes.drain_io();
        const auto expected_commands = mode == WriteCommandMode::Burst4096 ? 2u : 128u;
        const auto stats = s.bytes.stats();
        require(stats.program_issued == 2 && stats.accepted_fragments == 128 &&
                stats.accepted_commands == expected_commands && s.sim.host().statistics().responses == expected_commands,
                "interleave changed command, fragment or response count");
        for (unsigned i=1; i<=128; ++i) s.verify_commit(i);
        s.verify_page(page[0],0);
        s.verify_page(page[1],1);
    }
    std::cout << "two-channel 128-fragment permutation verified in both fragment and burst mode\n";
}

void dual(const fs::path& file, const fs::path& fixture) {
    const auto a = ssd_test::oracle(fixture,"page-0-v17.bin");
    std::optional<Tick> expected_tick;
    for (bool model_first : {true,false}) {
        auto path = model_first ? file : ssd_test::fresh_file(file.parent_path().parent_path(),"p3-ssd-first");
        Session s(path,WriteCommandMode::Burst4096);
        s.store.pause();
        require(s.submit(request(1,0,4096),a.data()).disposition == InputDisposition::Registered,"admission");
        if (model_first) {
            s.checked_model_done();
            require(s.bytes.status(GlobalRequestId{1})==WriteTicketState::AwaitPayload &&
                    s.bytes.stats().program_finished==1 && s.bytes.stats().program_data_ready==0 &&
                    !s.bytes.take(GlobalRequestId{1}), "model-only completion escaped join");
            s.store.resume();
            s.bytes.drain_io();
        } else {
            while (!s.bytes.stats().program_issued) {
                const auto next = s.sim.next_event_time();
                require(bool(next),"no event to issue program");
                s.sim.advance_before(Tick{checked_add(next->value,1)});
            }
            s.store.resume();
            s.bytes.drain_io();
            require(s.bytes.stats().program_finished==0 && s.bytes.stats().program_data_ready==1 &&
                    !s.bytes.take(GlobalRequestId{1}), "data-only completion escaped join");
            s.checked_model_done();
            s.bytes.poll();
        }
        const auto commit = s.bytes.take(GlobalRequestId{1});
        require(commit && commit->state == WriteTicketState::Committed && commit->model_tick &&
                s.callbacks[GlobalRequestId{1}]==1 && !s.bytes.take(GlobalRequestId{1}), "missing final join");
        if (expected_tick) require(*expected_tick==*commit->model_tick,"wall-clock I/O moved model tick");
        expected_tick = commit->model_tick;
        s.verify_page(a);
    }
    std::cout << "both completion orders committed at model tick " << expected_tick->value << '\n';
}

void snapshot_error(const fs::path& file, const fs::path& fixture) {
    const auto a = ssd_test::oracle(fixture,"page-0-v17.bin");
    for (bool fault : {false,true}) {
        auto path = fault ? ssd_test::fresh_file(file.parent_path().parent_path(),"p3-program-error") : file;
        Session s(path,WriteCommandMode::Burst4096);
        s.store.pause();
        if (fault) s.bytes.inject_next_program(SsdFault::ShortWrite);
        auto caller = a;
        require(s.submit(request(1,0,4096),caller.data()).disposition == InputDisposition::Registered,"admission");
        caller.fill(0xff);
        auto before_fault = request(2,0,4096,18);
        if (fault) {
            before_fault.bytes_source = s.bytes.try_capture(a.data(),a.size()).value();
            const auto open = s.sim.advance_until_yield();
            require(open.run.status == RunStatus::WaitingForInput && open.run.workload_success &&
                    open.run.host.drained() && open.run.device.drained(), "unexpected open model state");
            before_fault.not_before = Tick{checked_add(s.sim.now().value,1)};
        } else s.checked_model_done();
        const DluKey key{0,LocalDlu{0}};
        require(!s.sim.device().writes().find(key) && !s.bytes.take(GlobalRequestId{1}) &&
                !s.bytes.stats().program_data_ready, "model Pending retirement prematurely released write");
        s.store.resume();
        s.bytes.drain_io();
        if (fault) {
            const auto joined = s.bytes.take(GlobalRequestId{1});
            require(joined && joined->state==WriteTicketState::BackendError && !s.bytes.take(GlobalRequestId{1})
                    && s.store.failed() && !s.bytes.stats().external_commits &&
                    s.sim.host().statistics().attempt_errors==0 && s.callbacks[GlobalRequestId{1}]==1,
                    "SSD failure masked as model error/success or delivered twice");
            const auto before = s.store.usage();
            const auto count = s.sim.host().results().size();
            const auto tick = s.sim.now();
            require(!s.bytes.try_capture(a.data(),a.size()) &&
                    s.bytes.try_submit_page(s.sim,before_fault,a.data(),a.size()).disposition ==
                        InputDisposition::BackendError &&
                    s.sim.try_submit(before_fault).disposition == InputDisposition::BackendError,
                    "failed physical session did not explicitly reject capture and both admission routes");
            const auto after = s.store.usage();
            require(before.extents==after.extents && before.jobs==after.jobs && before.buffers==after.buffers &&
                    s.sim.now()==tick && s.sim.host().results().size()==count && !s.sim.next_event_time() &&
                    !s.bytes.tickets(), "backend-error admission changed the model, tickets or storage quota");
            s.checked_model_done();
        } else {
            s.verify_commit(1);
            s.verify_page(a);
        }
    }
    const auto c = ssd_test::oracle(fixture,"page-1-v17.bin");
    auto replay_file = ssd_test::fresh_file(file.parent_path().parent_path(),"p3-delayed-replay");
    Session replay(replay_file,WriteCommandMode::Burst4096,1,storage(2));
    bool inject = true;
    replay.sim.set_program_outcome([&](const ProgramOperation& op){
        if (inject && op.physical.page == 1) {
            inject = false;
            return ProgramOutcome::FailedReusable;
        }
        return ProgramOutcome::Success;
    });
    replay.store.pause();
    std::vector<std::uint8_t> both(a.begin(),a.end());
    both.insert(both.end(),c.begin(),c.end());
    require(replay.submit(request(1,0,8192),both.data()).disposition == InputDisposition::Registered,
            "two logical pages do not fit their configured physical lanes");
    std::fill(both.begin(),both.end(),0xf0);
    replay.checked_model_done();
    require(replay.sim.host().statistics().replay_passes == 1 && replay.bytes.stats().program_issued == 4 &&
            !replay.bytes.take(GlobalRequestId{1}), "late data actions distorted model replay");
    replay.store.resume();
    replay.bytes.drain_io();
    replay.verify_commit(1);
    replay.verify_page(a);
    const auto page1 = replay.bytes.nand({0,0,0,0,1,0}).value();
    Page actual{};
    const auto read = replay.store.wait(replay.store.try_read(page1.extent).value(),actual.data(),actual.size());
    require(read.status == SsdStatus::Ok && actual == c && !inject, "replayed bytes, failure or epoch lost");
    ssd_test::write_abort_contract(file.parent_path(),fixture);
    std::cout << "late program copied original page after Pending retirement; short write -> BackendError\n";
}

void admission(const fs::path& file, const fs::path& fixture) {
    auto a = ssd_test::oracle(fixture,"page-0-v17.bin");
    auto b = ssd_test::oracle(fixture,"page-1-v17.bin");
    Session s(file,WriteCommandMode::Burst4096,1,storage(2));
    auto reclaimable = s.store.allocate(SsdRegion::Nand);
    std::vector<GlobalRequest> batch{request(1,0,4096),request(2,4096,4096)};
    batch[0].bytes_source=s.bytes.try_capture(a.data(),a.size()).value();
    batch[1].bytes_source=s.bytes.try_capture(b.data(),b.size()).value();
    const auto before=s.store.usage();
    require(s.sim.try_submit(batch).disposition==InputDisposition::Backpressured,"physical quota not reported");
    const auto after=s.store.usage();
    require(before.extents==after.extents && before.jobs==after.jobs && before.buffers==after.buffers &&
            !s.bytes.tickets() && !s.sim.host().storage().requests && !s.bytes.stats().accepted_fragments &&
            !s.sim.device().writes().pending(0) && !s.sim.next_event_time(),
            "failed admission partially changed model or physical resources");
    reclaimable.reset();
    require(s.sim.try_submit(batch).disposition==InputDisposition::Registered, "same batch failed after release");
    batch.clear();
    s.checked_model_done();
    s.bytes.drain_io();
    s.verify_commit(1);
    s.verify_commit(2);
    s.verify_page(a);
    auto p1=s.bytes.nand({0,0,0,0,1,0}).value();
    Page read{};
    auto result=s.store.wait(s.store.try_read(p1.extent).value(),read.data(),read.size());
    require(result.status==SsdStatus::Ok && read==b && s.sim.host().statistics().pending_limit_errors==0 &&
            s.bytes.stats().program_issued==2,"retry masked model errors or corrupted second page");
    std::cout << "two-page admission rejected atomically then committed; no model PendingDluLimit\n";
    ssd_test::host_contract(file.parent_path(),fixture);
    // Retention still owns the input. Its inactive generation must leave
    // enough physical work capacity to admit the only possible next page.
    auto dir=file.parent_path() / "retained-rewrite";
    require(fs::create_directory(dir),"fresh retained rewrite directory required");
    auto minimal=storage(1);
    minimal.region_pages={4,1,2,1,1};
    Session small(dir / "backing.bin",WriteCommandMode::Burst4096,1,minimal);
    require(small.submit(request(1,0,4096),a.data()).disposition==InputDisposition::Registered,"initial page");
    small.sim.advance_until_yield();
    small.bytes.drain_io();
    small.verify_commit(1);
    require(small.sim.host().retained().size()==64,"first page lost retention permissions");
    const Page updated=ssd_test::oracle(fixture,"page-0-v18.bin");
    auto rewrite=request(2,0,4096,18);
    rewrite.not_before=Tick{checked_add(small.sim.now().value,1)};
    require(small.submit(rewrite,updated.data()).disposition==InputDisposition::Registered,
            "idle retention permanently held the sole Pending slot or physical lanes");
    small.checked_model_done();
    small.bytes.drain_io();
    small.verify_commit(2);
    small.verify_page(updated);
}
}

int main(int argc, char** argv) {
    try {
        if (argc!=4) throw std::invalid_argument("scenario, dedicated root and oracle directory required");
        const std::string name=argv[1];
        auto file=ssd_test::fresh_file(argv[2],name);
        if (name=="capture_before_program") partial(file,argv[3]);
        else if (name=="interleave_assembly") interleave(file,argv[3]);
        else if (name=="program_dual_completion") dual(file,argv[3]);
        else if (name=="program_snapshot_error") snapshot_error(file,argv[3]);
        else if (name=="write_admission_trace") admission(file,argv[3]);
        else throw std::invalid_argument("unknown write scenario");
        return 0;
    } catch(const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
