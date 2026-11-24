#include "read_test_support.hpp"
#include "write_abort_contract.hpp"
#include <sstream>

namespace {
using namespace ssd_read_test;
const PhysicalNandAddress page0{0,0,0,0,0,0}, page1{0,0,0,0,1,0};
const ContentKey content{{0,0,0,0},17};

struct Transfer {
    std::string action,region;
    std::uint64_t offset,generation;
};

std::vector<Transfer> native_completions(const SsdStore& store) {
    std::ifstream stream(store.audit_path());
    std::string line;
    require(bool(std::getline(stream,line)),"missing native I/O header");
    std::vector<Transfer> result;
    while (std::getline(stream,line)) {
        std::istringstream row(line);
        std::string event,status;
        std::uint64_t ns,session,job,slot,extent,expected,actual;
        int system_error;
        Transfer t;
        require(bool(row>>ns>>session>>job>>slot>>event>>t.action>>t.region>>extent>>t.generation
                       >>t.offset>>expected>>actual>>status>>system_error),"malformed physical audit row");
        if (event=="complete" && status=="Ok") {
            require(session==store.session() && expected==dlu_bytes && actual==expected && system_error==0,
                    "physical completion did not cover one whole page");
            result.push_back(t);
        }
    }
    return result;
}

Transfer last_write(const SsdStore& store,const std::string& region) {
    auto rows=native_completions(store);
    for (auto it=rows.rbegin();it!=rows.rend();++it)
        if (it->action=="write" && it->region==region) return *it;
    throw std::runtime_error("expected a completed native write to "+region);
}
unsigned reads_of(const SsdStore& store,const Transfer& extent) {
    auto rows=native_completions(store);
    return static_cast<unsigned>(std::count_if(rows.begin(),rows.end(),[&](const Transfer& row){
        return row.action=="read" && row.region==extent.region && row.offset==extent.offset &&
               row.generation==extent.generation;
    }));
}

void reopen_check(const fs::path& file, const std::vector<std::pair<std::uint64_t,const Page*>>& expected) {
    DirectFile reopened(file,DirectFileMode::OpenReadOnly);
    AlignedPage buffer(reopened.info().alignment_bytes);
    for (const auto& [offset,page] : expected) {
        require(reopened.read(offset,buffer.data(),page->size())==page->size() &&
                std::equal(page->begin(),page->end(),buffer.data()),"reopened physical page differs from frozen oracle");
        std::cout<<"independent reopening offset="<<offset<<" bytes=4096 matched\n";
    }
}

SimulationConfiguration recovery_model(std::size_t retained, std::uint32_t max_replays) {
    SimulationConfiguration cfg;
    cfg.device.geometry.host_channels=1;
    cfg.host.writes=WriteCommandMode::Burst4096;
    cfg.host.retained_fragments=retained;
    cfg.host.max_resident_fragments=64;
    cfg.host.max_replay_passes=max_replays;
    cfg.faults.fail_sequence={1};
    return cfg;
}

struct RecoverySession {
    SsdStore store;
    WriteLifecycle writes;
    SimulationSession sim;
    std::map<GlobalRequestId,unsigned> delivered;
    RecoverySession(const fs::path& file,const SimulationConfiguration& cfg)
        : store(file,storage()),writes(store),sim(resolve_configuration(cfg)) {
        ssd_test::record(store.info(),file);
        sim.set_data_port(writes);
        sim.set_completion_handler([this](const GlobalCompletion& done){++delivered[done.result.id];});
    }
    void write(std::uint64_t id,std::uint64_t at,const Page& bytes) {
        Page caller=bytes;
        GlobalRequest r{GlobalRequestId{id},Op::Write,GlobalByteAddress{at},dlu_bytes,17};
        r.not_before=Tick{checked_add(sim.now().value,1)};
        require(writes.try_submit_page(sim,r,caller.data(),caller.size()).disposition==InputDisposition::Registered,
                "immutable page admission failed");
        caller.fill(0xde);
    }
    void open_idle() {
        const auto r=sim.advance_until_yield();
        require(r.run.status==RunStatus::WaitingForInput && r.run.host.drained() &&
                r.run.device.drained(),"model did not reach open input boundary");
        writes.drain_io();
    }
    void close(bool success) {
        sim.close_input();
        const auto r=sim.run_to_completion();
        require(r.run.status==RunStatus::Completed && r.run.workload_success==success &&
                r.run.host.drained() && r.run.device.drained(),"model ended with incorrect status");
        writes.drain_io();
    }
    template<class F> void until(F predicate) {
        for (unsigned i=0;!predicate();++i) {
            auto next=sim.next_event_time();
            require(next && i<100000,"requested model boundary never occurred");
            sim.advance_before(Tick{checked_add(next->value,1)});
        }
    }
    void receipt(std::uint64_t id,WriteTicketState state) {
        const auto key=GlobalRequestId{id};
        auto t=writes.take(key);
        require(t && t->state==state && t->model_tick && delivered.at(key)==1 && !writes.take(key),
                "incorrect or duplicated external write terminal");
    }
};

void prefix(const fs::path& file,const fs::path& fixture,bool evict) {
    const auto a=ssd_test::oracle(fixture,"page-0-v17.bin");
    const auto b=ssd_test::oracle(fixture,"page-1-v17.bin");
    std::vector<std::pair<std::uint64_t,const Page*>> expected;
    {
        // 128 fragments exactly cover two pages; at 127, the oldest fragment
        // alone is evicted while the other fragments still reference the SSD input.
        RecoverySession s(file,recovery_model(evict?127:128,1));
        s.write(1,0,a);
        s.open_idle();
        s.receipt(1,WriteTicketState::Committed);
        const auto usage=s.sim.host().storage();
        require(!usage.requests && !usage.work && !usage.units && !usage.attempts && usage.retained==64,
                "original Host objects must be reclaimed before the later fault");
        const auto original=last_write(s.store,"InputRetention");
        const auto first_reads=reads_of(s.store,original);
        require(first_reads>0 && s.sim.host().retained().find(content,0,0).has_value(),
                "the first page was never admitted to retention or consumed from SSD");
        expected.emplace_back(original.offset,&a);
        const auto first_epoch=s.writes.nand(page0).value().epoch;

        s.write(2,4096,b);
        s.until([&]{return s.writes.stats().program_issued==2;});
        bool slot0=s.sim.host().retained().find(content,0,0).has_value();
        require(slot0==!evict && s.sim.host().retained().find(content,0,1) &&
                s.sim.host().retained().find(content,1,63),
                "retention residency does not match the single-fragment eviction fixture");
        s.close(!evict);
        const auto& task=s.sim.host().recovery().tasks().at(content);
        const auto& stats=s.sim.host().statistics();
        require(task.through==1 && stats.recovery_tasks==1 &&
                s.sim.host().results().at(GlobalRequestId{1}).state==LogicalResult::Success &&
                s.delivered.at(GlobalRequestId{1})==1 && !s.writes.take(GlobalRequestId{1}),
                "recovery changed prior success or duplicated the completed prefix");
        if (evict) {
            s.receipt(2,WriteTicketState::ModelError);
            require(task.phase==RecoveryPhase::Failed && task.failure=="MissingRecoveryData" &&
                    s.sim.host().results().at(GlobalRequestId{2}).reason=="MissingRecoveryData" &&
                    stats.replay_passes==0 && reads_of(s.store,original)==first_reads && !s.writes.nand(page1),
                    "recovery bypassed retention authority or published the failed page");
        } else {
            s.receipt(2,WriteTicketState::Committed);
            auto p=s.writes.nand(page0).value(), q=s.writes.nand(page1).value();
            require(task.phase==RecoveryPhase::Completed && stats.replay_passes==1 &&
                    stats.recovered_fragments==64 && s.writes.stats().program_issued==4 &&
                    p.ready && q.ready && p.epoch>first_epoch && p.epoch==q.epoch &&
                    reads_of(s.store,original)>first_reads,"missing authorized physical prefix replay");
            expected.emplace_back(p.extent.offset(),&a);
            expected.emplace_back(q.extent.offset(),&b);
        }
        require(!s.store.failed() && !s.writes.tickets(),"unexpected SSD error or unconsumed external result");
        std::cout<<"retaining "<<s.sim.host().retained().size()<<" fragments; prefix input slot="
                 <<original.offset/dlu_bytes<<" generation="<<original.generation<<" slot0_retained="<<slot0
                 <<" original native reads "<<first_reads<<" -> "<<reads_of(s.store,original)
                 <<" replay_passes="<<stats.replay_passes<<" final_reason="<<task.failure<<'\n';
    }
    reopen_check(file,expected);
}

void pinned_replay(const fs::path& file,const fs::path& fixture) {
    const auto a=ssd_test::oracle(fixture,"page-0-v17.bin");
    const auto b=ssd_test::oracle(fixture,"page-1-v17.bin");
    const auto c=ssd_test::oracle(fixture,"page-0-v18.bin");
    const ContentKey other{{0,0,1,0},17};
    std::vector<std::pair<std::uint64_t,const Page*>> expected;
    {
        auto cfg=recovery_model(128,1);
        cfg.device.geometry.banks_per_die=2;
        cfg.host.max_resident_fragments=128;
        RecoverySession s(file,cfg);
        s.write(1,0,a);
        s.open_idle();
        s.receipt(1,WriteTicketState::Committed);
        // The reference layout stripes page addresses across the two banks.
        s.write(2,8192,b);
        s.until([&]{
            const auto& tasks=s.sim.host().recovery().tasks();
            auto it=tasks.find(content);
            return it!=tasks.end() && it->second.phase==RecoveryPhase::Replaying && it->second.passes==1;
        });
        s.write(3,4096,c);
        s.until([&]{return s.writes.pending({0,LocalDlu{1}}).has_value();});
        const auto& retained=s.sim.host().retained();
        require(s.sim.host().recovery().tasks().at(content).phase==RecoveryPhase::Replaying &&
                retained.size()==128 && retained.find(content,0,0) && retained.find(content,1,63) &&
                !retained.find(other,0,0),"active recovery did not protect the prefix against competing saves");
        s.open_idle();
        s.receipt(2,WriteTicketState::Committed);
        s.receipt(3,WriteTicketState::Committed);
        require(s.sim.host().recovery().tasks().at(content).phase==RecoveryPhase::Completed,
                "recovery failed to finish with its original prefix");
        s.write(4,12288,a);
        s.close(true);
        s.receipt(4,WriteTicketState::Committed);
        require(retained.size()==128 && !retained.find(content,0,0) && retained.find(content,1,63) &&
                retained.find(other,1,0),"completed recovery kept the prefix pinned or lost the next save");
        expected={{s.writes.nand(page0).value().extent.offset(),&a},
                  {s.writes.nand(page1).value().extent.offset(),&b},
                  {s.writes.nand({0,0,1,0,0,0}).value().extent.offset(),&c},
                  {s.writes.nand({0,0,1,0,1,0}).value().extent.offset(),&a}};
        std::cout<<"competing second-bank write preserved 128 pinned fragments; the next save after "
                    "recovery evicted the completed prefix, and both banks committed\n";
    }
    reopen_check(file,expected);
}

void model_failure_case(const fs::path& file,const fs::path& fixture,bool recover) {
    const auto a=ssd_test::oracle(fixture,"page-0-v17.bin");
    const auto b=ssd_test::oracle(fixture,"page-1-v17.bin");
    std::vector<std::pair<std::uint64_t,const Page*>> expected;
    {
        RecoverySession s(file,recovery_model(128,recover?1:0));
        s.write(1,0,a);
        s.open_idle();
        s.receipt(1,WriteTicketState::Committed);
        s.write(2,4096,b);
        s.until([&]{return s.writes.stats().program_issued==2;});
        const auto issue_tick=s.sim.now();
        s.writes.drain_io();
        auto target=last_write(s.store,"Nand");
        require(s.writes.stats().program_data_ready==2 && s.writes.stats().program_finished==1 &&
                !s.writes.nand(page1) && !s.writes.take(GlobalRequestId{2}) && s.sim.now()==issue_tick,
                "physical completion altered model time or published before program outcome");
        s.until([&]{return s.writes.stats().program_finished==2;});
        require(!s.writes.nand(page1) && s.writes.stats().external_commits==1 && !s.store.failed(),
                "model-rejected candidate became visible after its successful physical write");
        s.close(recover);
        require(s.sim.host().statistics().attempt_errors>0 && !s.store.stop_reason(),
                "model ProgramFail was reported as a physical storage error");
        if (recover) {
            s.receipt(2,WriteTicketState::Committed);
            const auto p=s.writes.nand(page0).value(), q=s.writes.nand(page1).value();
            require(p.ready && q.ready && s.sim.host().statistics().replay_passes==1 &&
                    s.writes.stats().external_commits==2,"original bytes failed to recover after ProgramFail");
            expected.emplace_back(p.extent.offset(),&a);
            expected.emplace_back(q.extent.offset(),&b);
        } else {
            s.receipt(2,WriteTicketState::ModelError);
            require(s.sim.host().recovery().tasks().at(content).failure=="RecoveryBudgetExhausted" &&
                    !s.writes.nand(page1),"failed candidate became committed when recovery budget ended");
            // The backing still contains every byte of the rejected candidate.
            expected.emplace_back(target.offset,&b);
        }
        std::cout<<"completed NAND write before model failure at offset "<<target.offset
                 <<" generation="<<target.generation<<" model issue tick="<<issue_tick.value
                 <<" recovery_passes="<<s.sim.host().statistics().replay_passes<<'\n';
    }
    reopen_check(file,expected);
}

void backend_error(const fs::path& file,const fs::path& fixture) {
    const auto a=ssd_test::oracle(fixture,"page-0-v17.bin");
    const auto b=ssd_test::oracle(fixture,"page-0-v18.bin");
    Session s(file);
    s.write(1,0,a.data(),a.size());
    s.committed(1);
    // The warm-up result stays in the consumer's ownership across the failure.
    s.submit(s.read(10,0));
    check_bytes(s.result(10),a.data(),64);
    s.store.pause();
    s.reads.inject_next_read(SsdFault::ShortRead);
    s.submit(s.read(2,64));
    s.submit(s.read(3,128));
    s.model_done(2);
    s.model_done(3);
    s.write(4,0,b.data(),b.size(),18);
    s.model_done(4);
    require(s.reads.status(GlobalRequestId{2})==ReadTicketState::AwaitPayload &&
            s.reads.status(GlobalRequestId{3})==ReadTicketState::AwaitPayload &&
            s.writes.status(GlobalRequestId{4})==WriteTicketState::AwaitPayload &&
            s.sim.device().statistics().programs==2 && !s.sim.host().statistics().attempt_errors,
            "expected two model-successful reads and one model-successful write waiting on the SSD");
    const auto finish_tick=s.sim.now();
    s.store.resume();
    s.reads.drain_io();
    const auto cause=s.store.stop_reason();
    require(cause && cause->status==SsdStatus::ShortIo && cause->expected_bytes==4096 &&
            cause->actual_bytes==2048 && s.sim.now()==finish_tick,
            "incorrect backend fault attribution or SSD time advanced model");
    for (auto id:{2u,3u}) {
        const auto* joined=s.reads.peek(GlobalRequestId{id});
        require(joined && joined->state==ReadTicketState::BackendError && joined->bytes.empty() &&
                s.sim.host().results().at(GlobalRequestId{id}).state==LogicalResult::Success,
                "SSD fault failed to terminate all read waiters without bytes");
        s.consume(id);
    }
    const auto failed_write=s.writes.take(GlobalRequestId{4});
    require(failed_write && failed_write->state==WriteTicketState::BackendError &&
            s.callbacks.at(GlobalRequestId{4})==1 && !s.writes.take(GlobalRequestId{4}) &&
            s.writes.stats().external_commits==1 && s.writes.tickets()==0 &&
            s.sim.host().results().at(GlobalRequestId{4}).state==LogicalResult::Success,
            "waiting physical write was lost, committed or delivered twice");
    const auto* old=s.reads.peek(GlobalRequestId{10});
    require(old,"published result lost due to later independent error");
    check_bytes(*old,a.data(),64);
    s.consume(10);
    require(s.sim.try_submit(s.read(5,0)).disposition==InputDisposition::BackendError &&
            !s.sim.host().results().count(GlobalRequestId{5}) && s.sim.now()==finish_tick,
            "stopped SSD admitted new work or changed the model");
    s.sim.close_input();
    const auto final=s.sim.run_to_completion();
    s.store.wait_dispatch_idle();
    s.reads.poll();
    require(final.run.status==RunStatus::Completed && final.run.workload_success && final.run.device.drained() &&
            final.run.host.drained() && !s.store.usage().jobs && !s.store.usage().buffers,
            "backend failure changed model outcome or leaked transient physical resources");
    std::cout<<"two readers and one writer received BackendError once after native short completion of 2048; "
                "an already-ready consumer retained the original bytes\n";
}

void stale_notifications(const fs::path& file,const Page& a,const Page& b) {
    std::uint64_t old_offset,new_offset;
    {
        SsdConfig cfg;
        cfg.region_pages={0,0,2,0,0};
        cfg.jobs=cfg.buffers=1;
        SsdStore store(file,cfg);
        ssd_test::record(store.info(),file);
        auto old=store.allocate(SsdRegion::Nand).value();
        auto next=store.allocate(SsdRegion::Nand).value();
        old_offset=old.offset();
        new_offset=next.offset();
        store.pause_after_issue(true);
        auto issued=store.try_write(old,a.data()).value();
        require(store.wait_issued(issued),"old physical job was never issued");
        old={};
        require(store.cancel(issued) && !store.cancel(issued) && !store.allocate(SsdRegion::Nand) &&
                !store.try_take(issued),"cancel released the target before its physical write");
        store.pause_after_issue(false);
        require(store.wait(issued).status==SsdStatus::Cancelled,"lost original cancellation");
        auto reuse=store.allocate(SsdRegion::Nand).value();
        require(reuse.offset()==old_offset && reuse.id().generation>1,"could not reuse the retired allocation");
        store.pause();
        auto current=store.try_write(next,b.data()).value();
        require(current.slot==issued.slot && current.generation!=issued.generation &&
                !store.cancel(issued) && !store.abandon(issued),"stale cancellation altered the new job");
        bool stale=false;
        try { (void)store.try_take(issued); }
        catch(const std::invalid_argument&) { stale=true; }
        require(stale && !store.try_take(current) && store.usage().jobs==1,
                "duplicate/late notification consumed the replacement slot");
        store.resume();
        require(store.wait(current).status==SsdStatus::Ok && !store.usage().jobs,
                "new job failed after stale notification");
    }
    reopen_check(file,{{old_offset,&a},{new_offset,&b}});
}

void late_generation(const fs::path& file,const fs::path& oracle) {
    const auto root=file.parent_path().parent_path();
    ssd_read_test::after_timeout(file,oracle);
    ssd_read_test::after_invalidation(ssd_test::fresh_file(root,"p5-late-epochs"),oracle);
    ssd_test::write_abort_contract(file.parent_path(),oracle);
    stale_notifications(ssd_test::fresh_file(root,"p5-retired-notifications"),
                        ssd_test::oracle(oracle,"page-0-v17.bin"),ssd_test::oracle(oracle,"page-0-v18.bin"));
}
} // namespace

int main(int argc,char** argv) try {
    if (argc!=4) throw std::invalid_argument("expected scenario, SSD root and oracle directory");
    const std::string name=argv[1];
    const auto file=ssd_test::fresh_file(argv[2],name);
    if (name=="retention_prefix_replay") {
        prefix(file,argv[3],false);
        pinned_replay(ssd_test::fresh_file(argv[2],"p5-pinned-replay"),argv[3]);
    }
    else if (name=="retention_eviction") prefix(file,argv[3],true);
    else if (name=="model_failure_io_success") {
        model_failure_case(file,argv[3],false);
        model_failure_case(ssd_test::fresh_file(argv[2],"p5-recover-after-materialized-failure"),argv[3],true);
    } else if (name=="backend_error_completion") backend_error(file,argv[3]);
    else if (name=="late_io_generation") late_generation(file,argv[3]);
    else throw std::invalid_argument("unknown recovery scenario");
    return 0;
} catch(const std::exception& error) {
    std::cerr<<error.what()<<'\n';
    return 1;
}
