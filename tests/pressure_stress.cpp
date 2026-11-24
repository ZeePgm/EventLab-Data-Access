#include "hbf_eventlab/data/read_lifecycle.hpp"
#include "ssd_test_support.hpp"
#include "quota_contract.hpp"

#include <algorithm>
#include <array>
#include <map>
#include <sstream>

namespace {
using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
using ssd_test::Page;
using ssd_test::require;
namespace fs = std::filesystem;

SsdConfig quotas() {
    SsdConfig config;
    config.region_pages={2,2,5,4,0};
    config.working_pages=config.jobs=config.buffers=2;
    config.paused=true;
    return config;
}

ResolvedSimulationConfiguration model() {
    SimulationConfiguration config;
    config.device.geometry.host_channels=2;
    config.address.interleave_bytes=dlu_bytes;
    config.host.writes=WriteCommandMode::Burst4096;
    config.host.hints=ReadHintMode::AllRegular;
    config.host.retained_fragments=0;
    config.host.max_timeout_retries=0;
    return resolve_configuration(config);
}

struct Session {
    SsdStore& store;
    WriteLifecycle writes;
    ReadLifecycle reads;
    SimulationSession sim;
    std::map<GlobalRequestId,unsigned> callbacks;
    std::size_t read_owners=0, peak_results=0, rejected=0;
    explicit Session(SsdStore& backing)
        :store(backing),writes(store,WriteLimits{8192,256,1}),reads(store,writes,ReadLimits{2,256}),
         sim(model()) {
        sim.set_data_port(reads);
        sim.set_completion_handler([this](const GlobalCompletion& done){
            require(done.result.state==LogicalResult::Success,"physical control changed the model result");
            ++callbacks[done.result.id];
        });
    }

    GlobalRequest make(std::uint64_t id,Op op,std::uint64_t address,std::size_t bytes) const {
        GlobalRequest request{GlobalRequestId{id},op,GlobalByteAddress{address},bytes,17};
        request.not_before=Tick{checked_add(sim.now().value,1)};
        return request;
    }
    void accounted() const {
        const auto peak=store.peak();
        if (peak.extents>13 || peak.working_pages>2 || peak.jobs>2 || peak.outstanding_jobs>2 ||
            peak.buffers>2 || peak_results>2 || read_owners>2) {
            std::ostringstream detail;
            detail << "configured physical peak exceeded: extents=" << peak.extents
                   << " working=" << peak.working_pages << " reserved_jobs=" << peak.jobs
                   << " outstanding_jobs=" << peak.outstanding_jobs << " buffers=" << peak.buffers
                   << " peak_results=" << peak_results << " read_owners=" << read_owners;
            throw std::runtime_error(detail.str());
        }
    }
    InputDisposition submit(GlobalRequest& request) {
        const auto usage=store.usage();
        const auto host=sim.host().storage();
        const auto outcomes=sim.host().results().size();
        const auto now=sim.now();
        const auto next=sim.next_event_time();
        const auto tickets=writes.tickets(), owners=read_owners;
        const auto admitted=sim.try_submit(request).disposition;
        if(admitted==InputDisposition::Registered && request.op==Op::Read) {
            ++read_owners;
            peak_results=std::max(peak_results,read_owners);
        } else if(admitted==InputDisposition::Backpressured) {
            ++rejected;
            const auto after=store.usage();
            require(after.extents==usage.extents && after.working_pages==usage.working_pages &&
                    after.jobs==usage.jobs && after.outstanding_jobs==usage.outstanding_jobs &&
                    after.buffers==usage.buffers && read_owners==owners &&
                    writes.tickets()==tickets && sim.host().storage().work==host.work &&
                    sim.host().storage().requests==host.requests && sim.host().results().size()==outcomes &&
                    !sim.host().results().count(request.id) && sim.now()==now && sim.next_event_time()==next,
                    "rejected input changed physical owners, model registration or clock");
        }
        accounted();
        return admitted;
    }
    InputDisposition write(std::uint64_t id,std::uint64_t at,const Page& expected) {
        auto caller=expected;
        auto request=make(id,Op::Write,at,caller.size());
        request.bytes_source=writes.try_capture(caller.data(),caller.size()).value();
        caller.fill(0xee);
        return submit(request);
    }
    InputDisposition read(std::uint64_t id,std::uint64_t at,std::size_t n) {
        auto request=make(id,Op::Read,at,n);
        request.expected_content=17;
        return submit(request);
    }
    void model_step() {
        const auto next=sim.next_event_time();
        require(next.has_value(),"model step has no event");
        const auto report=sim.advance_before(Tick{checked_add(next->value,1)});
        require(report.run.status!=RunStatus::ImplementationError && report.run.status!=RunStatus::ModelError &&
                report.run.status!=RunStatus::LimitReached && report.run.status!=RunStatus::Stalled,
                "model stopped during a scheduled action");
    }
    void physical_step() {
        require(store.can_step(),"physical step has no eligible job");
        store.step();
        store.wait_dispatch_idle();
        reads.poll();
    }
    void finish_write(std::uint64_t id) {
        auto receipt=writes.take(GlobalRequestId{id});
        require(receipt && receipt->state==WriteTicketState::Committed && receipt->model_tick &&
                !writes.take(GlobalRequestId{id}) && callbacks[GlobalRequestId{id}]==1,"invalid write commit");
    }
    void consume(std::uint64_t id,const std::uint8_t* data,std::size_t bytes,bool cancelled=false) {
        const auto key=GlobalRequestId{id};
        const auto* result=reads.peek(key);
        require(result!=nullptr,"consumer selected an unavailable read");
        if(cancelled) require(result->state==ReadTicketState::Cancelled && result->bytes.empty(),
                              "abort published bytes or misclassified terminal result");
        else require(result->state==ReadTicketState::Ready && result->bytes.size()==bytes &&
                     std::equal(result->bytes.begin(),result->bytes.end(),data) && callbacks[key]==1,
                     "external result diverged from the frozen byte oracle");
        require(reads.consume(key) && !reads.consume(key) && !reads.peek(key),"duplicate external consumption");
        --read_owners;
    }
    void drain_available() {
        for(unsigned iteration=0;iteration<25000;++iteration) {
            if(sim.next_event_time()) model_step();
            else if(store.can_step()) physical_step();
            else { reads.poll(); if(!store.can_step()) return; }
        }
        throw std::runtime_error("drain exhausted its bound while work remained");
    }
    void closed(bool aborted,std::size_t nand_pages,std::size_t cache_pages) {
        sim.close_input();
        const auto report=sim.run_to_completion();
        require(report.run.status==RunStatus::Completed && report.run.workload_success &&
                report.run.host.drained() && report.run.device.drained(),"model not drained at close");
        store.resume();
        reads.drain_io();
        store.wait_dispatch_idle();
        reads.poll();
        const auto usage=store.usage();
        require(!read_owners && !writes.tickets() && !store.failed() && !usage.jobs && !usage.buffers &&
                !usage.working_pages,"close left transient data ownership");
        // One erased template, committed NAND pages and model-visible Cache pages.
        require(usage.extents==1+nand_pages+(aborted?0:cache_pages),"unexpected persistent owners at quiescence");
        for(const auto& item:callbacks) require(item.second==1,"repeated model completion");
        accounted();
    }
};

void destroyed(SsdStore& store) {
    const auto count=store.usage();
    require(!count.extents && !count.working_pages && !count.jobs && !count.buffers,
            "session destruction did not return every physical allocation");
}

void bounded_pressure(const fs::path& root,const fs::path& oracle) {
    const auto file=ssd_test::fresh_file(root,"bounded_pressure");
    const Page a=ssd_test::oracle(oracle,"page-0-v17.bin"), b=ssd_test::oracle(oracle,"page-1-v17.bin");
    const Page c=ssd_test::oracle(oracle,"page-0-v18.bin");
    SsdStore store(file,quotas());
    ssd_test::record(store.info(),file);
    {
        Session s(store);
        auto first=s.writes.try_capture(a.data(),a.size()), second=s.writes.try_capture(b.data(),b.size());
        require(first && second && !s.writes.try_capture(c.data(),64),"immutable source budget exceeded 8192 bytes");
        first.reset(); second.reset();
        require(s.write(1,0,a)==InputDisposition::Registered && s.write(2,4096,b)==InputDisposition::Registered,
                "two independent channels did not fit in two real pages and lanes");
        bool concurrent=false;
        while(s.sim.next_event_time()) {
            s.model_step();
            concurrent |= s.writes.stats().program_issued==2 && !s.writes.stats().program_finished;
        }
        require(concurrent && s.callbacks.size()==2 && s.writes.stats().program_data_ready==0 &&
                !s.writes.take(GlobalRequestId{1}) && !s.writes.take(GlobalRequestId{2}),
                "model did not overlap both programs while the physical worker was paused");
        require(s.write(3,8192,c)==InputDisposition::Backpressured,"third simultaneous page exceeded quota");
        s.drain_available();
        s.finish_write(1); s.finish_write(2);
        require(s.write(3,8192,c)==InputDisposition::Registered,"same write ID did not progress after release");
        s.drain_available(); s.finish_write(3);
        require(s.read(4,0,64)==InputDisposition::Registered && s.read(5,4096,64)==InputDisposition::Registered,
                "two result slots not available");
        require(s.read(6,8192,64)==InputDisposition::Backpressured,"third in-flight read exceeded result limit");
        s.drain_available();
        require(s.read(6,8192,64)==InputDisposition::Backpressured,"model release reused an unconsumed result");
        s.consume(4,a.data(),64);
        require(s.read(6,8192,64)==InputDisposition::Registered,"external acknowledgement did not release capacity");
        s.drain_available(); s.consume(5,b.data(),64); s.consume(6,c.data(),64);
        s.closed(false,3,3);
        const auto peak=store.peak();
        require(peak.working_pages==2 && peak.jobs==2 && peak.outstanding_jobs==2 && peak.buffers==2 && s.peak_results==2 &&
                s.rejected==3,"pressure fixture did not actually reach every bound");
        std::cout<<"concurrent programs=2 backpressure="<<s.rejected<<" working_peak="<<peak.working_pages
                 <<" job_peak="<<peak.jobs<<" outstanding_job_peak="<<peak.outstanding_jobs
                 <<" buffer_peak="<<peak.buffers<<" result_peak="<<s.peak_results
                 <<" extent_peak="<<peak.extents<<"\n";
    }
    destroyed(store);
    ssd_quota_test::quota_contract(ssd_test::fresh_file(root,"p5-quota-snapshot"),oracle);
}

class Pcg32 {
public:
    explicit Pcg32(std::uint64_t seed) {
        next(); state_+=seed; next();
    }
    std::uint32_t next() {
        const auto old=state_;
        state_=old*UINT64_C(6364136223846793005)+109; // (stream 54 << 1) | 1
        const auto shifted=static_cast<std::uint32_t>(((old>>18)^old)>>27);
        const auto rotation=static_cast<unsigned>(old>>59);
        return (shifted>>rotation)|(shifted<<((32-rotation)&31));
    }
    std::size_t choose(std::size_t count) {
        const auto bound=static_cast<std::uint32_t>(count);
        const auto threshold=(0u-bound)%bound;
        for(;;) { const auto draw=next(); if(draw>=threshold) return draw%bound; }
    }
private:
    std::uint64_t state_=0;
};

// Choices 10/11 belong to the two producers, 20/21 take their writes,
// 30/31 submit long reads and 40/41 consume them. 50 is a third-slot probe,
// 60 dequeues the next model tick, and 70 releases exactly one real SSD job.
struct Workload {
    Session& s;
    const std::array<Page,2>& pages;
    std::vector<std::uint8_t> expected;
    std::array<bool,2> submitted{},committed{},reading{},consumed{};
    bool offered_probe=false, closed=false, aborted=false;
    std::size_t model_steps=0, io_steps=0;
    explicit Workload(Session& session,const std::array<Page,2>& source):s(session),pages(source) {
        for(const auto& page:source) expected.insert(expected.end(),page.begin(),page.end());
    }
    std::vector<unsigned> enabled() {
        std::vector<unsigned> ids;
        for(unsigned p=0;p<2;++p) {
            if(!closed && !submitted[p]) ids.push_back(10+p);
            if(submitted[p] && !committed[p] && s.writes.status(GlobalRequestId{1+p})==WriteTicketState::Committed)
                ids.push_back(20+p);
            if(!closed && committed[0] && committed[1] && !reading[p]) ids.push_back(30+p);
            if(reading[p] && !consumed[p] && s.reads.peek(GlobalRequestId{3+p})) ids.push_back(40+p);
        }
        if(!closed && reading[0] && reading[1] && !consumed[0] && !consumed[1] && !offered_probe)
            ids.push_back(50);
        // Both producers offer their first page at the same model frontier.
        // Keep the physical worker paused until both offers have registered.
        if(submitted[0] && submitted[1]) {
            if(s.sim.next_event_time()) ids.push_back(60);
            if(s.store.can_step()) ids.push_back(70);
        }
        std::sort(ids.begin(),ids.end());
        return ids;
    }
    const char* execute(unsigned id) {
        const unsigned p=id%10;
        switch(id/10) {
        case 1:
            require(s.write(1+p,p*4096,pages[p])==InputDisposition::Registered,"producer write was refused");
            submitted[p]=true; return "write-registered";
        case 2:
            s.finish_write(1+p); committed[p]=true; return "write-consumed";
        case 3:
            require(s.read(3+p,p*64,8192-128*p)==InputDisposition::Registered,"long read was refused");
            reading[p]=true; return "read-registered";
        case 4:
            s.consume(3+p,expected.data()+p*64,8192-128*p,aborted);
            consumed[p]=true; return aborted?"cancel-consumed":"bytes-consumed";
        case 5:
            require(s.read(9,64,64)==InputDisposition::Backpressured,"third output escaped the two-slot limit");
            offered_probe=true; return "backpressure-rollback";
        case 6: s.model_step(); ++model_steps; return "model-tick";
        case 7: s.physical_step(); ++io_steps; return "ssd-action";
        default: throw std::logic_error("unknown scheduler choice");
        }
    }
    void close(bool cancel) {
        require(committed[0] && committed[1] && reading[0] && reading[1] && !consumed[0] && !consumed[1],
                "cutoff did not exercise two outstanding consumer requests");
        closed=true; aborted=cancel;
        s.sim.close_input();
        if(cancel) s.reads.abort();
        bool rejected=false;
        try { (void)s.read(19,0,64); } catch(const std::logic_error&) { rejected=true; }
        require(rejected && !s.sim.host().results().count(GlobalRequestId{19}),"closed session accepted input");
    }
};

std::string list(const std::vector<unsigned>& choices) {
    std::ostringstream line;
    for(auto id:choices) { if(line.tellp()>0) line<<','; line<<id; }
    return line.str();
}

void stress_run(const fs::path& root,const std::array<Page,2>& pages,unsigned seed,bool abort) {
    const auto mode=abort?"abort":"graceful";
    const auto file=ssd_test::fresh_file(root,"p5-"+std::to_string(seed)+"-"+mode);
    std::optional<SsdStore> backing(std::in_place,file,quotas());
    auto& store=*backing;
    std::array<std::uint64_t,2> offsets{};
    ssd_test::record(store.info(),file);
    std::ofstream sequence(file.string()+".schedule.tsv");
    sequence.exceptions(std::ios::badbit|std::ios::failbit);
    sequence<<"seed\tmode\tstep\tproducer\tenabled\tchoice\tresult\tmodel_tick\textents\tworking_pages\tjobs\tbuffers\tresults\tinput_closed\toutstanding_jobs\n";
    Pcg32 rng(seed);
    {
        Session s(store);
        Workload work(s,pages);
        for(unsigned step=1;step<=256;++step) {
            auto choices=work.enabled();
            if(choices.empty()) {
                std::cerr<<"seed="<<seed<<" mode="<<mode<<" exhausted at step="<<step<<" tick="<<s.sim.now().value<<'\n';
                throw std::runtime_error("no eligible action at a frozen stress step");
            }
            const unsigned id=choices[rng.choose(choices.size())];
            const auto action=work.execute(id);
            if(step==128) work.close(abort);
            s.accounted();
            const auto use=store.usage();
            sequence<<seed<<'\t'<<mode<<'\t'<<step<<'\t'<<(id<50?std::to_string(id%10):"-")<<'\t'
                    <<list(choices)<<'\t'<<id<<'\t'<<action<<'\t'<<s.sim.now().value<<'\t'<<use.extents
                    <<'\t'<<use.working_pages<<'\t'<<use.jobs<<'\t'<<use.buffers<<'\t'<<s.read_owners
                    <<'\t'<<work.closed<<'\t'<<use.outstanding_jobs<<std::endl;
        }
        unsigned tail=0;
        for(;;) {
            auto choices=work.enabled();
            if(choices.empty()) break;
            require(++tail<20000,"stress shutdown made no bounded progress");
            work.execute(choices.front());
        }
        require(work.offered_probe && work.consumed[0] && work.consumed[1] && s.callbacks.size()==4 &&
                work.model_steps && work.io_steps,"missing frozen workload, terminal or real action");
        s.closed(abort,2,2);
        for(ChannelId channel=0;channel<2;++channel) {
            const auto page=s.writes.nand({channel,0,0,0,0,0});
            require(page && page->ready,"committed NAND disappeared during shutdown");
            offsets[channel]=page->extent.offset();
        }
        const auto peak=store.peak();
        require(peak.working_pages==2 && peak.jobs==2 && peak.buffers==2 && s.peak_results==2,
                "seeded workload did not reach intended pressure");
        std::cout<<"seed="<<seed<<" mode="<<mode<<" choices=256 stop_admission=128 model_steps="<<work.model_steps
                 <<" physical_steps="<<work.io_steps<<" drain_choices="<<tail<<" rollbacks="<<s.rejected
                 <<" working_peak="<<peak.working_pages<<" job_peak="<<peak.jobs<<" outstanding_job_peak="<<peak.outstanding_jobs
                 <<" buffer_peak="<<peak.buffers
                 <<" result_peak="<<s.peak_results<<" extent_peak="<<peak.extents
                 <<" persistent_extents="<<store.usage().extents<<" model_drained=1 external_drained=1\n";
    }
    destroyed(store);
    backing.reset();
    DirectFile independent(file,DirectFileMode::OpenReadOnly);
    AlignedPage buffer(independent.info().alignment_bytes);
    for(unsigned p=0;p<2;++p)
        require(independent.read(offsets[p],buffer.data(),dlu_bytes)==dlu_bytes &&
                std::equal(pages[p].begin(),pages[p].end(),buffer.data()),
                "read-only reopen after shutdown returned an incorrect committed page");
    std::cout<<"seed="<<seed<<" mode="<<mode
             <<" destroyed_extents=0 destroyed_jobs=0 destroyed_working_pages=0 reopened_bytes=8192\n";
}
} // namespace

int main(int argc,char** argv) try {
    if(argc!=4) throw std::invalid_argument("expected scenario, physical SSD directory and oracle directory");
    const std::string scenario=argv[1];
    if(scenario=="bounded_pressure") bounded_pressure(argv[2],argv[3]);
    else if(scenario=="close_stress_sanitizers") {
        const std::array<Page,2> pages{ssd_test::oracle(argv[3],"page-0-v17.bin"),
                                       ssd_test::oracle(argv[3],"page-1-v17.bin")};
        for(unsigned seed:{17u,73u,20261120u})
            for(bool cancel:{false,true}) stress_run(argv[2],pages,seed,cancel);
    } else throw std::invalid_argument("unknown stress scenario");
    return 0;
} catch(const std::exception& error) {
    std::cerr<<error.what()<<'\n';
    return 1;
}
