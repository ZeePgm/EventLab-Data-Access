#include "hbf_eventlab/data/ram_store.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#include <psapi.h>
#elif defined(__linux__)
#include <sstream>
#endif

#include <array>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
namespace fs = std::filesystem;
namespace {
using Clock = std::chrono::steady_clock;
constexpr std::size_t page = 4096;
using Bytes = std::array<std::uint8_t, page>;

void check(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}

#if defined(_WIN32)
// Preserve the original Windows trace schema used by the R2 archive.
constexpr char process_memory_columns[] = "\trss\tprivate_commit";

void write_process_memory(std::ostream& trace) {
    PROCESS_MEMORY_COUNTERS_EX os{};
    os.cb=sizeof(os);
    check(GetProcessMemoryInfo(GetCurrentProcess(),reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&os),sizeof(os)) != 0,
          "GetProcessMemoryInfo failed");
    trace << '\t' << os.WorkingSetSize << '\t' << os.PrivateUsage;
}
#elif defined(__linux__)
constexpr char process_memory_columns[] = "\tlinux_rss_bytes";

void write_process_memory(std::ostream& trace) {
    std::ifstream rollup("/proc/self/smaps_rollup");
    std::string line;
    while (std::getline(rollup, line)) {
        if (line.rfind("Rss:", 0) != 0) continue;
        std::istringstream value(line.substr(4));
        std::uint64_t kib = 0;
        std::string unit;
        check(bool(value >> kib >> unit) && unit == "kB" && kib > 0,
              "invalid Rss in /proc/self/smaps_rollup");
        trace << '\t' << kib * 1024;
        return;
    }
    throw std::runtime_error("cannot read Rss from /proc/self/smaps_rollup");
}
#else
#error RAM resource sampling requires Windows or Linux
#endif

Bytes input(const fs::path& fixtures, unsigned i) {
    const auto name = "object-" + std::to_string(1+i/4) + "-v" + std::to_string(17+i/2%2) + ".bin";
    std::ifstream file(fixtures/name, std::ios::binary);
    file.seekg(page*(i%2));
    Bytes bytes;
    check(bool(file.read(reinterpret_cast<char*>(bytes.data()),bytes.size())), "missing frozen fixture page");
    return bytes;
}

struct Audit {
    std::ofstream memory, bytes;
    explicit Audit(const fs::path& dir) : memory(dir/"resources.tsv"), bytes(dir/"observed.bin",std::ios::binary) {
        memory << "event\tcycle\twall_ns\tlogical\tregistered\treserved\tbacking\tpeak_backing\tvalid\tstaging\tpeak_staging"
                  "\tallocations\treleases\textents\tjobs\tinflight\tworking_pages\tcapture\tresults\tresult_bytes"
                  "\tstage_input_copy\tstage_result_copy" << process_memory_columns << '\n';
    }
    void sample(const char* event, RamStore& store, unsigned cycle=0,
                const WriteLifecycle* writes=nullptr, const ReadLifecycle* reads=nullptr) {
        const auto m=store.memory();
        const auto u=store.usage();
        const auto copies=store.staging_copies();
        check(!m.audit_failed,"RAM allocation audit failed");
        const auto now=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
        memory << event << '\t' << cycle << '\t' << now << '\t' << m.logical_bytes << '\t' << m.registered_bytes
               << '\t' << m.reserved_bytes << '\t' << m.backing_bytes << '\t' << m.peak_backing_bytes << '\t' << m.valid_bytes
               << '\t' << m.staging_bytes << '\t' << m.peak_staging_bytes << '\t' << m.allocations << '\t' << m.releases
               << '\t' << u.extents << '\t' << u.jobs << '\t' << u.outstanding_jobs << '\t' << u.working_pages
               << '\t' << (writes?writes->captured_bytes():0)
               << '\t' << (reads?reads->outstanding_results():0) << '\t' << (reads?reads->result_bytes():0)
               << '\t' << copies.captured_bytes << '\t' << copies.returned_bytes;
        write_process_memory(memory);
        memory << std::endl;
        check(bool(memory), "resource trace failed");
    }
    void observe(const std::uint8_t* data, std::size_t n) {
        bytes.write(reinterpret_cast<const char*>(data),n);
        check(bool(bytes), "byte observation failed");
    }
};

StoreConfig limits(std::array<std::size_t,5> regions, std::size_t jobs) {
    StoreConfig result;
    result.region_pages=regions;
    result.jobs=result.buffers=result.working_pages=jobs;
    return result;
}

void wait(ByteStore& port, StoreJob job, std::size_t bytes=page, std::uint8_t* dst=nullptr) {
    auto result=port.wait(job,dst,dst ? bytes : 0);
    check(result.status==StoreStatus::Ok && result.actual_bytes==bytes && result.expected_bytes==bytes,
          "incomplete RAM operation");
}

void denied_read(RamStore& store, const StoreExtent& extent, std::size_t offset) {
    bool denied=false;
    try { store.try_read(extent,64,offset); }
    catch (const std::invalid_argument&) { denied=true; }
    check(denied && !store.failed() && !store.usage().outstanding_jobs, "uninitialized range accepted or poisoned session");
}

void sparse(const fs::path& dir, const fs::path& fixtures, Audit& audit) {
    RamStore store(dir/"medium",limits({0,0,4,0,0},2),8192);
    const auto a=input(fixtures,0);
    audit.sample("open",store);
    std::array<StoreExtent,4> ranges;
    for(auto& r:ranges) r=store.allocate(StoreRegion::Nand).value();
    denied_read(store,ranges[0],128);
    audit.sample("logical-only",store);
    store.pause_after_issue(true);
    auto write=store.try_write(ranges[0],a.data()+128,64,128).value();
    check(store.wait_issued(write),"first sparse write did not issue");
    check(!store.valid(ranges[0],128,64),"write marked valid before the copy");
    audit.sample("allocated-before-first-payload-write",store);
    store.pause_after_issue(false);
    wait(store,write,64);
    check(store.valid(ranges[0],128,64) && !store.valid(ranges[0],127,65) &&
          !store.valid(ranges[0],192,1), "partial range validity mismatch");
    denied_read(store,ranges[0],192);
    Bytes returned{};
    wait(store,store.try_read(ranges[0],64,128).value(),64,returned.data());
    audit.observe(returned.data(),64);
    audit.sample("one-partial",store);
    auto alias=ranges[0];
    audit.sample("two-live-aliases",store);
    ranges[0]={};
    audit.sample("shared-alias",store);
    wait(store,store.try_write(ranges[1],a.data()).value());
    audit.sample("cap-full",store);
    check(!store.try_write(ranges[2],a.data()) && !store.valid(ranges[2],0,1), "backing limit bypassed");
    audit.sample("cap-refused",store);
    alias={};
    audit.sample("last-reference",store);
    wait(store,store.try_write(ranges[2],a.data()).value());
    audit.sample("same-input-retried",store);
    ranges={};
    store.close();
    audit.sample("closed",store);
}

void byte_cases(const fs::path& dir, const fs::path& fixtures, Audit& audit) {
    RamStore store(dir/"medium",limits({0,0,8,1,0},2),9*page);
    std::array<StoreExtent,8> ranges;
    for (auto& r:ranges) r=store.allocate(StoreRegion::Nand).value();
    for(unsigned i:{7u,0u,3u,4u,1u,6u,2u,5u}) {
        auto bytes=input(fixtures,i);
        store.pause_after_issue(true);
        auto job=store.try_write(ranges[i],bytes.data()).value();
        check(store.wait_issued(job),"write failed to reach pre-copy barrier");
        audit.sample("issued-capture-held",store,i);
        bytes.fill(0xea);
        audit.sample("source-overwritten-worker-paused",store,i);
        store.pause_after_issue(false);
        wait(store,job);
    }
    std::array<Bytes,8> aggregate{};
    for(unsigned n=0;n<512;++n) {
        const auto sector=(n*37)%512;
        const auto index=sector/64;
        const auto offset=64*(sector%64);
        wait(store,store.try_read(ranges[index],64,offset).value(),64,aggregate[index].data()+offset);
    }
    for(const auto& bytes:aggregate) audit.observe(bytes.data(),bytes.size());
    auto destination=store.allocate(StoreRegion::Cache).value();
    wait(store,store.try_copy(ranges[7],destination).value());
    Bytes full{};
    wait(store,store.try_read(destination).value(),page,full.data());
    audit.observe(full.data(),full.size());
    std::array<std::uint8_t,97> span{};
    wait(store,store.try_read(ranges[0],17,4079).value(),17,span.data());
    wait(store,store.try_read(ranges[1],80,0).value(),80,span.data()+17);
    audit.observe(span.data(),span.size());
    audit.sample("readback",store);
    ranges={}; destination={};
    store.close();
    audit.sample("closed",store);
}

void borrowed(const fs::path& dir, const fs::path& fixtures, Audit& audit) {
    RamStore store(dir/"medium",limits({0,0,1,0,0},1),page);
    auto range=store.allocate(StoreRegion::Nand).value();
    auto caller=input(fixtures,0);
    const auto* borrowed_address=caller.data();
    audit.sample("borrow-caller-address",store);
    caller.fill(0xea);
    audit.sample("overwrite-before-submission",store);
    wait(store,store.try_write(range,borrowed_address).value());
    Bytes returned{};
    wait(store,store.try_read(range).value(),page,returned.data());
    audit.observe(returned.data(),returned.size());
    audit.sample("read-borrowed-input",store);
    range={};
    store.close();
    audit.sample("closed",store);
}

void quotas(const fs::path& dir, const fs::path& fixtures, Audit& audit) {
    RamStore store(dir/"medium",limits({1,1,1,1,1},1),5*page);
    const auto a=input(fixtures,0);
    auto range=store.allocate(StoreRegion::Nand);
    audit.sample("region-full",store);
    check(!store.allocate(StoreRegion::Nand),"region overcommit");
    audit.sample("region-refused",store);
    range.reset();
    range=store.allocate(StoreRegion::Nand);
    check(bool(range),"region retry");
    audit.sample("region-retried",store);
    auto lane=store.try_reserve_lane();
    audit.sample("job-full",store);
    check(lane && !store.try_write(*range,a.data()),"job overcommit");
    audit.sample("job-refused",store);
    lane.reset();
    wait(store,store.try_write(*range,a.data()).value());
    audit.sample("job-retried",store);
    auto work=store.try_working_page();
    audit.sample("working-full",store);
    check(work && !store.try_working_page(),"working page overcommit");
    audit.sample("working-refused",store);
    work.reset();
    work=store.try_working_page();
    check(bool(work),"working page retry");
    audit.sample("working-retried",store);
    work.reset();
    {
        WriteLifecycle writes(store,WriteLimits{page,16,1,256});
        auto capture=writes.try_capture(a.data(),page);
        audit.sample("capture-full",store,0,&writes);
        check(capture && !writes.try_capture(a.data(),page),"capture overcommit");
        audit.sample("capture-refused",store,0,&writes);
        capture.reset();
        capture=writes.try_capture(a.data(),page);
        check(bool(capture),"capture retry");
        audit.sample("capture-retried",store,0,&writes);
    }
    store.close();
    audit.sample("close-held",store);
    bool stopped=false;
    try { store.try_read(*range); } catch (const StoreStopped&) { stopped=true; }
    check(stopped,"close admitted new work");
    range.reset();
    audit.sample("closed",store);
}

ResolvedSimulationConfiguration model_config() {
    SimulationConfiguration cfg;
    cfg.device.geometry={1,1,1,4,4,1};
    cfg.host.writes=WriteCommandMode::Burst4096;
    cfg.host.hints=ReadHintMode::AllRegular;
    cfg.host.retained_fragments=0;
    cfg.host.max_resident_fragments=128;
    return resolve_configuration(cfg);
}

void cycles(const fs::path& dir, const fs::path& fixtures, Audit& audit) {
    RamStore store(dir/"medium",limits({8,8,16,2,2},8),147456);
    audit.sample("open",store);
    {
        WriteLifecycle writes(store,WriteLimits{32768,16,1,256});
        ReadLifecycle reads(store,writes,ReadLimits{1,128});
        SimulationSession sim(model_config());
        sim.set_data_port(reads);
        std::map<GlobalRequestId,unsigned> callbacks;
        sim.set_completion_handler([&](const GlobalCompletion& done) {
            check(done.result.state==LogicalResult::Success,"model failed");
            ++callbacks[done.result.id];
        });
        auto drain = [&](GlobalRequestId id) {
            const auto until=Clock::now()+std::chrono::seconds(10);
            while (!callbacks.count(id)) {
                auto next=sim.next_event_time();
                check(next && Clock::now()<until,"model drain deadline or missing event");
                sim.advance_before(Tick{checked_add(next->value,1)});
            }
            reads.drain_io();
            check(callbacks.at(id)==1 && Clock::now()<until,"request drain exceeded");
        };
        auto request = [&](unsigned id,Op op,unsigned address,unsigned n,std::uint64_t content) {
            GlobalRequest r{GlobalRequestId{id},op,GlobalByteAddress{address},n,content};
            r.not_before=Tick{checked_add(sim.now().value,1)};
            return r;
        };
        for(unsigned cycle=0;cycle<32;++cycle) {
            const auto id=3*cycle+1, off=64*(cycle%63);
            const auto object_version=100+cycle;
            {
                auto original=input(fixtures,cycle%8);
                std::vector<std::uint8_t> caller(original.begin(),original.end());
                auto captured=writes.try_capture(caller.data(),caller.size());
                check(bool(captured),"capture rejected");
                audit.sample("captured",store,cycle,&writes,&reads);
                std::fill(caller.begin(),caller.end(),0xea);
                std::vector<std::uint8_t>().swap(caller);
                audit.sample("caller-overwritten-and-released",store,cycle,&writes,&reads);
                auto write=request(id,Op::Write,0,page,object_version);
                write.bytes_source=std::move(*captured);
                check(sim.try_submit(write).disposition==InputDisposition::Registered,"write rejected");
            }
            drain(GlobalRequestId{id});
            auto committed=writes.take(GlobalRequestId{id});
            check(committed && committed->state==WriteTicketState::Committed,"write did not physically commit");
            auto first=request(id+1,Op::Read,off,64,0);
            first.expected_content=object_version;
            check(sim.try_submit(first).disposition==InputDisposition::Registered,"first read rejected");
            drain(first.id);
            auto* result=reads.peek(first.id);
            check(result && result->state==ReadTicketState::Ready && result->bytes.size()==64,"first read invalid");
            audit.observe(result->bytes.data(),result->bytes.size());
            auto second=request(id+2,Op::Read,off+64,64,0);
            second.expected_content=object_version;
            audit.sample("result-full",store,cycle,&writes,&reads);
            auto now=sim.now();
            auto next=sim.next_event_time();
            check(sim.try_submit(second).disposition==InputDisposition::Backpressured,"result slot overcommit");
            check(sim.now()==now && sim.next_event_time()==next && !callbacks.count(second.id),"rejection changed model");
            audit.sample("result-refused",store,cycle,&writes,&reads);
            check(reads.consume(first.id),"consume first");
            check(sim.try_submit(second).disposition==InputDisposition::Registered,"same read retry rejected");
            drain(second.id);
            result=reads.peek(second.id);
            check(result && result->state==ReadTicketState::Ready && result->bytes.size()==64,"second read invalid");
            audit.observe(result->bytes.data(),result->bytes.size());
            check(reads.consume(second.id) && !reads.consume(second.id),"duplicate consume");
            reads.drain_io();
            audit.sample("request-drain",store,cycle,&writes,&reads);
        }
        sim.close_input();
        const auto report=sim.run_to_completion();
        check(report.run.status==RunStatus::Completed && report.run.workload_success &&
              report.run.host.drained() && report.run.device.drained() && callbacks.size()==96,
              "model completion or callback count");
    }
    audit.sample("unregistered",store);
    const auto start=Clock::now();
    store.close();
    check(Clock::now()-start<std::chrono::seconds(30),"close deadline");
    audit.sample("closed",store);
}
}

int main(int argc,char** argv) {
    try {
        check(argc==4,"CASE NEW_OUTPUT FIXTURE_BYTES required");
        const std::string name=argv[1];
        const fs::path dir=argv[2], fixtures=argv[3];
        check(fs::create_directory(dir),"fresh case directory required");
        Audit audit(dir);
        if(name=="sparse") sparse(dir,fixtures,audit);
        else if(name=="bytes") byte_cases(dir,fixtures,audit);
        else if(name=="borrowed") borrowed(dir,fixtures,audit);
        else if(name=="quotas") quotas(dir,fixtures,audit);
        else if(name=="cycles") cycles(dir,fixtures,audit);
        else throw std::invalid_argument("unknown R2 case");
    } catch(const std::exception& error) {
        std::cerr << error.what() << std::endl; return 1;
    }
    return 0;
}
