#define NOMINMAX
#include <windows.h>
#include <psapi.h>
#include "hbf_eventlab/data/ram_store.hpp"
#include "hbf_eventlab/data/ssd_store.hpp"
#include <array>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>

namespace fs=std::filesystem;
using namespace hbf_eventlab::data;
namespace {
constexpr std::size_t page=4096;
using Clock=std::chrono::steady_clock;
using Time=std::uint64_t;
Time stamp() {return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();}
void need(bool ok,const char* text) {if(!ok) throw std::runtime_error(text);}
struct Sink final : StoreProfileSink {
    explicit Sink(std::size_t cap):rows(cap){}
    std::vector<StoreProfileRecord> rows;
    std::atomic<std::size_t> count{0};
    void record(const StoreProfileRecord& item) noexcept override {
        auto i=count.fetch_add(1,std::memory_order_relaxed);
        if(i<rows.size()) rows[i]=item;
    }
    void save(const fs::path& dir) {
        const auto n=count.load();
        need(n<=rows.size(),"trace overflow");
        std::ofstream out(dir/"worker.tsv");
        out<<"clock_domain\twall_ns\tsession\tjob\tjob_slot\tevent\tbytes\n";
        const char* names[]={"queued","dispatched","read-begin","read-end","write-begin","write-end",
                             "copy-begin","copy-end","published","consumed"};
        for(std::size_t i=0;i<n;++i) {
            const auto& x=rows[i];
            out<<"steady_ns\t"<<x.wall_ns<<'\t'<<x.job.session<<'\t'<<x.job.generation<<'\t'<<x.job.slot
               <<'\t'<<names[static_cast<unsigned>(x.event)]<<'\t'<<x.bytes<<'\n';
        }
        need(bool(out),"worker trace write");
    }
};
struct Client {
    std::size_t i;
    const char* kind;
    StoreJob job;
    Time eligible,returned,wait_enter,consume;
};
struct Mark {const char* name;Time t;};
struct Sample {
    const char* name;
    Time t;
    StoreUsage u,peak;
    StagingCopies copies;
    RamUsage ram;
    PROCESS_MEMORY_COUNTERS_EX os{};
};
void report(const fs::path& dir,const std::vector<Mark>& marks,const std::vector<Client>& clients,
            const std::vector<Sample>& samples,std::size_t input,std::size_t output,
            std::size_t metadata,std::size_t handles,std::size_t alignment) {
    std::ofstream phases(dir/"boundaries.tsv"), command(dir/"client.tsv"), mem(dir/"memory.tsv");
    phases<<"event\twall_ns\tclock_domain\n";
    for(auto m:marks) phases<<m.name<<'\t'<<m.t<<"\tsteady_ns\n";
    command<<"index\top\tsession\tjob\tslot\teligible_ns\treturned_ns\twait_enter_ns\tconsume_ns\tclock_domain\n";
    for(auto c:clients) command<<c.i<<'\t'<<c.kind<<'\t'<<c.job.session<<'\t'<<c.job.generation<<'\t'
       <<c.job.slot<<'\t'<<c.eligible<<'\t'<<c.returned<<'\t'<<c.wait_enter<<'\t'<<c.consume<<"\tsteady_ns\n";
    mem<<"event\twall_ns\textents\tjobs\tworking_pages\tbuffers\tinflight\tpeak_jobs\tpeak_inflight\tpeak_working"
         "\tcaptured_bytes\tcaptured_calls\treturned_bytes\treturned_calls\tlogical\tregistered\tbacking\tbacking_peak"
         "\tvalid\tstaging\tstaging_peak\tallocs\treleases\tram_read\tram_write\tram_copy\trss\tprivate_commit\n";
    for(const auto& m:samples) mem<<m.name<<'\t'<<m.t<<'\t'<<m.u.extents<<'\t'<<m.u.jobs<<'\t'<<m.u.working_pages
      <<'\t'<<m.u.buffers<<'\t'<<m.u.outstanding_jobs<<'\t'<<m.peak.jobs<<'\t'<<m.peak.outstanding_jobs<<'\t'
      <<m.peak.working_pages<<'\t'<<m.copies.captured_bytes<<'\t'<<m.copies.captured_calls<<'\t'<<m.copies.returned_bytes
      <<'\t'<<m.copies.returned_calls<<'\t'<<m.ram.logical_bytes<<'\t'<<m.ram.registered_bytes<<'\t'<<m.ram.backing_bytes
      <<'\t'<<m.ram.peak_backing_bytes<<'\t'<<m.ram.valid_bytes<<'\t'<<m.ram.staging_bytes<<'\t'<<m.ram.peak_staging_bytes
      <<'\t'<<m.ram.allocations<<'\t'<<m.ram.releases<<'\t'<<m.ram.read_bytes<<'\t'<<m.ram.write_bytes<<'\t'<<m.ram.copy_bytes
      <<'\t'<<m.os.WorkingSetSize<<'\t'<<m.os.PrivateUsage<<'\n';
    std::ofstream classes(dir/"host-buffers.tsv");
    classes<<"input_bytes\treturn_bytes\tprofile_metadata_capacity\thandle_vector_capacity\tssd_alignment\taudit_payload_copies\n"
           <<input<<'\t'<<output<<'\t'<<metadata<<'\t'<<handles<<'\t'<<alignment<<"\t0\n";
    need(bool(phases)&&bool(command)&&bool(mem)&&bool(classes),"write profile");
}
}
int main(int argc,char** argv) try {
    need(argc==5,"BACKEND W-PAGE|W-BULK INPUT NEW_DIR");
    const std::string backend=argv[1],load=argv[2];
    const fs::path input_path=argv[3],dir=argv[4];
    need((backend=="ram"||backend=="ssd") && (load=="W-PAGE"||load=="W-BULK"),"profile arguments");
    need(fs::create_directory(dir),"fresh case directory");
    const bool bulk=load=="W-BULK";
    const std::size_t n=bulk?1536:8, slots=bulk?n:1;
    std::vector<Mark> phases;
    phases.reserve(16);
    auto mark=[&](const char* key){phases.push_back({key,stamp()});};
    mark("source-start");
    std::vector<std::uint8_t> input(n*page),result(n*page);
    std::ifstream file(input_path,std::ios::binary);
    need(bool(file.read(reinterpret_cast<char*>(input.data()),input.size())) && file.peek()==EOF,"input size");
    file.close();
    mark("source-ready");
    const bool ram=backend=="ram";
    Sink sink(n*(ram?18:20));
    std::vector<Client> clients; clients.reserve(3*n);
    std::vector<Sample> samples; samples.reserve(6);
    StoreConfig cfg;
    cfg.region_pages={0,0,slots,slots,0};
    cfg.jobs=cfg.buffers=cfg.working_pages=1;
    cfg.profile_sink=&sink;
    std::unique_ptr<ByteStore> store;
    std::size_t alignment=0;
    if(ram) store=std::make_unique<RamStore>(dir/"medium",cfg,2*slots*page);
    else {
        auto native=std::make_unique<SsdStore>(dir/"medium",cfg);
        alignment=native->info().alignment_bytes;
        store=std::move(native);
    }
    auto sample=[&](const char* name) {
        Sample m{name,stamp(),store->usage(),store->peak(),store->staging_copies(),{}};
        if(ram) m.ram=static_cast<RamStore&>(*store).memory();
        m.os.cb=sizeof(m.os);
        need(GetProcessMemoryInfo(GetCurrentProcess(),reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&m.os),sizeof(m.os))!=0,"process memory");
        samples.push_back(m);
    };
    std::vector<StoreExtent> src,dst;
    src.reserve(slots); dst.reserve(slots);
    sample("pre-service");
    mark("start");
    for(std::size_t i=0;i<slots;++i) {
        src.push_back(store->allocate(StoreRegion::Nand).value());
        dst.push_back(store->allocate(StoreRegion::Cache).value());
    }
    mark("registered");
    for(std::size_t i=0;i<n;++i) {
        auto op=[&](const char* name, auto submit,std::uint8_t* target=nullptr){
            const auto eligible=stamp();
            const auto job=submit().value();
            const auto returned=stamp(),wait_enter=stamp();
            auto done=store->wait(job,target,target?page:0);
            const auto taken=stamp();
            need(done.status==StoreStatus::Ok && done.expected_bytes==page && done.actual_bytes==page,"store terminal");
            clients.push_back({i,name,job,eligible,returned,wait_enter,taken});
        };
        auto slot=bulk?i:0;
        op("write",[&]{return store->try_write(src[slot],input.data()+page*i);});
        op("copy",[&]{return store->try_copy(src[slot],dst[slot]);});
        op("read",[&]{return store->try_read(dst[slot]);},result.data()+i*page);
    }
    mark("last-consumed");
    store->wait_dispatch_idle();
    mark("request-drain");
    sample("request-drain");
    mark("unregister-start");
    src.clear();dst.clear();
    mark("unregister-end");
    store->close();
    mark("close-end");
    sample("closed");
    if(!ram) {
        HANDLE file_handle=CreateFileW((dir/"medium").c_str(),FILE_READ_ATTRIBUTES,FILE_SHARE_READ,nullptr,
                                       OPEN_EXISTING,FILE_ATTRIBUTE_NORMAL,nullptr);
        need(file_handle!=INVALID_HANDLE_VALUE,"cannot inspect closed physical file");
        FILE_STANDARD_INFO info{};
        const auto result=GetFileInformationByHandleEx(file_handle,FileStandardInfo,&info,sizeof(info));
        CloseHandle(file_handle);
        need(result!=0,"cannot observe file allocation size");
        std::ofstream allocation(dir/"ssd-allocation.tsv");
        allocation<<"end_of_file\tphysical_allocation\n"<<info.EndOfFile.QuadPart<<'\t'<<info.AllocationSize.QuadPart<<'\n';
        need(bool(allocation),"disk allocation receipt");
    }
    // Content checks and archival follow every measured endpoint.
    need(input==result,"actual page content mismatch");
    std::ofstream actual(dir/"actual.bin",std::ios::binary);
    actual.write(reinterpret_cast<const char*>(result.data()),result.size());
    need(bool(actual),"actual archive");
    sink.save(dir);
    report(dir,phases,clients,samples,input.capacity(),result.capacity(),sink.rows.capacity()*sizeof(StoreProfileRecord)
      +clients.capacity()*sizeof(Client)+samples.capacity()*sizeof(Sample)+phases.capacity()*sizeof(Mark),
      (src.capacity()+dst.capacity())*sizeof(StoreExtent),alignment);
    return 0;
} catch(const std::exception& e) {std::cerr<<e.what()<<'\n';return 1;}
