#pragma once
#include "gpu_byte_store.hpp"
#include "gpu_run_trace.hpp"
#include <atomic>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <psapi.h>
#endif

namespace gpu_store_test {
struct ChainProfile final : data::StoreProfileSink {
    struct Scalar {const char* event;std::uint64_t wall, key, offset, bytes;};
    struct Reclaim {AsyncPayloadKey key;std::uint64_t wall;bool fence;};
    struct Snapshot {const char* phase;std::uint64_t wall;data::StoreUsage usage,peak;data::StagingCopies copies;
                     data::RamUsage ram;std::size_t captured,results;std::uint64_t rss,commit,rss_peak;};
    std::vector<data::StoreProfileRecord> work;
    std::vector<Scalar> scalars;
    std::vector<Reclaim> reclaimed;
    std::vector<Reclaim> leased;
    std::vector<Snapshot> snapshots;
    std::atomic<std::size_t> count{0};
    bool overflow=false;
    ChainProfile():work(8192) {scalars.reserve(2048);reclaimed.reserve(128);leased.reserve(128);snapshots.reserve(4);}
    void record(const data::StoreProfileRecord& r) noexcept override {
        const auto i=count.fetch_add(1,std::memory_order_relaxed);if(i<work.size())work[i]=r;
    }
    void mark(const char* event,std::uint64_t key,std::size_t offset,std::size_t bytes) {
        if(scalars.size()>=2048){overflow=true;return;}
        scalars.push_back({event,wall_ns(),key,offset,bytes});
    }
    void attach(AsyncRuntimeOptions& opt,data::ReadLifecycle& reads) {
        opt.backend.on_payload_memory=[this](const char* event,const void* ptr,std::size_t bytes){
            mark(event,reinterpret_cast<std::uintptr_t>(ptr),0,bytes);
        };
        opt.on_result_reclaimed=[this](const AsyncPayloadKey& key,std::uint64_t wall,bool fence) {
            if(reclaimed.size()>=128){overflow=true;return;}reclaimed.push_back({key,wall,fence});
        };
        opt.on_result_leased=[this](const AsyncPayloadKey& key,std::uint64_t wall) {
            if(leased.size()>=128){overflow=true;return;}leased.push_back({key,wall,false});
        };
        reads.set_profile_observer([this](const char* event,hbf_eventlab::GlobalRequestId id,std::size_t offset,std::size_t bytes){
            mark(event,id.value,offset,bytes);
        });
    }
    void snap(const char* name,data::ByteStore& store,data::WriteLifecycle& writes,data::ReadLifecycle& reads) {
        data::RamUsage mem;
        if(auto* ram=dynamic_cast<data::RamStore*>(&store))mem=ram->memory();
        std::uint64_t rss=0,commit=0,rss_peak=0;
#ifdef _WIN32
        PROCESS_MEMORY_COUNTERS_EX os{};os.cb=sizeof(os);
        require(GetProcessMemoryInfo(GetCurrentProcess(),reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&os),sizeof(os))!=0,"OS memory query");
        rss=os.WorkingSetSize;commit=os.PrivateUsage;rss_peak=os.PeakWorkingSetSize;
#endif
        snapshots.push_back({name,wall_ns(),store.usage(),store.peak(),store.staging_copies(),mem,
                             writes.captured_bytes(),reads.result_bytes(),rss,commit,rss_peak});
    }
    void save(const fs::path& dir) const {
        require(!overflow && count<=work.size(),"chain observer budget exhausted");
        std::ofstream w(dir/"worker.tsv"),s(dir/"copy-and-eligibility.tsv"),r(dir/"reclaim.tsv"),m(dir/"memory.tsv");
        for(auto* f:{&w,&s,&r,&m})f->exceptions(std::ios::failbit|std::ios::badbit);
        const char* names[]={"queued","dispatched","read-begin","read-end","write-begin","write-end",
                             "copy-begin","copy-end","published","consumed"};
        w<<"clock_domain\twall_ns\tsession\tjob\tjob_slot\tevent\tbytes\n";
        for(std::size_t i=0;i<count;++i){const auto& x=work[i];w<<"steady_ns\t"<<x.wall_ns<<'\t'<<x.job.session<<'\t'<<x.job.generation<<'\t'<<x.job.slot
            <<'\t'<<names[static_cast<unsigned>(x.event)]<<'\t'<<x.bytes<<'\n';}
        s<<"clock_domain\twall_ns\tevent\tidentity\toffset\tbytes\n";
        for(const auto& x:scalars)s<<"steady_ns\t"<<x.wall<<'\t'<<x.event<<'\t'<<x.key<<'\t'<<x.offset<<'\t'<<x.bytes<<'\n';
        r<<"clock_domain\twall_ns\tlaunch\tproducer\tticket\tslot\tgeneration\tbytes\tfence\n";
        for(const auto& x:reclaimed)r<<"steady_ns\t"<<x.wall<<'\t'<<x.key.launch<<'\t'<<x.key.producer<<'\t'<<x.key.ticket<<'\t'<<x.key.slot
            <<'\t'<<x.key.generation<<'\t'<<x.key.bytes<<'\t'<<x.fence<<'\n';
        std::ofstream grants(dir/"grants.tsv");grants.exceptions(std::ios::badbit|std::ios::failbit);
        grants<<"clock_domain\twall_ns\tlaunch\tproducer\tticket\tslot\tgeneration\tbytes\n";
        for(const auto& x:leased)grants<<"steady_ns\t"<<x.wall<<'\t'<<x.key.launch<<'\t'<<x.key.producer<<'\t'<<x.key.ticket
            <<'\t'<<x.key.slot<<'\t'<<x.key.generation<<'\t'<<x.key.bytes<<'\n';
        m<<"phase\twall_ns\textents\tjobs\tworking\tbuffers\tinflight\tpeak_working\tpeak_buffers\tpeak_inflight\tstage_captured_bytes\tstage_captured_calls\tstage_returned_bytes\tstage_returned_calls\tlogical\tregistered\tbacking\tpeak_backing\tvalid\tstaging\tpeak_staging\tallocations\treleases\tram_reads\tram_writes\tram_copies\tram_zero\tcaptured\tresults\trss\tprivate_commit\tpeak_rss\tworking_allocations\n";
        for(const auto& x:snapshots)m<<x.phase<<'\t'<<x.wall<<'\t'<<x.usage.extents<<'\t'<<x.usage.jobs<<'\t'<<x.usage.working_pages<<'\t'<<x.usage.buffers
            <<'\t'<<x.usage.outstanding_jobs<<'\t'<<x.peak.working_pages<<'\t'<<x.peak.buffers<<'\t'<<x.peak.outstanding_jobs
            <<'\t'<<x.copies.captured_bytes<<'\t'<<x.copies.captured_calls<<'\t'<<x.copies.returned_bytes<<'\t'<<x.copies.returned_calls
            <<'\t'<<x.ram.logical_bytes<<'\t'<<x.ram.registered_bytes<<'\t'<<x.ram.backing_bytes<<'\t'<<x.ram.peak_backing_bytes
            <<'\t'<<x.ram.valid_bytes<<'\t'<<x.ram.staging_bytes<<'\t'<<x.ram.peak_staging_bytes<<'\t'<<x.ram.allocations<<'\t'<<x.ram.releases
            <<'\t'<<x.ram.read_bytes<<'\t'<<x.ram.write_bytes<<'\t'<<x.ram.copy_bytes<<'\t'<<x.ram.zero_bytes<<'\t'<<x.captured<<'\t'<<x.results
            <<'\t'<<x.rss<<'\t'<<x.commit<<'\t'<<x.rss_peak<<'\t'<<x.copies.working_page_allocations<<'\n';
    }
    std::size_t scalar_reserved_bytes() const {
        return work.capacity()*sizeof(work[0])+scalars.capacity()*sizeof(scalars[0])+(leased.capacity()+reclaimed.capacity())*sizeof(reclaimed[0])+
               snapshots.capacity()*sizeof(snapshots[0]);
    }
    static void lifetime(const fs::path& dir,const char* phase,data::ByteStore& store) {
        std::ofstream out(dir/"lifetime.tsv",std::ios::app);
        out.exceptions(std::ios::badbit|std::ios::failbit);
        if (!out.tellp())out<<"phase\twall_ns\textents\tjobs\tbuffers\tworking\toutstanding\tworking_requests\tworking_allocations"
            "\tram_registered_bytes\tram_backing_bytes\tram_valid_bytes\tram_staging_bytes\n";
        const auto u=store.usage();const auto copies=store.staging_copies();
        out<<phase<<'\t'<<wall_ns()<<'\t'<<u.extents<<'\t'<<u.jobs<<'\t'<<u.buffers<<'\t'<<u.working_pages<<'\t'
           <<u.outstanding_jobs<<'\t'<<copies.working_page_requests<<'\t'<<copies.working_page_allocations;
        if(auto* ram=dynamic_cast<data::RamStore*>(&store)){
            const auto m=ram->memory();
            out<<'\t'<<m.registered_bytes<<'\t'<<m.backing_bytes<<'\t'<<m.valid_bytes<<'\t'<<m.staging_bytes;
        }else out<<"\t\t\t\t";
        out<<'\n';
    }
};
}
