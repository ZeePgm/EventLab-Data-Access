#pragma once
#include "hbflab/async_runtime.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include "ssd_test_support.hpp"
#include <algorithm>
#include <chrono>
#include <iomanip>
#include <map>
#include <new>
#include <set>
#include <sstream>
#include <thread>

namespace gpu_ssd_test {
namespace fs = std::filesystem;
namespace data = hbf_eventlab::data;
using namespace hbflab;
using ssd_test::Page;
using ssd_test::require;

inline void cuda_check(cudaError_t result) {
    if (result != cudaSuccess) throw std::runtime_error(cudaGetErrorString(result));
}

inline std::uint64_t wall_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

inline std::string gpu_uuid() {
    int device = 0;
    cudaDeviceProp info{};
    cuda_check(cudaGetDevice(&device));
    cuda_check(cudaGetDeviceProperties(&info,device));
    std::ostringstream out;
    for (unsigned char byte : info.uuid.bytes)
        out << std::hex << std::setw(2) << std::setfill('0') << unsigned(byte);
    return out.str();
}

struct DeviceBytes {
    unsigned char* pointer{};
    explicit DeviceBytes(std::size_t size) { cuda_check(cudaMalloc(reinterpret_cast<void**>(&pointer),size)); }
    ~DeviceBytes() { cudaFree(pointer); }
    DeviceBytes(const DeviceBytes&) = delete;
};

template<class T> struct Mapped {
    T *host{}, *device{};
    Mapped() {
        cuda_check(cudaHostAlloc(reinterpret_cast<void**>(&host),sizeof(T),cudaHostAllocMapped));
        new(host) T{};
        cuda_check(cudaHostGetDevicePointer(reinterpret_cast<void**>(&device),host,0));
    }
    ~Mapped() { host->~T(); cudaFreeHost(host); }
    Mapped(const Mapped&) = delete;
};

struct Stream {
    cudaStream_t handle{};
    Stream() { cuda_check(cudaStreamCreateWithFlags(&handle,cudaStreamNonBlocking)); }
    ~Stream() { cudaStreamDestroy(handle); }
    Stream(const Stream&) = delete;
};

inline data::SsdConfig disk_config() {
    data::SsdConfig result;
    result.region_pages={8,8,9,4,2};
    result.jobs=result.buffers=8;
    return result;
}

inline AsyncRuntimeOptions options(bool fragment=false,unsigned slots=2) {
    AsyncRuntimeOptions o;
    o.backend.geometry={1,1,2,4,4,1};
    if(fragment) o.backend.write_mode=hbf_eventlab::WriteCommandMode::Fragment64;
    o.result_slots=slots;
    o.time_scale=1;
    o.timeout_ns=1000000000ull;
    return o;
}

struct Audit {
    std::ofstream out;
    const std::string uuid;
    const unsigned scale;
    Audit(const fs::path& file,unsigned factor) :
        out(file.string()+".gpu.tsv"), uuid(gpu_uuid()), scale(factor) {
        out << "event\twall_ns\tgpu_ns\tmodel_tick\tlaunch\tproducer\tticket\tslot\tgeneration\tbytes"
               "\tarrival_ns\tarrival_ps\tend_ps\tadmitted_ps\tready_wall_ns\tpublished_wall_ns\tlateness_ns"
               "\tmodel_duration_ps\ttime_scale\tgpu_uuid\n";
        require(bool(out),"opening GPU audit");
        std::cout << "gpu_uuid=" << uuid << '\n';
        event("gpu-start",0);
    }
    void event(const char* name,std::uint64_t model_tick,std::uint64_t gpu=0,
               const AsyncServiceTrace& r={},std::uint64_t duration=0) {
        out << name << '\t' << wall_ns() << '\t' << gpu << '\t' << model_tick << '\t' << r.launch << '\t'
            << r.producer << '\t' << r.ticket << '\t' << r.result_slot << '\t' << r.result_generation
            << '\t' << r.first_bytes << '\t' << r.arrival_ns << '\t' << r.arrival_ps << '\t' << r.end_ps
            << '\t' << r.admitted_ps << '\t' << r.data_ready_wall_ns << '\t' << r.published_wall_ns << '\t'
            << r.backend_lateness_ns << '\t' << duration << '\t' << scale << '\t' << uuid << '\n';
        out.flush();
        require(bool(out),"writing GPU audit");
    }
};

// The logical address is a real GPU allocation containing the decoy; the
// data port's initialization receives separate oracle bytes.
struct Fixture {
    fs::path file;
    data::SsdStore store;
    data::WriteLifecycle writes;
    data::ReadLifecycle reads;
    Page a,b,c;
    DeviceBytes decoy{8192};
    Stream stream;
    Audit audit;
    AsyncRuntimeOptions config;
    AsyncRuntime runtime;

    Fixture(const fs::path& root,const fs::path& oracle,const std::string& name,
            AsyncRuntimeOptions o=options()) :
        file(ssd_test::fresh_file(root,name)),store(file,disk_config()),writes(store),reads(store,writes),
        a(ssd_test::oracle(oracle,"page-0-v17.bin")),b(ssd_test::oracle(oracle,"page-0-v18.bin")),
        c(ssd_test::oracle(oracle,"page-1-v17.bin")),audit(file,o.time_scale),config(o),runtime(o,reads) {
        ssd_test::record(store.info(),file);
        cuda_check(cudaMemcpy(decoy.pointer,a.data(),a.size(),cudaMemcpyHostToDevice));
        cuda_check(cudaMemcpy(decoy.pointer+4096,a.data(),a.size(),cudaMemcpyHostToDevice));
        std::vector<unsigned char> initialization(b.begin(),b.end());
        initialization.insert(initialization.end(),c.begin(),c.end());
        runtime.register_payload(decoy.pointer,initialization.data(),initialization.size());
    }
    void poll() {
        const auto status=runtime.poll_live();
        if(status!=Status::Ok) throw std::runtime_error("live owner terminal "+std::to_string(unsigned(status)));
    }
    template<class Predicate> void until(Predicate ready,const char* reason) {
        const auto start=wall_ns();
        while(!ready()) {
            poll();
            require(wall_ns()-start<config.timeout_ns,reason);
            std::this_thread::yield();
        }
    }
    void finish() {
        until([&]{return runtime.live_idle();},"did not drain live kernel before timeout");
        runtime.finish_live();
        require(runtime.drained(),"live session did not drain");
        const auto stats=runtime.statistics();
        require(stats.audit_dropped==0 && stats.active_results==0,"audit or result escaped");
        audit.event("drained",stats.model_now_ps);
        std::cout << "requests=" << stats.submitted << " completed=" << stats.completed
                  << " result_leases=" << stats.result_leases << " explicit_acks=" << stats.result_acks
                  << " fence_reclaims=" << stats.fence_reclaims << " peak_results=" << stats.peak_results
                  << " active_results=" << stats.active_results << '\n';
    }
};

using Rows=std::vector<std::map<std::string,std::string>>;
inline Rows read_tsv(const fs::path& file) {
    auto split=[](const std::string& line) {
        std::vector<std::string> fields;
        std::size_t start=0;
        for (;;) {
            const auto i=line.find('\t',start);
            fields.push_back(line.substr(start,i-start));
            if(i==std::string::npos) return fields;
            start=i+1;
        }
    };
    std::ifstream input(file);
    std::string line;
    require(bool(std::getline(input,line)),"missing TSV header");
    const auto columns=split(line);
    Rows out;
    while(std::getline(input,line)) {
        const auto fields=split(line);
        require(fields.size()==columns.size(),"incomplete TSV row");
        std::map<std::string,std::string> row;
        for(std::size_t i=0;i<fields.size();++i) row.emplace(columns[i],fields[i]);
        out.push_back(std::move(row));
    }
    return out;
}
} // namespace gpu_ssd_test
