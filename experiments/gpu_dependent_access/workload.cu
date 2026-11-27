#include "hbflab/async_device.cuh"
#include "gpu_ssd_live_fixture.hpp"
#include "gpu_byte_store.hpp"
#include "gpu_run_trace.hpp"
#include "../ram_gpu/chain_profile.hpp"

#include <cstdint>
#include <fstream>
#include <string_view>
#include <vector>

namespace {
using namespace gpu_ssd_test;

constexpr unsigned page_bytes = 4096;
constexpr unsigned page_count = 8;
constexpr unsigned record_stride = 64;
constexpr unsigned record_count = page_count * page_bytes / record_stride;
constexpr unsigned max_chains = 16;

struct Record {
    std::uint32_t next, value;
};
static_assert(sizeof(Record) == 8);

struct Step {
    std::uint32_t index, next, value, acc;
    AsyncAccessTrace trace;
    std::uint64_t consumed_ns;
};

struct ChainResult {
    Status status;
    std::uint32_t completed, index, acc;
    std::uint64_t started_ns, finished_ns;
};
// Profile samples retain scalar timing only. Address/field validation uses
// online host requests and final device accumulators outside the interval.
struct ProfileStep {std::uint64_t wanted,arrival,seen,consumed;};
struct WaitStep {
    ProfileStep time;
    std::uint64_t granted,resumed;
    std::uint32_t index,next,value,acc;
};
static_assert(sizeof(WaitStep)==64);

// Each CTA contains a single producer. Its next address can be formed only
// after consume_read copies the previous SSD result into the local record.
template<bool profile,bool waits=false>
__global__ void walk(AsyncDeviceView view, const unsigned char* addresses, unsigned steps,
                     void* output, ChainResult* results) {
    const unsigned chain = blockIdx.x;
    auto& result = results[chain];
    result.started_ns = gpu_now_ns();
    result.completed = 0;
    result.status = Status::Ok;
    unsigned index = chain;
    std::uint32_t acc = 2166136261u ^ chain;
    AsyncDeviceClient client(view);
    for (unsigned i = 0; i < steps; ++i) {
        AsyncReadLease lease{};
        AsyncAccessTrace trace{};
        Record record{};
        auto status = client.begin_read(addresses + index * record_stride, sizeof(Record), lease, &trace);
        if (status == Status::Ok) status = client.consume_read(lease, &record);
        const auto consumed = gpu_now_ns();
        if (status != Status::Ok || record.next >= record_count) {
            result.status = status == Status::Ok ? Status::InvalidRange : status;
            break;
        }
        acc = (acc ^ record.value) * 16777619u + record.next;
        const auto position=chain*steps+i;
        if constexpr(waits)
            static_cast<WaitStep*>(output)[position]={{trace.wanted_ns,trace.access.arrival_ns,trace.access.completion_seen_ns,consumed},
                trace.granted_ns,trace.access.resumed_ns,index,record.next,record.value,acc};
        else if constexpr(profile)
            static_cast<ProfileStep*>(output)[position]={trace.wanted_ns,trace.access.arrival_ns,trace.access.completion_seen_ns,consumed};
        else
            static_cast<Step*>(output)[position]={index, record.next, record.value, acc, trace, consumed};
        index = record.next;
        ++result.completed;
    }
    result.index = index;
    result.acc = acc;
    result.finished_ns = gpu_now_ns();
}

std::ofstream table(const fs::path& path) {
    std::ofstream file(path);
    file.exceptions(std::ios::failbit | std::ios::badbit);
    return file;
}

std::vector<unsigned char> input_bytes(const fs::path& path) {
    std::ifstream input(path, std::ios::binary);
    std::vector<unsigned char> bytes(page_count * page_bytes);
    require(bool(input.read(reinterpret_cast<char*>(bytes.data()), bytes.size())), "short record fixture");
    require(input.peek() == std::ifstream::traits_type::eof(), "record fixture size mismatch");
    return bytes;
}

unsigned argument(const char* text, unsigned maximum) {
    const std::string s(text);
    require(!s.empty() && s.find_first_not_of("0123456789") == std::string::npos, "expected integer argument");
    const auto value = std::stoul(s);
    require(value <= maximum, "integer argument out of range");
    return static_cast<unsigned>(value);
}

void write_accesses(const fs::path& path, unsigned chains, unsigned steps, std::uint64_t gpu_base,
                    const std::vector<Step>& gpu_steps, const std::vector<AsyncServiceTrace>& host_trace) {
    std::map<std::pair<unsigned,std::uint64_t>, const AsyncServiceTrace*> audit;
    for (const auto& host : host_trace) {
        require(audit.emplace(std::make_pair(host.producer,host.ticket), &host).second, "duplicate host ticket");
    }
    require(audit.size() == gpu_steps.size(), "incomplete host trace");
    auto out = table(path);
    out << "chain\tstep\trecord\thost_record\tnext\tvalue\tacc\tlaunch\tproducer\tticket\tdispatch\tslot\tgeneration"
           "\trecord_bytes\twanted_ns\tgranted_ns\tarrival_ns\tcompletion_seen_ns\tresumed_ns\tconsumed_ns"
           "\tarrival_ps\tadmitted_ps\tend_ps\tmodeled_ps\tdelay_ns\tadmitted_wall_ns\tready_wall_ns\tpublished_wall_ns\n";
    for (unsigned chain = 0; chain < chains; ++chain) {
        for (unsigned i = 0; i < steps; ++i) {
            const auto& s = gpu_steps[chain * steps + i];
            const auto& t = s.trace;
            const auto& h = *audit.at({chain,i+1});
            const auto& a = t.access;
            require(h.first_address >= gpu_base && h.first_address - gpu_base < record_count * record_stride &&
                    (h.first_address - gpu_base) % record_stride == 0, "owner address outside fixture");
            const auto host_index = (h.first_address - gpu_base) / record_stride;
            require(t.launch == h.launch && t.producer == h.producer && t.ticket == h.ticket &&
                    t.address == h.first_address && t.bytes == sizeof(Record) && h.first_bytes == sizeof(Record) &&
                    h.span_count == 1 && h.sectors == 1 && a.arrival_ns == h.arrival_ns && !h.write &&
                    t.result_slot == h.result_slot && t.result_generation == h.result_generation,
                    "host/device correlation mismatch");
            require(h.admitted_ps <= h.end_ps && h.end_ps - h.admitted_ps == a.modeled_ps &&
                    t.wanted_ns <= t.granted_ns && t.granted_ns <= a.arrival_ns &&
                    a.arrival_ns <= a.completion_seen_ns && a.completion_seen_ns <= a.resumed_ns &&
                    a.resumed_ns <= s.consumed_ns && a.resumed_ns - a.arrival_ns >= a.delay_ns &&
                    h.admitted_wall_ns <= h.data_ready_wall_ns && h.data_ready_wall_ns <= h.published_wall_ns,
                    "invalid model or wall-clock ordering");
            out << chain << '\t' << i << '\t' << s.index << '\t' << host_index << '\t' << s.next << '\t'
                << s.value << '\t' << s.acc << '\t' << h.launch << '\t' << h.producer << '\t' << h.ticket
                << '\t' << h.dispatch << '\t' << h.result_slot << '\t' << h.result_generation << '\t'
                << h.first_bytes << '\t' << t.wanted_ns << '\t' << t.granted_ns << '\t' << a.arrival_ns
                << '\t' << a.completion_seen_ns << '\t' << a.resumed_ns << '\t' << s.consumed_ns
                << '\t' << h.arrival_ps << '\t' << h.admitted_ps << '\t' << h.end_ps << '\t' << a.modeled_ps
                << '\t' << a.delay_ns << '\t' << h.admitted_wall_ns << '\t' << h.data_ready_wall_ns
                << '\t' << h.published_wall_ns << '\n';
        }
    }
    out.close();
}

void run_session(const fs::path& directory,const std::vector<unsigned char>& bytes,unsigned chains,unsigned steps,
                 unsigned delay_us,bool observe,bool waits,data::ByteStore& store,const data::StoreConfig& disk,
                 gpu_store_test::ChainProfile* profile) {
    const bool profiling=profile!=nullptr;
    data::WriteLifecycle writes(store);
    data::ReadLifecycle reads(store,writes);
    DeviceBytes decoy(bytes.size());
    const auto total = static_cast<std::size_t>(chains) * steps;
    const auto scalar_bytes=total*(waits?sizeof(WaitStep):profiling?sizeof(ProfileStep):sizeof(Step));
    DeviceBytes step_storage(scalar_bytes), result_storage(chains * sizeof(ChainResult));
    void* gpu_steps = step_storage.pointer;
    auto gpu_results = reinterpret_cast<ChainResult*>(result_storage.pointer);
    Stream stream;
    auto config = options(false,max_chains);
    config.audit_limit = max_chains * record_count;
    if(profiling)config.audit_limit=total;
    config.read_delivery_delay_ns = std::uint64_t(delay_us) * 1000;
    gpu_store_test::RunTrace correlations;
    if (observe) correlations.attach(config,profiling?fs::path{}:directory/"model-events.jsonl");
    if(profile){profile->attach(config,reads);profile->snap("before-init",store,writes,reads);}
    AsyncRuntime runtime(config,reads);
    cuda_check(cudaMemset(decoy.pointer,0xff,bytes.size()));
    cuda_check(cudaDeviceSynchronize());
    runtime.register_payload(decoy.pointer,bytes.data(),bytes.size());
    runtime.start_live(max_chains,1);
    const auto before = runtime.statistics();
    require(before.backend.device.programs == page_count, "initialization did not program all fixture pages");
    if(profile)profile->snap("before-kernel",store,writes,reads);
    if(waits)profile->lifetime(directory,"before-kernel",store);
    const auto start_ns = wall_ns();
    const auto kernel=waits?reinterpret_cast<const void*>(walk<true,true>):
        profiling?reinterpret_cast<const void*>(walk<true>):reinterpret_cast<const void*>(walk<false>);
    require(runtime.launch_live({chains,1},kernel,
                                {&decoy.pointer,&steps,&gpu_steps,&gpu_results},stream.handle) != 0,
            "unexpected launch pressure");
    std::uint64_t polls = 0;
    std::size_t peak_jobs = 0;
    while (!runtime.live_idle()) {
        const auto status = runtime.poll_live();
        if (status != Status::Ok) throw std::runtime_error("live runtime failed, status=" + std::to_string(unsigned(status)));
        ++polls;
        peak_jobs = std::max(peak_jobs,store.usage().outstanding_jobs);
        std::this_thread::yield();
    }
    const auto end_ns = wall_ns();
    runtime.finish_live();
    require(runtime.drained(), "runtime did not drain");
    if(profile)profile->snap("after-drain",store,writes,reads);
    if(waits)profile->lifetime(directory,"after-drain",store);
    const auto stats = runtime.statistics();
    require(!stats.audit_dropped && stats.submitted == total && stats.completed == total &&
            stats.result_acks == total && !stats.fence_reclaims && !stats.active_results, "request or lease accounting mismatch");
    std::vector<ChainResult> results(chains);
    cuda_check(cudaMemcpy(results.data(),gpu_results,chains * sizeof(ChainResult),cudaMemcpyDeviceToHost));
    auto final = table(directory / "results.tsv");
    final << "chain\trecord\tacc\tstarted_ns\tfinished_ns\n";
    for (unsigned i = 0; i < chains; ++i) {
        const auto& result = results[i];
        require(result.completed == steps && result.status == Status::Ok, "GPU walk failed");
        final << i << '\t' << result.index << '\t' << result.acc << '\t' << result.started_ns << '\t' << result.finished_ns << '\n';
    }
    final.close();
    if(profile) {
        std::vector<ProfileStep> samples(waits?0:total);
        std::vector<WaitStep> details(waits?total:0);
        void* download=waits?static_cast<void*>(details.data()):static_cast<void*>(samples.data());
        cuda_check(cudaMemcpy(download,gpu_steps,scalar_bytes,cudaMemcpyDeviceToHost));
        auto device=table(directory/"gpu-consume.tsv");
        device<<"clock_domain\tchain\tstep\twanted_ns\tarrival_ns\tseen_ns\tconsumed_ns\tbytes";
        if(waits)device<<"\tgranted_ns\tresumed_ns";
        device<<'\n';
        std::ofstream gpu_values;
        if(waits){gpu_values=table(directory/"gpu-steps.tsv");gpu_values<<"chain\tstep\tindex\tnext\tvalue\tacc\n";}
        for(unsigned i=0;i<total;++i) {
            const auto& t=waits?details[i].time:samples[i];
            device<<"gpu_ns\t"<<i/steps<<'\t'<<i%steps<<'\t'<<t.wanted<<'\t'<<t.arrival<<'\t'<<t.seen<<'\t'<<t.consumed<<'\t'<<sizeof(Record);
            if(waits){
                const auto& step=details[i];device<<'\t'<<step.granted<<'\t'<<step.resumed;
                gpu_values<<i/steps<<'\t'<<i%steps<<'\t'<<step.index<<'\t'<<step.next<<'\t'<<step.value<<'\t'<<step.acc<<'\n';
            }
            device<<'\n';
        }
        auto host=table(directory/"publication.tsv");
        host<<"clock_domain\tproducer\tticket\tdispatch\tslot\tgeneration\tadmitted_wall_ns\tready_wall_ns\tpublished_wall_ns\tbytes";
        if(waits)host<<"\trelease_upper_ns";
        host<<'\n';
        auto mark=profile->scalars.begin();
        for(const auto& h:runtime.audit()) {
            host<<"steady_ns\t"<<h.producer<<'\t'<<h.ticket<<'\t'<<h.dispatch<<'\t'<<h.result_slot<<'\t'
                <<h.result_generation<<'\t'<<h.admitted_wall_ns<<'\t'<<h.data_ready_wall_ns<<'\t'<<h.published_wall_ns<<'\t'<<h.first_bytes;
            if(waits){
                mark=std::find_if(mark,profile->scalars.end(),[](const auto& x){return std::string_view(x.event)=="release-parent";});
                require(mark!=profile->scalars.end() && mark->wall>=h.published_wall_ns,"missing post-release host observation");
                host<<'\t'<<mark->wall;++mark;
            }
            host<<'\n';
        }
        auto buffers=table(directory/"buffer-classes.tsv");
        buffers<<"class\tbytes\tallocations\tresidence\n";
        buffers<<"fixture\t"<<bytes.capacity()<<"\t1\thost\n";
        buffers<<"gpu-decoy\t"<<bytes.size()<<"\t1\tdevice\n";
        buffers<<"gpu-scalar-samples\t"<<scalar_bytes<<"\t1\tdevice\n";
        buffers<<"gpu-final-results\t"<<chains*sizeof(ChainResult)<<"\t1\tdevice\n";
        buffers<<"mapped-return-slots\t"<<config.result_slots*max_read_bytes<<"\t1\tpinned-mapped-host\n";
        buffers<<"mapped-mailboxes\t"<<max_chains*sizeof(AsyncMailbox)<<"\t1\tpinned-mapped-host\n";
        buffers<<"device-range-descriptor\t"<<sizeof(Range)<<"\t1\tdevice\n";
        buffers<<"synchronization-epoch\t"<<sizeof(std::uint64_t)<<"\t1\tdevice-init-only\n";
        buffers<<"host-scalar-observer\t"<<profile->scalar_reserved_bytes()<<"\t5\thost\n";
        buffers<<"store-transfer-buffers\t"<<disk.buffers*page_bytes<<'\t'<<disk.buffers<<"\thost-resident-staging\n";
        buffers<<"store-working-pages-peak\t"<<store.peak().working_pages*page_bytes<<'\t'
            <<store.staging_copies().working_page_allocations<<"\thost-worker-live-peak\n";
        buffers<<"registered-model-range\t"<<bytes.size()<<"\t0\tlogical-only\n";
        if(auto* physical=dynamic_cast<data::SsdStore*>(&store))
            buffers<<"ssd-exclusive-backing\t"<<physical->info().file_bytes<<"\t1\tphysical-ssd-file\n";
        buffers<<"host-model-joins\t"<<correlations.admissions.capacity()*sizeof(gpu_store_test::Admission)+
            correlations.globals.capacity()*sizeof(ModelReadBinding)+correlations.finished.capacity()*sizeof(gpu_store_test::RunTrace::Finished)<<"\t3\thost\n";
        buffers<<"runtime-service-trace-values\t"<<stats.completed*sizeof(AsyncServiceTrace)<<"\tunobserved\thost-deque-elements-only\n";
        buffers<<"host-gpu-scalar-download\t"<<samples.capacity()*sizeof(ProfileStep)+details.capacity()*sizeof(WaitStep)<<"\t1\thost-after-end\n";
        buffers<<"host-final-download\t"<<results.capacity()*sizeof(ChainResult)<<"\t1\thost-after-end\n";
        profile->save(directory);
    } else {
        std::vector<Step> host_steps(total);
        cuda_check(cudaMemcpy(host_steps.data(),gpu_steps,total*sizeof(Step),cudaMemcpyDeviceToHost));
        write_accesses(directory/"accesses.tsv",chains,steps,reinterpret_cast<std::uint64_t>(decoy.pointer),host_steps,runtime.audit());
    }
    const auto peak = store.peak();
    const auto consumed = reads.stats();
    const auto& timing = config.backend.timing;
    const std::vector<std::pair<std::string,std::uint64_t>> fields = {
        {"chains",chains},{"steps",steps},{"delay_us",delay_us},{"kernel_wall_start_ns",start_ns},
        {"kernel_wall_end_ns",end_ns},{"kernel_wall_ns",end_ns-start_ns},{"owner_polls",polls},
        {"gpu_epoch_ns",stats.gpu_epoch_ns},{"model_epoch_ps",stats.model_epoch_ps},
        {"model_final_ps",stats.model_now_ps},{"init_programs",before.backend.device.programs},
        {"model_senses",stats.backend.device.senses-before.backend.device.senses},
        {"model_cache_hits",stats.backend.device.cache_hits-before.backend.device.cache_hits},
        {"physical_nand_reads",consumed.nand_reads},{"physical_cache_reads",consumed.cache_reads},
        {"peak_inflight",stats.peak_inflight},{"peak_results",stats.peak_results},
        {"peak_outstanding_jobs_sampled",peak_jobs},{"store_lifetime_peak_extents",peak.extents},
        {"store_lifetime_peak_jobs",peak.jobs},{"store_lifetime_peak_buffers",peak.buffers},
        {"store_lifetime_peak_working_pages",peak.working_pages},{"submitted",stats.submitted},
        {"completed",stats.completed},{"result_acks",stats.result_acks},{"fence_reclaims",stats.fence_reclaims},
        {"active_results",stats.active_results},{"time_scale",config.time_scale},{"producer_slots",max_chains},
        {"result_slots",config.result_slots},{"native_lanes",disk.jobs},{"sense_ps",timing.media_timing.sense.value},
        {"program_ps",timing.media_timing.program.value},{"erase_ps",timing.media_timing.erase.value},
        {"cache_access_ps",timing.media_timing.cache_access.value},{"read_window_ps",timing.read_dispatch.wait.value}
    };
    auto metrics = table(directory / "metrics.tsv");
    metrics << "gpu_uuid";
    for (const auto& field : fields) metrics << '\t' << field.first;
    metrics << '\n' << gpu_uuid();
    for (const auto& field : fields) metrics << '\t' << field.second;
    metrics << '\n';
    metrics.close();
    if (config.on_read_admitted) correlations.write(directory);
    std::cout << "chains=" << chains << " steps=" << steps << " delay_us=" << delay_us
              << " delivered=" << stats.completed << " explicit_acks=" << stats.result_acks
              << " kernel_wall_ns=" << end_ns-start_ns << '\n';
}

void run(const fs::path& input,const fs::path& directory,unsigned chains,unsigned steps,unsigned delay_us,
         const std::string& backend,bool observe,bool profiling,bool waits) {
    require((chains==1 || chains==4 || chains==max_chains) && steps,"expected 1, 4 or 16 chains and positive steps");
    const auto bytes=input_bytes(input);
    fs::create_directories(directory);
    require(fs::is_empty(directory),"run directory must be empty");
    auto disk=disk_config();
    // Eight concurrent initialization pages plus one read service lane.
    disk.jobs=disk.buffers=disk.working_pages=page_count+1;
    std::unique_ptr<gpu_store_test::ChainProfile> profile;
    if(profiling){
        require((chains==16 || (waits && chains==1)) && steps==8 && delay_us==0,"invalid W-CHAIN profile geometry");
        profile=std::make_unique<gpu_store_test::ChainProfile>();disk.profile_sink=profile.get();
    }
    auto store=gpu_store_test::open(backend,directory/"backing.bin",disk);
    run_session(directory,bytes,chains,steps,delay_us,observe,waits,*store,disk,profile.get());
    if(waits){
        profile->lifetime(directory,"after-unregister",*store);
        store->close();
        profile->lifetime(directory,"after-close",*store);
    }
}
}

int main(int argc,char** argv) try {
    const bool waits=argc==8 && std::string(argv[7])=="--wait-profile";
    if (argc<6 || argc>8 || (argc==8 && !waits && std::string(argv[7])!="--profile"))
        throw std::invalid_argument("usage: gpu_dependent_access RECORDS.bin OUT_DIR CHAINS STEPS DELAY_US [host-ram|physical-ssd [--profile|--wait-profile]]");
    run(argv[1],argv[2],argument(argv[3],max_chains),argument(argv[4],record_count),argument(argv[5],100000),
        argc>=7?argv[6]:"physical-ssd", argc>=7, argc==8,waits);
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
