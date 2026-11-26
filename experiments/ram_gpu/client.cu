#include "hbflab/async_device.cuh"
#include "gpu_byte_store.hpp"
#include "gpu_run_trace.hpp"
#include "hbf_eventlab/data/read_transfer_probe.hpp"

#include <fstream>

namespace {
using namespace gpu_ssd_test;
struct alignas(16) Words { unsigned v[4]; };
struct Observed {
    alignas(64) unsigned offered=0, allow_claim=0, claimed=0, allow_consume=0, allow_second=0;
    alignas(64) unsigned second_started=0, done0=0, done1=0, exit_kernel=0, progress=0;
    std::uint64_t entered=0, last_use[2]{}, left=0;
    AsyncAccessTrace trace[8]{};
    Status status[32]{};
    unsigned consumed=0;
    unsigned char bytes[4096]{};
    Words computed[256]{};
};
__device__ bool wait_until(unsigned& value,std::uint64_t ns) {
    const auto start=gpu_now_ns();
    while(!acquire(value)) {if(gpu_now_ns()-start>=ns)return false;__nanosleep(128);}
    return true;
}
__global__ void content(AsyncDeviceView v,const unsigned char* address,Observed* out) {
    AsyncDeviceClient client(v);
    const unsigned lane=threadIdx.x;
    for(unsigned parent=0;parent<8;++parent) {
        const unsigned index=32*parent+lane;
        Words value{};
        auto st=client.warp_load_contiguous(reinterpret_cast<const Words*>(address)+index,value,
                                             0xffffffffu,&out->trace[parent]);
        out->status[lane]=st;
        if(st!=Status::Ok)return;
        for(unsigned w=0;w<4;++w) {
            reinterpret_cast<unsigned*>(out->bytes)[index*4+w]=value.v[w];
            out->computed[index].v[w]=(value.v[w]^0x9e3779b9u)+lane;
        }
    }
}
__global__ void two_consumers(AsyncDeviceView v,const unsigned char* address,Observed* o) {
    AsyncDeviceClient client(v);
    const auto i=blockIdx.x;
    if(i && !wait_until(o->allow_second,v.timeout_ns)) {o->status[i]=Status::Timeout;return;}
    if(i)release(o->second_started,1u);
    AsyncReadLease lease{};AsyncPayloadKey key{};
    auto st=client.offer_mapped_read(address+i*64,16,key,o->trace[i]);
    if(!i && st==Status::Ok) {
        release(o->offered,1u);
        if(!wait_until(o->allow_claim,v.timeout_ns))st=Status::Timeout;
    }
    if(st==Status::Ok)st=client.claim_mapped_read(key,lease,o->trace[i]);
    if(!i && st==Status::Ok) {
        release(o->claimed,1u);
        if(!wait_until(o->allow_consume,v.timeout_ns))st=Status::Timeout;
    }
    if(st==Status::Ok)st=client.consume_read(lease,o->bytes+16*i);
    o->last_use[i]=gpu_now_ns();o->status[i]=st;
    if(i)release(o->done1,1u);else release(o->done0,1u);
    wait_until(o->exit_kernel,v.timeout_ns);
}
__global__ void first_read(AsyncDeviceView v,const unsigned char* address,Observed* o,bool progress) {
    if(blockIdx.x==1) {
        const auto start=gpu_now_ns();
        for(unsigned seq=1;!acquire(o->done0) && gpu_now_ns()-start<v.timeout_ns;++seq) {
            release(o->progress,seq);__nanosleep(128);
        }
        return;
    }
    AsyncDeviceClient client(v);o->entered=gpu_now_ns();
    o->status[0]=client.read_span(address,o->bytes,16,&o->trace[0]);
    if(o->status[0]==Status::Ok) {
        o->consumed=1;
        // In fault/cancel cases this genuine dependency must never be offered.
        if(!progress)o->status[1]=client.read_span(address+(o->bytes[0]%4)*64,o->bytes+16,16,&o->trace[1]);
    }
    o->left=gpu_now_ns();release(o->done0,1u);
}
std::ofstream output(const fs::path& path) {
    std::ofstream f(path,std::ios::binary);
    f.exceptions(std::ios::failbit|std::ios::badbit);
    return f;
}
struct PartialReadFault final : data::ReadTransferProbe {
    Page at_failure{};
    std::size_t calls=0,copied=0;
    std::uint64_t wall=0,offset=0;
    void observe(data::ReadTransferObservation step) noexcept override {
        ++calls;
        if (step.destination && step.bytes==at_failure.size()) {
            std::copy_n(step.destination,step.bytes,at_failure.data());
            copied=step.copied;offset=step.offset;wall=wall_ns();
        }
    }
    bool fail_partial_ram_read() const noexcept override { return true; }
};
void run(const std::string& mode,const std::string& backend,const fs::path& image_a,
         const fs::path& payload,const fs::path& dir) {
    require(fs::is_directory(dir) && fs::is_empty(dir),"fresh run directory required");
    auto read_page=[](const fs::path& path){return ssd_test::oracle(path.parent_path(),path.filename().string().c_str());};
    auto a=read_page(image_a),input=read_page(payload);
    const auto path=dir/"backing.bin";
    auto cfg=disk_config();cfg.jobs=cfg.buffers=cfg.working_pages=9;
    std::shared_ptr<PartialReadFault> partial;
    if (mode=="partial-error") {
        require(backend=="host-ram","partial RAM read requires Host RAM");
        partial=std::make_shared<PartialReadFault>();cfg.nand_read_probe=partial;
    }
    auto store=gpu_store_test::open(backend,path,cfg);
    data::WriteLifecycle writes(*store);data::ReadLifecycle reads(*store,writes);
    DeviceBytes original(4096);Stream stream;Mapped<Observed> obs;
    std::fill_n(obs.host->bytes,4096,0x6d);
    const bool warp=mode=="content",one=mode=="slot",heartbeat=mode=="progress";
    const bool cancel=mode=="cancel",error=mode=="error" || bool(partial);
    require(warp||one||heartbeat||cancel||error,"unknown case");
    const unsigned producers=warp?32:((one||heartbeat)?2:1);
    auto options=gpu_ssd_test::options(false,one?1:2);
    gpu_store_test::RunTrace trace;trace.attach(options,dir/"model-events.jsonl");
    AsyncRuntime runtime(options,reads);
    cuda_check(cudaMemcpy(original.pointer,a.data(),4096,cudaMemcpyHostToDevice));
    runtime.register_payload(original.pointer,input.data(),4096);
    std::fill(input.begin(),input.end(),0xee);
    runtime.start_live(producers,1);
    auto events=output(dir/"events.tsv");
    events<<"event\twall_ns\tmodel_ps\tcompleted\tacks\tactive\tleases\tgrants\tsubmitted\tcancelled\tcancel_acks\theartbeat\tstream_query\tclaim\tconsumed0\tconsumed1\n";
    auto event=[&](const char* name){
        auto s=runtime.statistics();
        const auto q=cudaStreamQuery(stream.handle);
        require(q==cudaSuccess || q==cudaErrorNotReady,"query stream");
        events<<name<<'\t'<<wall_ns()<<'\t'<<s.model_now_ps<<'\t'<<s.completed<<'\t'<<s.result_acks<<'\t'<<s.active_results
              <<'\t'<<s.result_leases<<'\t'<<s.grants<<'\t'<<s.submitted<<'\t'<<s.cancelled_reads<<'\t'<<s.cancelled_acks
              <<'\t'<<acquire(obs.host->progress)<<'\t'<<static_cast<unsigned>(q)<<'\t'<<acquire(obs.host->claimed)
              <<'\t'<<acquire(obs.host->done0)<<'\t'<<acquire(obs.host->done1)<<'\n';
        events.flush();
    };
    if(heartbeat||cancel||error)store->pause_after_issue(true);
    struct Resume {data::ByteStore& s;~Resume(){s.pause_after_issue(false);}} resume{*store};
    if(error && !partial)reads.inject_next_read(backend=="host-ram"?data::StoreFault::Error:data::StoreFault::ShortRead);
    bool progress=heartbeat;
    auto start=wall_ns();
    const auto launch=warp?runtime.launch_live({1,32},reinterpret_cast<const void*>(content),{&original.pointer,&obs.device},stream.handle)
        :one?runtime.launch_live({2,1},reinterpret_cast<const void*>(two_consumers),{&original.pointer,&obs.device},stream.handle)
        :runtime.launch_live({producers,1},reinterpret_cast<const void*>(first_read),{&original.pointer,&obs.device,&progress},stream.handle);
    require(launch!=0,"GPU launch refused");event("launched");
    auto until=[&](auto pred){
        auto deadline=wall_ns()+options.timeout_ns;
        while(!pred()) {
            require(wall_ns()<deadline,"host observation timeout");
            require(runtime.poll_live()==Status::Ok,"unexpected service error");std::this_thread::yield();
        }
    };
    if(heartbeat||cancel||error) {
        until([&]{return !trace.globals.empty() && reads.stats().nand_reads>0;});
        const auto job=reads.read_io(hbf_eventlab::GlobalRequestId{trace.globals.front().global_id});
        require(job && store->wait_issued(*job),"source job not issued");
        auto gate=output(dir/"held-job.tsv");gate<<"session\tslot\tgeneration\n"<<job->session<<'\t'<<job->slot<<'\t'<<job->generation<<'\n';
        event("held-before-action");
        if(cancel) {
            auto key=runtime.live_read_key(launch,0,1);require(bool(key),"missing cancel key");
            auto bad=*key;++bad.generation;
            require(runtime.cancel_live_read(bad)==AsyncRuntime::CancelRead::Unknown,"foreign cancellation mutated slot");
            require(runtime.cancel_live_read(*key)==AsyncRuntime::CancelRead::Accepted &&
                    runtime.cancel_live_read(*key)==AsyncRuntime::CancelRead::AlreadyCancelled,"cancel before publish");
            event("cancel-accepted");
        } else if(heartbeat) {
            const auto before=acquire(obs.host->progress);const auto at=wall_ns();
            while(wall_ns()-at<20000000)require(runtime.poll_live()==Status::Ok,"held poll failed");
            event("held-progress");
            require(acquire(obs.host->progress)>before && !runtime.statistics().completed &&
                    cudaStreamQuery(stream.handle)==cudaErrorNotReady,"missing independent live GPU progress");
        } else until([&]{return !trace.finished.empty();});
        event("release-action");store->pause_after_issue(false);
    }
    if(one) {
        until([&]{return acquire(obs.host->offered) && runtime.statistics().completed==1;});
        const auto key=runtime.live_read_key(launch,0,1);require(bool(key),"missing published key");
        require(!acquire(obs.host->claimed) && runtime.cancel_live_read(*key)==AsyncRuntime::CancelRead::TooLate,"after publish/before claim");
        event("too-late-before-claim");release(obs.host->allow_claim,1u);
        until([&]{return acquire(obs.host->claimed)!=0;});
        require(runtime.cancel_live_read(*key)==AsyncRuntime::CancelRead::TooLate,"after claim");
        event("too-late-after-claim");release(obs.host->allow_second,1u);
        until([&]{return acquire(obs.host->second_started)!=0;});
        const auto at=wall_ns();
        while(wall_ns()-at<5000000)require(runtime.poll_live()==Status::Ok,"one-slot poll");
        require(runtime.statistics().grants==1 && runtime.statistics().result_acks==0,"slot reused before final use");
        event("second-blocked");release(obs.host->allow_consume,1u);
        until([&]{return acquire(obs.host->done1) && runtime.statistics().result_acks==2;});
        require(!runtime.statistics().active_results && cudaStreamQuery(stream.handle)==cudaErrorNotReady,"late ACK");
        event("final-ack-active");release(obs.host->exit_kernel,1u);
    }
    if(error) {
        Status st=Status::Ok;
        while(st==Status::Ok && wall_ns()-start<options.timeout_ns)st=runtime.poll_live();
        require(st==Status::BackendError && store->stop_reason().has_value(),"terminal backend error missing");
        const auto bad=*store->stop_reason();
        require(bad.status==(backend=="host-ram"?data::StoreStatus::Error:data::StoreStatus::ShortIo),"wrong store failure");
        event("terminal-error-fenced");
        if (partial) {
            require(partial->calls==1 && partial->copied==2048,"missing physical RAM prefix");
            output(dir/"worker-at-failure.bin").write(reinterpret_cast<const char*>(partial->at_failure.data()),partial->at_failure.size());
            output(dir/"partial-read.tsv")<<"wall_ns\toffset\trequested\tcopied\tprobe_calls\n"
                <<partial->wall<<'\t'<<partial->offset<<"\t4096\t"<<partial->copied<<'\t'<<partial->calls<<'\n';
        }
    } else {
        until([&]{return runtime.live_idle();});runtime.finish_live();require(runtime.drained(),"runtime drain");
    }
    cuda_check(cudaStreamSynchronize(stream.handle));event("last-use-fenced");
    const auto stats=runtime.statistics();
    if(partial)output(dir/"device-terminal.tsv")<<"status\tsuccess_consumed\tentered_gpu_ns\texit_gpu_ns\n"
        <<unsigned(obs.host->status[0])<<'\t'<<obs.host->consumed<<'\t'<<obs.host->entered<<'\t'<<obs.host->left<<'\n';
    if(error||cancel)require(stats.submitted==1 && !stats.completed && !stats.result_acks && !stats.active_results &&
        !obs.host->consumed && obs.host->status[0]==(error?Status::BackendError:Status::Cancelled) &&
        std::all_of(obs.host->bytes,obs.host->bytes+4096,[](auto b){return b==0x6d;}),"false delivery after terminal");
    if(cancel)require(stats.cancelled_reads==1 && stats.cancelled_acks==1,"cancel terminal was not observed");
    if(warp)require(stats.completed==8 && stats.result_acks==8 && std::all_of(obs.host->status,obs.host->status+32,
        [](auto s){return s==Status::Ok;}),"warp success missing");
    if(one)require(obs.host->status[0]==Status::Ok && obs.host->status[1]==Status::Ok,"held consumer failed");
    if(heartbeat)require(obs.host->consumed==1 && stats.completed==1 && stats.result_acks==1,"progress result missing");
    Page copy{};cuda_check(cudaMemcpy(copy.data(),original.pointer,4096,cudaMemcpyDeviceToHost));require(copy==a,"device A changed");
    output(dir/"original-gpu.bin").write(reinterpret_cast<const char*>(copy.data()),4096);
    output(dir/"returned.bin").write(reinterpret_cast<const char*>(obs.host->bytes),4096);
    if(warp)output(dir/"computed.bin").write(reinterpret_cast<const char*>(obs.host->computed),4096);
    auto pub=output(dir/"published.tsv");pub<<"producer\tticket\tdispatch\tslot\tgeneration\tbytes\tsectors\tadmitted_ps\tend_ps\tadmitted_wall_ns\tready_wall_ns\tpublished_wall_ns\n";
    for(const auto& r:runtime.audit())pub<<r.producer<<'\t'<<r.ticket<<'\t'<<r.dispatch<<'\t'<<r.result_slot<<'\t'<<r.result_generation
        <<'\t'<<r.first_bytes<<'\t'<<r.sectors<<'\t'<<r.admitted_ps<<'\t'<<r.end_ps<<'\t'<<r.admitted_wall_ns<<'\t'<<r.data_ready_wall_ns<<'\t'<<r.published_wall_ns<<'\n';
    auto use=output(dir/"device.tsv");use<<"parent\tproducer\tticket\tslot\tgeneration\taddress\tbytes\twanted_ns\tarrival_ns\tcompletion_seen_ns\tresumed_ns\n";
    const unsigned seen=warp?8:(one?2:1);
    for(unsigned i=0;i<seen;++i){const auto& t=obs.host->trace[i];use<<i<<'\t'<<t.producer<<'\t'<<t.ticket<<'\t'<<t.result_slot<<'\t'<<t.result_generation
        <<'\t'<<(t.address-reinterpret_cast<std::uintptr_t>(original.pointer))<<'\t'<<t.bytes<<'\t'<<t.wanted_ns<<'\t'<<t.access.arrival_ns<<'\t'<<t.access.completion_seen_ns<<'\t'<<t.access.resumed_ns<<'\n';}
    trace.write(dir);
    auto meta=output(dir/"identity.tsv");meta<<"backend\tuuid\tmodel_epoch_ps\tproducer_slots\tregistration_bytes\tgpu_entered_ns\tgpu_left_ns\tsubmitted\tcompleted\tack\tfence\tcancelled\tcancel_ack\tfinal_active\n"
        <<backend<<'\t'<<gpu_uuid()<<'\t'<<stats.model_epoch_ps<<'\t'<<producers<<'\t'<<4096<<'\t'<<obs.host->entered<<'\t'<<obs.host->left<<'\t'<<stats.submitted<<'\t'<<stats.completed<<'\t'<<stats.result_acks
        <<'\t'<<stats.fence_reclaims<<'\t'<<stats.cancelled_reads<<'\t'<<stats.cancelled_acks<<'\t'<<stats.active_results<<'\n';
}
}
int main(int argc,char** argv) try {
    if(argc!=6)throw std::invalid_argument("gpu_ram_client content|slot|cancel|error|partial-error|progress BACKEND ORIGINAL_A PAYLOAD OUT_DIR");
    run(argv[1],argv[2],argv[3],argv[4],argv[5]);return 0;
} catch(const std::exception& e) {std::cerr<<e.what()<<'\n';return 1;}
