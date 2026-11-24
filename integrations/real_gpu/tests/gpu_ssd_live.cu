#include "hbflab/async_device.cuh"
#include "hbflab/live_runtime.hpp"
#include "gpu_ssd_live_fixture.hpp"
#include <cstring>

namespace {
using namespace gpu_ssd_test;
struct Observations {
    alignas(64) unsigned first_held=0, second_started=0, allow_second=0, consume=0;
    alignas(64) unsigned first_consumed=0, second_consumed=0, exit_kernel=0, ack_again=0;
    Status status[32]{};
    AsyncAccessTrace trace[3]{};
    unsigned char output[4096]{}, second[32]{};
    unsigned warp[32]{};
    AsyncPayloadKey key[2]{};
};

__device__ bool wait_flag(unsigned& flag,std::uint64_t timeout) {
    const auto start=gpu_now_ns();
    while(!acquire(flag)) {
        if(gpu_now_ns()-start>=timeout) return false;
        __nanosleep(128);
    }
    return true;
}

// Two ordinary accesses on the same logical data. Followers of the second
// access compute from their own lane's portion of the returned warp span.
__global__ void warp_reader(AsyncDeviceView v,const unsigned char* src,Observations* o) {
    AsyncDeviceClient client(v);
    const auto lane=threadIdx.x;
    if(lane==0) {
        o->status[0]=client.read_span(src,o->output,128,&o->trace[0]);
        if(o->status[0]!=Status::Ok) return;
    }
    __syncwarp();
    unsigned value=0;
    const auto status=client.warp_load_contiguous(reinterpret_cast<const unsigned*>(src)+lane,
                                                  value,0xffffffff,&o->trace[1]);
    o->status[lane]=status;
    o->warp[lane]=(value^0x9e3779b9u)+lane;
}

__global__ void two_reads(AsyncDeviceView v,const unsigned char* src,Observations* o) {
    AsyncDeviceClient client(v);
    o->status[0]=client.read_span(src+24,o->output,16,&o->trace[0]);
    if(o->status[0]==Status::Ok) o->status[1]=client.read_span(src+4096+41,o->second,16,&o->trace[1]);
}

__global__ void read_registered_page(AsyncDeviceView v,const unsigned char* src,Observations* o) {
    AsyncDeviceClient client(v);
    o->status[0]=client.read_span(src,o->output,4096,&o->trace[0]);
}

__global__ void finish_at_fence(AsyncDeviceView v,const unsigned char* src,Observations* o) {
    AsyncDeviceClient client(v);
    AsyncReadLease lease{};
    o->status[0]=client.begin_read(src,16,lease,&o->trace[0]);
    if(o->status[0]==Status::Ok) {
        o->key[0]=lease.key;
        for(unsigned i=0;i<16;++i) o->output[i]=lease.data[i];
    }
    // No explicit ack. The runtime must prove this kernel has exited.
}

__global__ void ordered_readers(AsyncDeviceView v,const unsigned char* src,Observations* o) {
    const auto producer=blockIdx.x;
    AsyncDeviceClient client(v);
    if(producer==1) {
        if(!wait_flag(o->allow_second,v.timeout_ns)) { o->status[1]=Status::Timeout; return; }
        release(o->second_started,1u);
    }
    AsyncReadLease lease{};
    auto status=client.begin_read(src+(producer?4096:0),16,lease,&o->trace[producer]);
    if(status==Status::Ok) {
        o->key[producer]=lease.key;
        if(!producer) {
            release(o->first_held,1u);
            if(!wait_flag(o->consume,v.timeout_ns)) { o->status[0]=Status::Timeout; return; }
        }
        status=client.consume_read(lease,producer?o->second:o->output);
    }
    o->status[producer]=status;
    if(producer) release(o->second_consumed,1u); else release(o->first_consumed,1u);
    if(!wait_flag(o->exit_kernel,v.timeout_ns)) o->status[producer]=Status::Timeout;
}

__global__ void mutate_after_capture(AsyncDeviceView v,unsigned char* src,Observations* o) {
    AsyncDeviceClient client(v);
    AsyncWriteTicket ticket{};
    auto status=client.begin_write_page(src,src,ticket,&o->trace[0]);
    if(status==Status::Ok) {
        for(unsigned i=0;i<4096;++i) src[i]=0xc3;
        status=client.finish_write(ticket);
    }
    o->status[0]=status;
    if(status==Status::Ok) o->status[1]=client.read_span(src,o->output,4096,&o->trace[1]);
}

enum class Corrupt { Session, Launch, Producer, Ticket, Generation, Slot, Offset, CommonAbi, AsyncAbi, Duplicate };
__global__ void invalid_ack(AsyncDeviceView v,const unsigned char* src,Observations* o,Corrupt fault) {
    AsyncDeviceClient client(v);
    AsyncReadLease lease{};
    auto status=client.begin_read(src,16,lease,&o->trace[0]);
    if(status!=Status::Ok) { o->status[0]=status; return; }
    auto key=lease.key;
    auto& m=v.mailboxes[0];
    AsyncReadLease next{};
    if(fault==Corrupt::Duplicate) {
        o->status[0]=client.consume_read(lease,o->output);
        release(o->first_consumed,1u);
        if(!wait_flag(o->ack_again,v.timeout_ns)) { o->status[0]=Status::Timeout; return; }
        o->status[1]=client.begin_read(src+4096,16,next,&o->trace[1]);
        if(o->status[1]!=Status::Ok) return;
        o->key[0]=key; o->key[1]=next.key;
    } else switch(fault) {
        case Corrupt::Session: ++key.session; break;
        case Corrupt::Launch: ++key.launch; break;
        case Corrupt::Producer: ++key.producer; break;
        case Corrupt::Ticket: ++key.ticket; break;
        case Corrupt::Generation: ++key.generation; break;
        case Corrupt::Slot: ++key.slot; break;
        case Corrupt::Offset: ++key.offset; break;
        default: return;
    }
    m.consumed=key;
    release(m.consumed_sequence,acquire(m.consumed_sequence)+1);
    release(o->first_held,1u);
    if(fault==Corrupt::Duplicate) {
        if(!wait_flag(o->consume,v.timeout_ns)) { o->status[1]=Status::Timeout; return; }
        o->status[1]=client.consume_read(next,o->second);
        return;
    }
    while(!acquire(m.terminal) && !acquire(o->exit_kernel) &&
          gpu_now_ns()-o->trace[0].wanted_ns<v.timeout_ns) __nanosleep(128);
}

template<class Kernel,class... Args>
void launch(Fixture& f,AsyncLaunchShape shape,Kernel kernel,Args&... args) {
    require(f.runtime.launch_live(shape,reinterpret_cast<const void*>(kernel),{static_cast<void*>(&args)...},
                                  f.stream.handle)!=0,"unexpected live launch backpressure");
}

void delivery(Fixture& f,const AsyncAccessTrace& device,const AsyncServiceTrace& host) {
    require(device.session && device.launch==host.launch && device.producer==host.producer &&
            device.ticket==host.ticket && device.result_slot==host.result_slot &&
            device.result_generation==host.result_generation && host.result_generation &&
            device.access.arrival_ns==host.arrival_ns && host.arrival_ns>=host.grant_floor_ns &&
            device.access.resumed_ns>=device.access.completion_seen_ns &&
            device.access.resumed_ns-device.access.arrival_ns>=device.access.delay_ns &&
            host.data_ready_wall_ns && host.published_wall_ns>=host.data_ready_wall_ns,
            "device and owner disagree about lease or timing");
    require(host.end_ps>=host.arrival_ps && host.end_ps-host.arrival_ps==device.access.modeled_ps,
            "modeled read duration differs from recorded arrival and end");
    f.audit.event("delivery",host.end_ps,device.access.resumed_ns,host,device.access.modeled_ps);
}

void returned_payload(const fs::path& root,const fs::path& oracle) {
    Mapped<Observations> obs;
    Fixture f(root,oracle,"p6_live_return");
    f.runtime.start_live(32,1);
    launch(f,{1,32},warp_reader,f.decoy.pointer,obs.device);
    f.finish();
    require(std::equal(obs.host->output,obs.host->output+128,f.b.begin()),"scalar returned decoy");
    for(unsigned lane=0;lane<32;++lane) {
        unsigned value;
        std::memcpy(&value,f.b.data()+4*lane,sizeof(value));
        require(obs.host->status[lane]==Status::Ok && obs.host->warp[lane]==((value^0x9e3779b9u)+lane),
                "warp follower computed from a decoy or a wrong slot");
    }
    const auto trace=f.runtime.audit();
    require(trace.size()==2 && f.reads.stats().nand_reads>0 && f.reads.stats().cache_reads>0,
            "missing real NAND and Cache source");
    delivery(f,obs.host->trace[0],trace[0]); delivery(f,obs.host->trace[1],trace[1]);
}

std::uint64_t fixed_parent(const Fixture& f) {
    for(const auto& row:read_tsv(f.reads.trace_path()))
        if(row.at("event")=="fixed") return std::stoull(row.at("parent"));
    return 0;
}

void slow_io(const fs::path& root,const fs::path& oracle,bool replay) {
    Mapped<Observations> obs;
    Fixture f(root,oracle,replay?"p6_recorded":"p6_live_progress");
    f.runtime.start_live(1,1);
    f.store.pause_after_issue(true);
    struct ReleaseOnExit {
        data::SsdStore& store;
        ~ReleaseOnExit() { store.pause_after_issue(false); }
    } release_on_exit{f.store};
    launch(f,{1,1},two_reads,f.decoy.pointer,obs.device);
    f.until([&]{return f.reads.stats().nand_reads!=0;},"first native read never enqueued");
    const auto id=fixed_parent(f);
    const auto native=f.reads.read_io(hbf_eventlab::GlobalRequestId{id});
    require(native && f.store.wait_issued(*native),"did not hold issued native source action");
    const auto start=wall_ns();
    f.audit.event("held-before-native-read",f.runtime.statistics().model_now_ps);
    unsigned polls=0;
    while(wall_ns()-start<20000000) {
        f.poll(); ++polls;
        require(f.runtime.statistics().completed==0 && cudaStreamQuery(f.stream.handle)==cudaErrorNotReady,
                "live kernel or result completed during actual SSD hold");
    }
    const auto during=read_tsv(f.store.audit_path());
    for(const auto& row:during) require(row.at("job")!=std::to_string(native->generation) ||
            row.at("job_slot")!=std::to_string(native->slot) || row.at("event")!="submit",
            "native source read already acted during hold");
    f.audit.event("released-native-read",f.runtime.statistics().model_now_ps);
    f.store.pause_after_issue(false);
    f.finish();
    require(obs.host->status[0]==Status::Ok && obs.host->status[1]==Status::Ok &&
            std::equal(obs.host->output,obs.host->output+16,f.b.begin()+24) &&
            std::equal(obs.host->second,obs.host->second+16,f.c.begin()+41),"active helper byte mismatch");
    const auto trace=f.runtime.audit();
    require(trace.size()==2 && trace[0].backend_lateness_ns>=10000000 &&
            trace[1].arrival_ns>=obs.host->trace[0].access.resumed_ns &&
            trace[1].arrival_ps>trace[0].end_ps,"second arrival backdated or lateness missing");
    delivery(f,obs.host->trace[0],trace[0]); delivery(f,obs.host->trace[1],trace[1]);
    std::cout << "owner_polls_during_actual_hold=" << polls << " hold_ns=20000000" << '\n';
    if(replay) {
        hbflab::TimingBackend model(f.config.backend);
        const auto base=model.reserve(8192);
        require(model.now_ps()==f.runtime.statistics().model_epoch_ps,"replay initialization clock mismatch");
        std::vector<hbflab::TimedRead> inputs;
        for(const auto& item:trace) {
            const auto address=base+(item.first_address-reinterpret_cast<std::uint64_t>(f.decoy.pointer));
            inputs.push_back({item.arrival_ps,{{address,item.first_bytes}}});
        }
        const auto expected=model.read_batch(inputs);
        for(std::size_t i=0;i<trace.size();++i) {
            require(expected[i].status==Status::Ok && expected[i].begin_ps==trace[i].arrival_ps &&
                    expected[i].end_ps==trace[i].end_ps && expected[i].sectors==trace[i].sectors,
                    "recorded arrivals did not reproduce model target ticks or sectors");
            f.audit.event("replayed-model",expected[i].end_ps,0,trace[i],expected[i].end_ps-expected[i].begin_ps);
        }
        model.finish();
    }
}

void final_ack(const fs::path& root,const fs::path& oracle) {
    Mapped<Observations> obs;
    Fixture f(root,oracle,"p6_final_ack",options(false,1));
    f.runtime.start_live(2,1);
    launch(f,{2,1},ordered_readers,f.decoy.pointer,obs.device);
    f.until([&]{return acquire(obs.host->first_held)!=0;},"first producer never held its result");
    release(obs.host->allow_second,1u);
    f.until([&]{return acquire(obs.host->second_started)!=0;},"second producer never requested");
    const auto started=wall_ns();
    while(wall_ns()-started<5000000) {
        f.poll();
        const auto stats=f.runtime.statistics();
        require(stats.active_results==1 && stats.result_acks==0 && stats.grants==1 && stats.submitted==1,
                "one-slot receipt was reused before consume");
    }
    f.audit.event("held-one-slot",f.runtime.statistics().model_now_ps);
    release(obs.host->consume,1u);
    f.until([&]{return acquire(obs.host->second_consumed) && f.runtime.statistics().result_acks==2;},
            "last explicit ack required another request or completed kernel");
    const auto stats=f.runtime.statistics();
    require(stats.active_results==0 && stats.peak_results==1 && stats.fence_reclaims==0 &&
            cudaStreamQuery(f.stream.handle)==cudaErrorNotReady,"last ack failed while kernel still active");
    f.audit.event("last-ack-before-kernel-end",stats.model_now_ps);
    release(obs.host->exit_kernel,1u); f.finish();
    const auto first=obs.host->key[0],second=obs.host->key[1];
    require(first.slot==second.slot && second.generation>first.generation && first.producer!=second.producer &&
            obs.host->status[0]==Status::Ok && obs.host->status[1]==Status::Ok &&
            std::equal(obs.host->output,obs.host->output+16,f.b.begin()) &&
            std::equal(obs.host->second,obs.host->second+16,f.c.begin()),"bad result lease reuse or isolation");
    const auto trace=f.runtime.audit();
    require(trace.size()==2,"unexpected final-ack completion count");
    delivery(f,obs.host->trace[0],trace[0]); delivery(f,obs.host->trace[1],trace[1]);
}

void reuse_after_fence(const fs::path& root,const fs::path& oracle) {
    Mapped<Observations> before,after;
    Fixture f(root,oracle,"p6_reuse_after_fence",options(false,1));
    f.runtime.start_live(1,1);
    launch(f,{1,1},finish_at_fence,f.decoy.pointer,before.device);
    f.until([&]{return f.runtime.live_idle();},"unacknowledged result survived kernel fence");
    const auto first=f.runtime.statistics();
    require(first.fence_reclaims==1 && first.active_results==0 && !first.result_acks &&
            std::equal(before.host->output,before.host->output+16,f.b.begin()),"kernel completion lost result ownership");
    f.audit.event("last-result-kernel-fence",first.model_now_ps);
    launch(f,{1,1},two_reads,f.decoy.pointer,after.device);
    f.finish();
    const auto trace=f.runtime.audit();
    const auto final=f.runtime.statistics();
    require(trace.size()==3 && final.result_acks==2 && final.fence_reclaims==1 &&
            trace[0].launch!=trace[1].launch && trace[0].producer==trace[1].producer &&
            trace[0].result_slot==trace[1].result_slot && trace[0].result_generation<trace[1].result_generation &&
            std::equal(after.host->output,after.host->output+16,f.b.begin()+24) &&
            std::equal(after.host->second,after.host->second+16,f.c.begin()+41),
            "next launch on fenced producer failed to acquire a fresh generation");
    f.audit.event("returned-before-kernel-end",trace[0].end_ps,before.host->trace[0].access.completion_seen_ns,trace[0],
                  before.host->trace[0].access.modeled_ps);
    delivery(f,after.host->trace[0],trace[1]); delivery(f,after.host->trace[1],trace[2]);
}

void failed_read(const fs::path& root,const fs::path& oracle,bool cancel) {
    Mapped<Observations> obs;
    std::fill_n(obs.host->output,4096,0x6d);
    Fixture f(root,oracle,cancel?"p6_abort_issued":"p6_short_read");
    f.runtime.start_live(1,1);
    if(cancel) f.store.pause_after_issue(true);
    else f.reads.inject_next_read(data::SsdFault::ShortRead);
    struct ReleaseOnExit {
        data::SsdStore& store;
        ~ReleaseOnExit() { store.pause_after_issue(false); }
    } release_on_exit{f.store};
    launch(f,{1,1},two_reads,f.decoy.pointer,obs.device);
    if(cancel) {
        f.until([&]{return f.reads.stats().nand_reads!=0;},"cancel case did not issue real source read");
        const hbf_eventlab::GlobalRequestId id{fixed_parent(f)};
        const auto job=f.reads.read_io(id);
        require(job && f.store.wait_issued(*job),"no issued job to cancel");
        f.runtime.abort();
        require(f.store.usage().outstanding_jobs==1 && f.reads.status(id)==data::ReadTicketState::Cancelled,
                "abort prematurely recycled issued SSD work, or left a model result live");
        f.store.pause_after_issue(false);
        f.store.wait_dispatch_idle();
        require(f.store.usage().outstanding_jobs==0,"late cancelled action never drained");
        std::cout << "abort=issued GPU lease reclaimed after kernel fence, SSD lease reclaimed after late native action\n";
    } else {
        const auto start=wall_ns();
        Status status=Status::Ok;
        while(status==Status::Ok && wall_ns()-start<f.config.timeout_ns) status=f.runtime.poll_live();
        require(status==Status::BackendError && f.store.failed() && f.store.stop_reason() &&
                f.store.stop_reason()->status==data::SsdStatus::ShortIo &&
                f.store.stop_reason()->actual_bytes==2048,"GPU did not propagate original SSD short completion");
    }
    const auto stats=f.runtime.statistics();
    require(stats.active_results==0 && stats.fence_reclaims==1 && !stats.result_acks && !stats.completed &&
            obs.host->status[0]==Status::BackendError && stats.backend.host.attempt_errors==0 &&
            std::all_of(obs.host->output,obs.host->output+4096,[](unsigned char b){return b==0x6d;}),
            "failed or cancelled request published bytes or stranded a GPU lease");
    f.audit.event(cancel?"aborted-native-drained":"ssd-short-read",stats.model_now_ps);
}

void background_service(const fs::path& root,const fs::path& oracle) {
    const auto file=ssd_test::fresh_file(root,"p6_service_worker");
    data::SsdStore store(file,disk_config());
    ssd_test::record(store.info(),file);
    data::WriteLifecycle writes(store);
    data::ReadLifecycle reads(store,writes);
    DeviceBytes decoy(8192);
    cuda_check(cudaMemset(decoy.pointer,0xa7,8192));
    const auto b=ssd_test::oracle(oracle,"page-0-v18.bin"),c=ssd_test::oracle(oracle,"page-1-v17.bin");
    std::vector<unsigned char> bytes(b.begin(),b.end());
    bytes.insert(bytes.end(),c.begin(),c.end());
    Mapped<Observations> obs;
    Stream stream;
    const auto o=options();
    Audit audit(file,o.time_scale);
    LiveTimingService service(o,reads,1,1);
    service.register_payload(decoy.pointer,bytes.data(),bytes.size());
    service.start();
    store.pause();
    struct ResumeOnExit { data::SsdStore& store; ~ResumeOnExit(){store.resume();} } resume{store};
    service.launch({1,1},reinterpret_cast<const void*>(two_reads),{&decoy.pointer,&obs.device},stream.handle);
    const auto start=wall_ns();
    while(!store.can_step()) {
        require(wall_ns()-start<o.timeout_ns,"background owner failed to enqueue physical read autonomously");
        std::this_thread::yield();
    }
    const auto before=service.statistics();
    require(before.submitted==1 && !before.completed && cudaStreamQuery(stream.handle)==cudaErrorNotReady,
            "worker completed while the native source action remained queued");
    audit.event("background-owner-native-pause",before.model_now_ps);
    store.resume();
    // The framework may wait for this stream: the separate owner keeps pumping
    // EventLab and SSD completions, even with no framework poll outstanding.
    cuda_check(cudaStreamSynchronize(stream.handle));
    service.finish();
    require(service.drained() && service.statistics().result_acks==2 &&
            std::equal(obs.host->output,obs.host->output+16,b.begin()+24) &&
            std::equal(obs.host->second,obs.host->second+16,c.begin()+41),
            "framework stream wait did not produce both returned SSD byte ranges");
    const auto trace=service.audit();
    require(trace.size()==2,"missing framework worker delivery");
    for(unsigned i=0;i<2;++i)
        audit.event("delivery",trace[i].end_ps,obs.host->trace[i].access.resumed_ns,trace[i],obs.host->trace[i].access.modeled_ps);
}

void reversed_delivery(const fs::path& root,const fs::path& oracle) {
    Mapped<Observations> obs;
    Fixture f(root,oracle,"p6_reverse");
    f.runtime.start_live(2,1);
    f.reads.hold_reads(true);
    launch(f,{2,1},ordered_readers,f.decoy.pointer,obs.device);
    f.until([&]{return f.reads.stats().senses>0;},"no first model sense");
    const auto id=fixed_parent(f);
    require(id!=0,"no model parent for first producer");
    f.reads.hold_read(hbf_eventlab::GlobalRequestId{id});
    f.reads.hold_reads(false);
    release(obs.host->allow_second,1u); release(obs.host->consume,1u);
    f.until([&]{return f.reads.stats().external_ready==1;},"second producer did not finish actual SSD read first");
    const auto partial=f.runtime.statistics();
    require(partial.submitted==2 && partial.completed==0 && !acquire(obs.host->first_consumed) &&
            !acquire(obs.host->second_consumed),"later data escaped dispatch order");
    std::uint64_t second_id=0;
    for(const auto& row:read_tsv(f.reads.trace_path())) {
        if(row.at("event")=="source-read") {
            second_id=std::stoull(row.at("parent"));
            require(second_id!=id,"first producer performed source read during hold");
        }
    }
    require(second_id!=0,"missing younger native source read");
    f.audit.event("younger-ssd-ready-before-older",partial.model_now_ps);
    f.reads.hold_read(std::nullopt);
    f.until([&]{return acquire(obs.host->first_consumed) && acquire(obs.host->second_consumed);},"ordered pairs never finished");
    release(obs.host->exit_kernel,1u); f.finish();
    const auto trace=f.runtime.audit();
    require(trace.size()==2 && trace[0].producer==0 && trace[1].producer==1 &&
            trace[0].dispatch<trace[1].dispatch && trace[0].published_wall_ns<=trace[1].published_wall_ns &&
            trace[0].data_ready_wall_ns>=trace[1].data_ready_wall_ns &&
            std::equal(obs.host->output,obs.host->output+16,f.b.begin()) &&
            std::equal(obs.host->second,obs.host->second+16,f.c.begin()),"incorrect release order or mixed results");
    delivery(f,obs.host->trace[0],trace[0]); delivery(f,obs.host->trace[1],trace[1]);
    std::cout << "actual SSD order=G" << second_id << ",G" << id << " GPU publication=0,1\n";
}

void captured_write(const fs::path& root,const fs::path& oracle) {
    Mapped<Observations> obs;
    Fixture f(root,oracle,"p6_write_ticket",options(true));
    const auto initial=read_tsv(f.file.string()+".model.tsv").size();
    f.runtime.start_live(1,1);
    launch(f,{1,1},mutate_after_capture,f.decoy.pointer,obs.device);
    f.finish();
    const auto stats=f.runtime.statistics();
    require(obs.host->status[0]==Status::Ok && obs.host->status[1]==Status::Ok &&
            std::equal(f.a.begin(),f.a.end(),obs.host->output) && stats.captured_writes==1 && stats.committed_writes==1,
            "full-page write lost captured input after GPU reuse");
    Page mutated;
    cuda_check(cudaMemcpy(mutated.data(),f.decoy.pointer,4096,cudaMemcpyDeviceToHost));
    require(std::all_of(mutated.begin(),mutated.end(),[](unsigned char byte){return byte==0xc3;}),
            "caller failed to mutate captured source");
    const auto rows=read_tsv(f.file.string()+".model.tsv");
    std::map<std::string,std::set<std::string>> fragment_commands;
    for(std::size_t i=initial;i<rows.size();++i)
        if(rows[i].at("event")=="accepted") fragment_commands[rows[i].at("parent")].insert(rows[i].at("command"));
    require(!fragment_commands.empty(),"no model write commands");
    for(const auto& entry:fragment_commands) require(entry.second.size()==64,"full-page write did not use 64 distinct Fragment64 commands");
    const auto trace=f.runtime.audit();
    require(trace.size()==2 && trace[0].write && !trace[1].write && trace[0].first_bytes==4096,
            "complete GPU write required another external write ticket");
    f.audit.event("write-committed",trace[0].end_ps,obs.host->trace[0].access.resumed_ns,trace[0],
                  obs.host->trace[0].access.modeled_ps);
    delivery(f,obs.host->trace[1],trace[1]);
    std::cout << "GPU writes=1 bytes=4096 distinct commands per model write=64 model pages="
              << fragment_commands.size() << '\n';
}

void wrong_key(const fs::path& root,const fs::path& oracle,const std::string& name,Corrupt field) {
    Mapped<Observations> obs;
    Fixture f(root,oracle,"p6_identity_"+name,options(false,1));
    if(field==Corrupt::CommonAbi || field==Corrupt::AsyncAbi) {
        AsyncProtocolInfo incompatible;
        if(field==Corrupt::CommonAbi) --incompatible.common_version;
        else --incompatible.version;
        bool rejected=false;
        try { f.runtime.start_live(1,1,incompatible); }
        catch(const std::invalid_argument&) { rejected=true; }
        require(rejected && !f.runtime.statistics().launches_submitted && !f.runtime.statistics().result_leases,
                "mixed ABI accepted, or allocated a payload");
        f.audit.event("abi-rejected",f.runtime.statistics().model_now_ps);
        std::cout << "ABI rejected=" << name << '\n';
        return;
    }
    f.runtime.start_live(1,1);
    launch(f,{1,1},invalid_ack,f.decoy.pointer,obs.device,field);
    if(field==Corrupt::Duplicate) {
        f.until([&]{return acquire(obs.host->first_consumed) && f.runtime.statistics().result_acks==1;},
                "legitimate ack was not processed");
        release(obs.host->ack_again,1u);
        f.until([&]{return f.runtime.statistics().duplicate_acks==1;},"duplicate ack not recognized");
        require(f.runtime.statistics().result_acks==1 && f.runtime.statistics().active_results==1 &&
                obs.host->key[0].slot==obs.host->key[1].slot &&
                obs.host->key[0].generation<obs.host->key[1].generation,
                "stale duplicate released a new allocation");
        release(obs.host->consume,1u); f.finish();
        const auto trace=f.runtime.audit();
        require(trace.size()==2 && std::equal(obs.host->output,obs.host->output+16,f.b.begin()) &&
                std::equal(obs.host->second,obs.host->second+16,f.c.begin()),"duplicate damaged read result");
        delivery(f,obs.host->trace[0],trace[0]);
        delivery(f,obs.host->trace[1],trace[1]);
    } else {
        const auto start=wall_ns();
        Status status=Status::Ok;
        while(status==Status::Ok && wall_ns()-start<f.config.timeout_ns) status=f.runtime.poll_live();
        require(status==Status::ProtocolError && f.runtime.statistics().result_acks==0,
                "invalid release accepted or changed into an unrelated failure");
        cuda_check(cudaStreamSynchronize(f.stream.handle));
        require(acquire(obs.host->first_held)==1,"bad ack never written by GPU");
        f.audit.event("invalid-ack-rejected",f.runtime.statistics().model_now_ps);
        std::cout << "GPU rejection=" << name << " status=ProtocolError\n";
    }
}

void initialization_retry(const fs::path& root,const fs::path& oracle,const std::string& entry) {
    const auto file=ssd_test::fresh_file(root,"p6_registration_"+entry);
    data::SsdStore store(file,disk_config());
    ssd_test::record(store.info(),file);
    data::WriteLimits limits;
    limits.capture_bytes=4096;
    data::WriteLifecycle writes(store,limits);
    data::ReadLifecycle reads(store,writes);
    const auto b=ssd_test::oracle(oracle,"page-0-v18.bin");
    const auto a=ssd_test::oracle(oracle,"page-0-v17.bin");
    std::vector<unsigned char> input(b.begin(),b.end());
    input.insert(input.end(),a.begin(),a.end());
    DeviceBytes device(input.size());
    cuda_check(cudaMemcpy(device.pointer,input.data(),input.size(),cudaMemcpyHostToDevice));
    if(entry=="payload") cuda_check(cudaMemcpy(device.pointer,a.data(),a.size(),cudaMemcpyHostToDevice));
    Stream stream;
    Mapped<Observations> obs;
    const auto opts=options(false,1);
    Audit audit(file,opts.time_scale);
    AsyncRuntime runtime(opts,reads);
    const unsigned char* registered=device.pointer;
    auto register_range=[&](std::size_t bytes,std::size_t offset=0) {
        if(entry=="readonly") runtime.register_readonly(device.pointer+offset,bytes);
        else if(entry=="payload") runtime.register_payload(device.pointer+offset,input.data()+offset,bytes);
        else registered=static_cast<const unsigned char*>(runtime.upload(input.data()+offset,bytes));
    };
    const auto idle=runtime.statistics();
    const auto usage=store.usage();
    auto unchanged=[&] {
        const auto s=runtime.statistics();
        const auto physical=store.usage();
        require(s.model_now_ps==idle.model_now_ps && !s.backend.registered_globals && !s.backend.completed_globals &&
                !s.backend.registered_fragments && !writes.stats().accepted_commands &&
                !writes.stats().accepted_fragments && !writes.stats().program_issued && !store.failed() &&
                usage.jobs==physical.jobs && usage.buffers==physical.buffers && usage.extents==physical.extents &&
                usage.working_pages==physical.working_pages && usage.outstanding_jobs==physical.outstanding_jobs,
                "refused initialization changed model or occupied SSD resources");
    };
    bool too_large=false;
    try { register_range(8192); }
    catch(const InitializationBackpressure&) { throw std::runtime_error("two pages permanently exceed capture bound"); }
    catch(const std::length_error&) { too_large=true; }
    require(too_large,"static initialization overflow accepted"); unchanged();
    auto borrowed=writes.try_capture(a.data(),4096);
    require(borrowed.has_value(),"could not borrow the one physical capture credit");
    bool pressure=false;
    try { register_range(4096); }
    catch(const InitializationBackpressure&) { pressure=true; }
    require(pressure,"missing retryable one-page capture backpressure"); unchanged();
    borrowed.reset();
    register_range(4096);
    const auto init=runtime.statistics().backend;
    require(init.registered_globals==1 && init.completed_globals==1 && init.registered_fragments==64 &&
            writes.stats().accepted_commands==1 && writes.stats().accepted_fragments==64 &&
            writes.stats().program_issued==1 && writes.stats().external_commits==1,
            "registration retry did not initialize exactly one page");
    too_large=false;
    try { register_range(4096,4096); }
    catch(const InitializationBackpressure&) { throw std::runtime_error("permanent registered page counted as temporary"); }
    catch(const std::length_error&) { too_large=true; }
    require(too_large && runtime.statistics().backend.registered_globals==1 && writes.stats().program_issued==1,
            "registration with all capture credit permanently retained was not an atomic refusal");
    std::fill(input.begin(),input.end(),0x3c);
    runtime.prepare({{1,1}});
    runtime.launch(0,reinterpret_cast<const void*>(read_registered_page),{&registered,&obs.device},stream.handle);
    require(runtime.serve()==Status::Ok && runtime.drained(),"GPU read after registration retry did not drain");
    const auto stats=runtime.statistics();
    require(obs.host->status[0]==Status::Ok && std::equal(b.begin(),b.end(),obs.host->output) &&
            stats.submitted==1 && stats.completed==1 && stats.result_acks==1 && stats.active_results==0 &&
            stats.backend.registered_globals==2 && stats.backend.completed_globals==2 &&
            stats.backend.registered_fragments==128 && stats.backend.sectors==64 && reads.stats().nand_reads &&
            writes.stats().program_issued==1,"recovered registration lost physical bytes or duplicated model work");
    const auto trace=runtime.audit();
    require(trace.size()==1 && trace[0].sectors==64,"missing GPU read receipt for retried range");
    audit.event("registration-retry-delivery",trace[0].end_ps,obs.host->trace[0].access.resumed_ns,trace[0],
                obs.host->trace[0].access.modeled_ps);
    std::cout << entry << " static=TooLarge borrowed=Backpressured released=accepted retained=TooLarge"
              << " program=" << writes.stats().program_issued << " globals=" << stats.backend.completed_globals
              << " GPU_read_bytes=" << trace[0].first_bytes << '\n';
}

void producer_ticket(const fs::path& root,const fs::path& oracle) {
    reversed_delivery(root,oracle);
    captured_write(root,oracle);
    for(const auto* entry:{"payload","readonly","upload"}) initialization_retry(root,oracle,entry);
    for(const auto& test:std::vector<std::pair<std::string,Corrupt>>{
        {"session",Corrupt::Session},{"launch",Corrupt::Launch},{"producer",Corrupt::Producer},
        {"ticket",Corrupt::Ticket},{"generation",Corrupt::Generation},{"slot",Corrupt::Slot},
        {"offset",Corrupt::Offset},{"common_abi",Corrupt::CommonAbi},{"async_abi",Corrupt::AsyncAbi},
        {"duplicate",Corrupt::Duplicate}})
        wrong_key(root,oracle,test.first,test.second);
}
}

int main(int argc,char** argv) try {
    ssd_test::require(argc==4,"expected case, dedicated SSD root and frozen oracle");
    const std::string test=argv[1];
    const std::filesystem::path root=std::filesystem::u8path(argv[2]),oracle=std::filesystem::u8path(argv[3]);
    if(test=="gpu_returned_payload") returned_payload(root,oracle);
    else if(test=="gpu_live_progress") {
        slow_io(root,oracle,false);
        background_service(root,oracle);
        failed_read(root,oracle,false);
        failed_read(root,oracle,true);
    }
    else if(test=="gpu_recorded_arrivals") slow_io(root,oracle,true);
    else if(test=="gpu_final_ack") { final_ack(root,oracle); reuse_after_fence(root,oracle); }
    else if(test=="gpu_producer_ticket") producer_ticket(root,oracle);
    else throw std::invalid_argument("unknown GPU live acceptance");
    std::cout << "PASS " << test << '\n';
    return 0;
} catch(const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
