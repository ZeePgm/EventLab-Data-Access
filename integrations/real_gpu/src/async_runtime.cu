#include "hbflab/async_runtime.hpp"
#include <string>
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include <cstring>
#include <optional>
#include "hbflab/async_order.hpp"
#include "hbflab/device.cuh"
#include <cuda.h>
#include <chrono>
#include <deque>
#include <new>
#include <thread>

namespace hbflab {
namespace {
void ck(cudaError_t e){if(e!=cudaSuccess)throw std::runtime_error(cudaGetErrorString(e));}
__global__ void read_epoch(std::uint64_t* output){*output=gpu_now_ns();}
std::uint64_t wall_ns(){return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();}
}
struct AsyncRuntime::Impl {
    struct Launch {
        AsyncDeviceView view{};cudaStream_t stream=nullptr;cudaEvent_t event=nullptr;
        bool launched=false,finished=false;
        std::uint64_t started_at=0;
    };
    AsyncRuntimeOptions options;
    hbf_eventlab::data::ReadLifecycle* reads;
    TimingBackend backend;
    unsigned char* host_pool=nullptr;unsigned char* device_pool=nullptr;
    struct Delivery {
        AsyncPayloadKey key{},last_ack{},last_cancel{},last_published{};
        std::uint64_t notification=0,admitted_ps=0,ready_ns=0;
        std::uint64_t admitted_wall_ns=0;
        bool claimed=false,published=false,write=false,admitted=false,cancelled=false,cancel_notified=false;
        std::optional<ReadResult> result;
    };
    std::vector<Delivery> deliveries;
    std::vector<std::uint32_t> free_slots;
    std::vector<std::uint64_t> generations;
    std::deque<FrontierItem> admission_queue;
    std::deque<std::uint32_t> publication_order;
    std::uint32_t grant_cursor=0;
    std::uint64_t last_submission=0;
    bool waiting_for_credit=false;
    std::uint64_t session=hbf_eventlab::data::allocate_session_id();
    CUcontext context=nullptr;int ordinal=0;
    const std::thread::id owner=std::this_thread::get_id();
    AsyncMailbox* host=nullptr;AsyncMailbox* device=nullptr;Range* device_ranges=nullptr;
    std::vector<Range> ranges;std::vector<void*> allocations;std::vector<Launch> launches;
    std::vector<std::uint32_t> owners;
    std::vector<std::uint64_t> admitted_at;
    std::vector<std::uint64_t> dispatches;
    std::vector<std::size_t> launch_inflight;
    std::vector<TimedRead> pending;
    std::unique_ptr<AsyncOrder> order;
    std::deque<AsyncServiceTrace> traces;
    std::deque<AsyncMediaTrace> media_traces;
    std::vector<std::pair<std::uint64_t,std::uint64_t>> media_ranges;
    std::uint64_t wall_epoch=0,dispatch_serial=0;
    struct Media {
        bool active=false,done=false,write=false;
        std::uint64_t logical=0,ticket=0,dispatch=0,ready_wall_ns=0;
        std::uint32_t bytes=0;
        std::array<std::uint64_t,64> tokens{};
        ReadResult read_result{};WriteResult write_result{};
    } media;
    AsyncRuntimeStats stats;
    std::size_t inflight=0;
    bool prepared=false,served=false,poisoned=false,live=false;
    std::uint64_t next_launch=1;
    explicit Impl(AsyncRuntimeOptions o):options(o),reads(nullptr),backend(o.backend) { initialize(o); }
    Impl(AsyncRuntimeOptions o,hbf_eventlab::data::ReadLifecycle& port):options(o),reads(&port),backend(o.backend,port) { initialize(o); }
    void initialize(const AsyncRuntimeOptions& o) {
        if(!session || !o.time_scale || o.time_scale>1000000 || !o.timeout_ns || o.timeout_ns>1000000000 ||
           !o.service_timeout_ns || o.service_timeout_ns>60000000000ull || o.audit_limit>1000000 || o.result_slots>max_async_producers ||
           o.read_delivery_delay_ns>=o.timeout_ns)
            throw std::invalid_argument("invalid asynchronous runtime limits");
        ranges.reserve(max_ranges);
        allocations.reserve(max_ranges);
        ck(cudaFree(nullptr));ck(cudaGetDevice(&ordinal));
        if(cuCtxGetCurrent(&context)!=CUDA_SUCCESS || !context)throw std::runtime_error("missing CUDA context");
        cudaDeviceProp p{};ck(cudaGetDeviceProperties(&p,ordinal));
        if(!p.canMapHostMemory || !p.unifiedAddressing || p.major<7)throw std::runtime_error("asynchronous bridge requires mapped memory/UVA/SM70+");
    }
    void current() const {
        CUcontext ctx=nullptr;int dev=-1;ck(cudaGetDevice(&dev));
        if(owner!=std::this_thread::get_id() || dev!=ordinal || cuCtxGetCurrent(&ctx)!=CUDA_SUCCESS || ctx!=context)
            throw std::runtime_error("asynchronous runtime owner/context mismatch");
    }
    void fail(Status status) {
        poisoned=true;
        if(host)for(std::size_t i=0;i<owners.size();++i)release(host[i].terminal,static_cast<std::uint32_t>(status));
    }
    ~Impl() {
        if(!context)return;
        CUcontext previous=nullptr;cuCtxGetCurrent(&previous);
        if(cuCtxSetCurrent(context)!=CUDA_SUCCESS)return;
        const bool unfinished=host && (!served || poisoned);
        if(unfinished && !poisoned)fail(Status::ProtocolError);
        bool fenced=true;
        for(auto& l:launches)if(l.launched && cudaEventSynchronize(l.event)!=cudaSuccess)fenced=false;
        if(unfinished && reads) {try{abort_data();}catch(...){}}
        // On a device fault a failed fence provides no safe reclaim point.
        // Leave CUDA allocations quarantined for context teardown.
        if(!fenced && cudaDeviceSynchronize()!=cudaSuccess){cuCtxSetCurrent(previous);return;}
        for(auto& l:launches)if(l.event)cudaEventDestroy(l.event);
        for(auto p:allocations)cudaFree(p);
        if(device_ranges)cudaFree(device_ranges);
        if(host_pool)cudaFreeHost(host_pool);
        if(host)cudaFreeHost(host);
        cuCtxSetCurrent(previous);
    }
    void complete_media(const ReadResult& r,std::uint32_t replayed=0) {
        const auto producer=static_cast<unsigned>(owners.size());const auto state=order->slot(producer);
        if(!media.active || media.done || state.ticket!=media.ticket || r.status!=Status::Ok)
            throw std::runtime_error("shared media completion mismatch");
        media.read_result=r;media.write_result={r.status,r.begin_ps,r.end_ps,replayed};
        if(options.audit_limit) {
            if(media_traces.size()==options.audit_limit){media_traces.pop_front();++stats.audit_dropped;}
            media_traces.push_back({media.ticket,media.dispatch,state.arrival_ns,state.arrival_ps,r.end_ps,state.floor_ns,
                                   media.logical,producer,media.bytes,replayed,media.write,
                                   media.ready_wall_ns,wall_ns(),0,scale_ticks(r.end_ps-r.begin_ps,options.time_scale,1000,true)});
        }else ++stats.audit_dropped;
        order->complete(producer,media.ticket);media.done=true;++stats.media_completed;
    }
    void begin_media(std::uint64_t logical,std::uint32_t bytes,const std::array<std::uint64_t,64>* tokens) {
        current();
        if(!live || served || poisoned || media.active || media_ranges.empty())throw std::runtime_error("shared media session unavailable");
        bool valid=false;
        for(const auto& range:media_ranges)
            if(logical>=range.first && bytes<=range.second && logical-range.first<=range.second-bytes)valid=true;
        if(!bytes || bytes>4096 || !valid || (tokens && (bytes!=4096 || logical%4096)))
            throw std::invalid_argument("shared media range invalid");
        const auto producer=static_cast<unsigned>(owners.size());
        const auto ticket=hbf_eventlab::checked_add(order->slot(producer).ticket,1);
        order->grant(producer,ticket,backend.now_ps());
        media={};media.active=true;media.logical=logical;media.bytes=bytes;media.ticket=ticket;media.write=tokens!=nullptr;
        if(tokens)media.tokens=*tokens;
    }
    void reclaim(std::uint32_t i,bool fence) {
        auto& d=deliveries[i];free_slots.push_back(d.key.slot);
        if(options.on_result_reclaimed)options.on_result_reclaimed(d.key,wall_ns(),fence);
        if(fence){release(host[i].fenced_sequence,d.key.ticket);++stats.fence_reclaims;}
        else {
            d.last_ack=d.key;
            if(d.cancel_notified) ++stats.cancelled_acks; else ++stats.result_acks;
        }
        d.claimed=d.published=d.admitted=d.cancelled=d.cancel_notified=false;
        d.result.reset();--stats.active_results;
    }
    Status poll_ack(std::uint32_t i) {
        if(!reads)return Status::Ok;
        auto& d=deliveries[i];auto& m=host[i];
        const auto serial=acquire(m.consumed_sequence);
        if(serial==d.notification)return Status::Ok;
        if(d.notification==UINT64_MAX || serial!=d.notification+1)return Status::ProtocolError;
        const auto ack=m.consumed;d.notification=serial;
        if(d.last_ack.ticket && same_payload(ack,d.last_ack)){++stats.duplicate_acks;return Status::Ok;}
        if(!d.claimed || (!d.published && !d.cancel_notified) || !same_payload(ack,d.key))return Status::ProtocolError;
        reclaim(i,false);return Status::Ok;
    }
    Status finish_producer(std::uint32_t i) {
        const auto ack=poll_ack(i);if(ack!=Status::Ok)return ack;
        if(reads && deliveries[i].claimed) {
            if(!deliveries[i].published && !deliveries[i].cancel_notified)return Status::ProtocolError;
            reclaim(i,true);
        }
        return Status::Ok;
    }
    void abort_data() {
        if(reads)reads->abort();
    }
    void stop_launched() {
        // After terminal release, only a recorded completion event proves
        // a kernel has stopped dereferencing the mapped pool.
        for(auto& l:launches)if(l.launched && cudaEventSynchronize(l.event)!=cudaSuccess) {
            ck(cudaDeviceSynchronize());break;
        }
        if(reads)for(std::uint32_t i=0;i<deliveries.size();++i)if(deliveries[i].claimed)reclaim(i,true);
    }
    std::uint64_t reserve_payload(const void* input,std::size_t bytes,bool from_device=false,void** upload=nullptr) {
        const auto padded=hbf_eventlab::checked_mul(hbf_eventlab::checked_add(bytes,4095)/4096,4096);
        if(!reads)return backend.reserve(padded);
        if(padded>options.backend.geometry.channel_bytes())throw std::invalid_argument("range exceeds logical media");
        return backend.reserve_pages(static_cast<std::size_t>(padded),[&](std::size_t offset,std::uint8_t* page) {
            const auto count=std::min<std::size_t>(max_read_bytes,bytes-offset);
            const auto* source=static_cast<const unsigned char*>(input)+offset;
            if(from_device)ck(cudaMemcpy(page,source,count,cudaMemcpyDeviceToHost));
            else std::memcpy(page,source,count);
            std::memset(page+count,0,max_read_bytes-count);
            if(upload) {
                if(!*upload)ck(cudaMalloc(upload,bytes));
                ck(cudaMemcpy(static_cast<unsigned char*>(*upload)+offset,page,count,cudaMemcpyHostToDevice));
            }
        });
    }
    void registration_error() {
        if(backend.poisoned() || (reads && reads->admission_stopped()))fail(Status::BackendError);
    }
    void record_completion(std::uint32_t i,ReadResult result) {
        auto& d=deliveries.at(i);
        if(d.result || (reads && (!d.claimed || d.published)))throw std::invalid_argument("duplicate GPU completion");
        d.ready_ns=wall_ns();d.result=std::move(result);
    }
    Status publish(std::uint32_t i) {
        auto& d=deliveries[i];const auto state=order->slot(i);
        const auto& r=*d.result;if(r.status!=Status::Ok)return r.status;
        auto c=data_record<Completion>();c.ticket=state.ticket;c.status=Status::Ok;c.modeled_ps=r.end_ps-r.begin_ps;
        if(d.cancelled) {
            // The model and physical action have both drained. The consumer
            // sees a terminal notice only; no bytes enter the mapped slot.
            auto& m=host[i];c.status=Status::Cancelled;
            d.cancel_notified=true;m.returned=d.key;m.completion=c;
            order->complete(i,state.ticket);release(m.done_sequence,state.ticket);
            d.result.reset();++stats.cancelled_reads;--inflight;--launch_inflight[owners[i]];
            return Status::Ok;
        }
        c.delay_ns=scale_ticks(c.modeled_ps,options.time_scale,1000,true);
        if(c.delay_ns>=options.timeout_ns)return Status::Timeout;
        auto& m=host[i];
        if(reads) {
            if(!d.write) {
                if(r.bytes.size()!=d.key.bytes)return Status::ProtocolError;
                std::memcpy(host_pool+static_cast<std::size_t>(d.key.slot)*max_read_bytes,r.bytes.data(),r.bytes.size());
                if(options.backend.on_payload_memory)options.backend.on_payload_memory("copy-mapped",r.bytes.data(),r.bytes.size());
            } else ++stats.committed_writes;
            m.returned=d.key;d.published=true;d.last_published=d.key;
        }
        const auto published=wall_ns();
        const auto target=hbf_eventlab::checked_add(hbf_eventlab::checked_add(wall_epoch,state.arrival_ns-stats.gpu_epoch_ns),c.delay_ns);
        if(options.audit_limit) {
            if(traces.size()==options.audit_limit){traces.pop_front();++stats.audit_dropped;}
            const auto& request=m.request.read;
            traces.push_back({launches[owners[i]].view.launch,state.ticket,state.arrival_ns,state.arrival_ps,r.end_ps,i,r.sectors,
                dispatches[i],state.floor_ns,request.spans[0].address,request.spans[0].bytes,request.span_count,
                d.key.slot,d.key.generation,d.admitted_ps,d.ready_ns,published,published>target?published-target:0,d.write,d.admitted_wall_ns});
        }else ++stats.audit_dropped;
        order->complete(i,state.ticket);m.completion=c;release(m.done_sequence,state.ticket);
        if(reads && !d.write && options.backend.on_payload_memory)
            options.backend.on_payload_memory("release-parent",r.bytes.data(),r.bytes.capacity());
        d.result.reset();++stats.completed;--inflight;--launch_inflight[owners[i]];return Status::Ok;
    }
    Status poll() {
        for(std::uint32_t i=0;i<owners.size();++i) {
            const auto ack=poll_ack(i);if(ack!=Status::Ok)return ack;
        }
        const auto first=grant_cursor;
        for(std::uint32_t n=0;n<owners.size();++n) {
            const auto i=static_cast<std::uint32_t>((first+n)%owners.size());
            if(owners[i]==UINT32_MAX)continue;
            auto& m=host[i];const auto& l=launches[owners[i]];
            if(const auto terminal=acquire(m.terminal))
                return terminal<=static_cast<unsigned>(Status::ProtocolError)?static_cast<Status>(terminal):Status::ProtocolError;
            auto state=order->slot(i);
            const auto want=acquire(m.want_sequence);
            if(state.state==AsyncOrder::State::Parked && want!=state.ticket) {
                if(l.finished || state.ticket==UINT64_MAX || want!=state.ticket+1)return Status::ProtocolError;
                auto& d=deliveries[i];
                if(reads) {
                    if(d.claimed || free_slots.empty())continue;
                    const auto slot=free_slots.back();
                    if(generations[slot]==UINT64_MAX)return Status::ProtocolError;
                    free_slots.pop_back();
                    d.key={session,l.view.launch,want,++generations[slot],i,slot,0,max_read_bytes};
                    d.claimed=true;m.grant=d.key;++stats.result_leases;++stats.active_results;
                    if(options.on_result_leased)options.on_result_leased(d.key,wall_ns());
                    stats.peak_results=std::max(stats.peak_results,stats.active_results);
                    grant_cursor=static_cast<std::uint32_t>((i+1)%owners.size());
                }
                const auto floor=order->grant(i,want,backend.now_ps());
                admitted_at[i]=wall_ns();m.floor_ns=floor;release(m.grant_sequence,want);++stats.grants;
                state=order->slot(i);
            }else if(want!=state.ticket)return Status::ProtocolError;
            const auto request=acquire(m.request_sequence);
            if(state.state==AsyncOrder::State::Granted) {
                if(wall_ns()-admitted_at[i]>=options.timeout_ns)return Status::Timeout;
                if(request==state.ticket) {
                    const auto r=m.request;
                    if(r.version!=async_abi_version || r.session!=session || r.launch!=l.view.launch || r.read.version!=data_abi_version ||
                       r.read.producer!=i || r.read.ticket!=state.ticket || r.read.status!=Status::Ok ||
                       !r.read.span_count || r.read.span_count>max_spans)return Status::ProtocolError;
                    TimedRead work{0,{}};std::uint64_t bytes=0;
                    for(unsigned j=0;j<r.read.span_count;++j) {
                        const auto& span=r.read.spans[j];
                        if(span.range>=ranges.size())return Status::InvalidRange;
                        const auto& range=ranges[span.range];
                        if(!span.bytes || span.bytes>max_read_bytes || span.address<range.gpu_base ||
                           span.bytes>range.bytes || span.address-range.gpu_base>range.bytes-span.bytes)return Status::InvalidRange;
                        bytes+=span.bytes;work.spans.push_back({range.logical_base+span.address-range.gpu_base,span.bytes});
                    }
                    if(bytes>max_read_bytes)return Status::InvalidRange;
                    auto& d=deliveries[i];d.write=r.operation==AsyncOperation::WritePage;
                    if(r.operation!=AsyncOperation::Read && !d.write)return Status::ProtocolError;
                    if(d.write && (!reads || bytes!=max_read_bytes || work.spans.size()!=1 || work.spans[0].logical%max_read_bytes))
                        return Status::InvalidRange;
                    if(reads) {
                        d.key.bytes=static_cast<std::uint32_t>(bytes);
                        if(!d.claimed || !same_payload(r.payload,d.key))return Status::ProtocolError;
                    }
                    order->publish(i,state.ticket,r.read.arrival_ns);
                    work.arrival_ps=order->slot(i).arrival_ps;pending[i]=std::move(work);
                }else if(request!=state.ticket-1)return Status::ProtocolError;
            }else if(request!=state.ticket)return Status::ProtocolError;
        }
        if(media.active && !media.done) {
            const auto producer=static_cast<unsigned>(owners.size());const auto state=order->slot(producer);
            if(state.state==AsyncOrder::State::Granted) {
                // Correlate CPU readiness to the sampled GPU epoch, then wait
                // for admission exactly as a GPU source does. Never backdate
                // or silently clamp a published request to a future floor.
                const auto wall=wall_ns();const auto correlated=hbf_eventlab::checked_add(stats.gpu_epoch_ns,wall-wall_epoch);
                if(correlated>=state.floor_ns){order->publish(producer,state.ticket,correlated);media.ready_wall_ns=wall;}
            }
        }
        for(const auto& item:order->ready())admission_queue.push_back(item);
        while(!admission_queue.empty()) {
            const auto ready=admission_queue.front();
            auto admission=ready.arrival_ps;
            if(waiting_for_credit) {
                // A real reservation refusal kept this producer and its sorted
                // suffix outside the model. Only a now-sealed tick is retried.
                if(admission<=backend.now_ps())admission=hbf_eventlab::checked_add(backend.now_ps(),1);
                admission=std::max(admission,last_submission);
            }
            if(admission>=order->unknown_floor())break;
            if(ready.producer==owners.size()) {
                const auto id=std::uint64_t{ready.producer}+1;
                if(media.write)backend.submit_write(id,admission,media.logical,media.tokens);
                else backend.submit_read(id,{admission,{{media.logical,media.bytes}}});
                last_submission=admission;admission_queue.pop_front();media.dispatch=++dispatch_serial;++stats.media_submitted;continue;
            }
            const auto i=ready.producer;auto& d=deliveries[i];auto& work=pending[i];
            work.arrival_ps=admission;
            if(d.write) {
                const auto result=backend.submit_write_bytes(std::uint64_t{i}+1,admission,work.spans.front().logical,
                    host_pool+static_cast<std::size_t>(d.key.slot)*max_read_bytes,max_read_bytes);
                if(result==hbf_eventlab::InputDisposition::Backpressured){waiting_for_credit=true;break;}
                if(result!=hbf_eventlab::InputDisposition::Registered)return Status::BackendError;
                release(host[i].captured_sequence,ready.ticket);++stats.captured_writes;
            } else backend.submit_read(std::uint64_t{i}+1,work);
            d.admitted=true;d.admitted_ps=admission;last_submission=admission;admission_queue.pop_front();
            if(reads) {
                if(options.audit_limit)d.admitted_wall_ns=wall_ns();
                publication_order.push_back(i);
            }
            ++stats.submitted;++inflight;stats.peak_inflight=std::max(stats.peak_inflight,inflight);
            dispatches[ready.producer]=++dispatch_serial;++launch_inflight[owners[ready.producer]];
            if(reads && !d.write && options.on_read_admitted)
                options.on_read_admitted(d.key,dispatch_serial,ready.arrival_ps,work);
        }
        if(admission_queue.empty())waiting_for_credit=false;
        std::size_t active_launches=0;
        for(auto count:launch_inflight)if(count)++active_launches;
        stats.peak_active_launches=std::max(stats.peak_active_launches,active_launches);
        if(media.active && !media.done)stats.peak_gpu_during_media=std::max(stats.peak_gpu_during_media,inflight);
        backend.advance_before(order->unknown_floor());
        for(auto& completed:backend.take_completed()) {
            const auto i=static_cast<std::uint32_t>(completed.id-1);
            if(i==owners.size()){complete_media(completed.result);continue;}
            record_completion(i,std::move(completed.result));
            if(!reads){const auto status=publish(i);if(status!=Status::Ok)return status;}
        }
        for(const auto& completed:backend.take_completed_writes()) {
            const auto i=static_cast<std::uint32_t>(completed.id-1);const auto& w=completed.result;
            if(i==owners.size() && media.write){complete_media({w.status,w.begin_ps,w.end_ps,0},w.replayed_pages);continue;}
            if(!reads || !deliveries.at(i).write)throw std::invalid_argument("unexpected write completion");
            record_completion(i,{w.status,w.begin_ps,w.end_ps,0});
        }
        while(!publication_order.empty() && deliveries[publication_order.front()].result) {
            const auto i=publication_order.front();
            const auto& delivery=deliveries[i];
            // Keep dispatch order while continuing to poll SSD, grants and acknowledgements.
            if(options.read_delivery_delay_ns && !delivery.write && delivery.result->status==Status::Ok &&
               wall_ns()-delivery.ready_ns<options.read_delivery_delay_ns)break;
            const auto status=publish(i);if(status!=Status::Ok)return status;
            publication_order.pop_front();
        }
        return Status::Ok;
    }
};
AsyncRuntime::AsyncRuntime(AsyncRuntimeOptions o):impl_(std::make_unique<Impl>(o)){}
AsyncRuntime::AsyncRuntime(AsyncRuntimeOptions o,hbf_eventlab::data::ReadLifecycle& port):impl_(std::make_unique<Impl>(o,port)){}
AsyncRuntime::~AsyncRuntime()=default;
void AsyncRuntime::register_readonly(const void* source,std::size_t bytes) {
    register_payload(source,nullptr,bytes);
}
void AsyncRuntime::register_payload(const void* source,const void* initial,std::size_t bytes) {
    auto& s=*impl_;s.current();
    if(s.prepared || s.poisoned || !source || !bytes || s.ranges.size()==max_ranges)
        throw std::invalid_argument("invalid asynchronous borrowed range");
    const auto address=reinterpret_cast<CUdeviceptr>(source);
    CUdeviceptr base=0;std::size_t size=0;CUcontext context=nullptr;
    CUmemorytype kind{};
    if(cuPointerGetAttribute(&context,CU_POINTER_ATTRIBUTE_CONTEXT,address)!=CUDA_SUCCESS || context!=s.context ||
       cuPointerGetAttribute(&kind,CU_POINTER_ATTRIBUTE_MEMORY_TYPE,address)!=CUDA_SUCCESS || kind!=CU_MEMORYTYPE_DEVICE ||
       cuMemGetAddressRange(&base,&size,address)!=CUDA_SUCCESS || address<base || bytes>size || address-base>size-bytes)
        throw std::invalid_argument("borrow requires device allocation bounds in this context");
    for(const auto& r:s.ranges)if(address>=r.gpu_base?address-r.gpu_base<r.bytes:r.gpu_base-address<bytes)
        throw std::invalid_argument("borrow overlaps registered range");
    const auto padded=hbf_eventlab::checked_mul(hbf_eventlab::checked_add(bytes,4095)/4096,4096);
    if(initial && !s.reads)throw std::invalid_argument("explicit payload requires physical port");
    if(padded>s.options.backend.geometry.channel_bytes())throw std::invalid_argument("range exceeds logical media");
    try {
        const auto logical=s.reserve_payload(initial?initial:source,bytes,!initial);
        s.ranges.push_back({address,bytes,logical});
    }
    catch(...){s.registration_error();throw;}
}
std::uint64_t AsyncRuntime::reserve_media(std::uint64_t bytes) {
    auto& s=*impl_;s.current();
    if(s.prepared || s.poisoned || s.media_ranges.size()>=16)throw std::runtime_error("media registration is frozen or full");
    const auto base=s.backend.reserve(bytes);s.media_ranges.push_back({base,bytes});return base;
}
ReadResult AsyncRuntime::read_media(std::uint64_t logical,std::uint32_t bytes) {
    auto& s=*impl_;s.begin_media(logical,bytes,nullptr);const auto start=wall_ns();
    try {
        for(;;) {
            if(poll_live()!=Status::Ok)throw std::runtime_error("shared read terminal failure");
            if(wall_ns()-start>=s.options.service_timeout_ns)throw std::runtime_error("shared read timeout");
            if(s.media.done && wall_ns()-s.media.ready_wall_ns>=scale_ticks(s.media.read_result.end_ps-s.media.read_result.begin_ps,s.options.time_scale,1000,true))break;
            std::this_thread::yield();
        }
        if(!s.media_traces.empty() && s.media_traces.back().ticket==s.media.ticket)s.media_traces.back().resumed_wall_ns=wall_ns();
        s.media.active=false;return s.media.read_result;
    }catch(...){s.fail(Status::BackendError);throw;}
}
WriteResult AsyncRuntime::write_media(std::uint64_t logical,const std::array<std::uint64_t,64>& tokens) {
    auto& s=*impl_;s.begin_media(logical,4096,&tokens);const auto start=wall_ns();
    try {
        for(;;) {
            if(poll_live()!=Status::Ok)throw std::runtime_error("shared write terminal failure");
            if(wall_ns()-start>=s.options.service_timeout_ns)throw std::runtime_error("shared write timeout");
            if(s.media.done && wall_ns()-s.media.ready_wall_ns>=scale_ticks(s.media.write_result.end_ps-s.media.write_result.begin_ps,s.options.time_scale,1000,true))break;
            std::this_thread::yield();
        }
        if(!s.media_traces.empty() && s.media_traces.back().ticket==s.media.ticket)s.media_traces.back().resumed_wall_ns=wall_ns();
        s.media.active=false;return s.media.write_result;
    }catch(...){s.fail(Status::BackendError);throw;}
}
std::vector<AsyncMediaTrace> AsyncRuntime::take_media_audit() {
    auto& s=*impl_;s.current();std::vector<AsyncMediaTrace> result(s.media_traces.begin(),s.media_traces.end());s.media_traces.clear();return result;
}
void AsyncRuntime::abort(){auto& s=*impl_;s.current();s.fail(Status::BackendError);s.stop_launched();s.abort_data();}
const void* AsyncRuntime::upload(const void* source,std::size_t bytes) {
    auto& s=*impl_;s.current();
    if(s.prepared || s.poisoned || !source || !bytes || s.ranges.size()==max_ranges)throw std::invalid_argument("invalid asynchronous upload");
    if(bytes>s.options.backend.geometry.channel_bytes())throw std::invalid_argument("range exceeds logical media");
    void* p=nullptr;
    try {
        if(!s.reads) {
            ck(cudaMalloc(&p,bytes));
            ck(cudaMemcpy(p,source,bytes,cudaMemcpyHostToDevice));
        }
        const auto logical=s.reserve_payload(source,bytes,false,&p);
        s.allocations.push_back(p);
        s.ranges.push_back({reinterpret_cast<std::uint64_t>(p),bytes,logical});
    }catch(...){if(p)cudaFree(p);s.registration_error();throw;}
    return p;
}
void AsyncRuntime::prepare(const std::vector<AsyncLaunchShape>& shapes,AsyncProtocolInfo protocol) {
    auto& s=*impl_;s.current();
    if(protocol.version!=async_abi_version || protocol.common_version!=data_abi_version ||
       protocol.mailbox_bytes!=sizeof(AsyncMailbox) || protocol.view_bytes!=sizeof(AsyncDeviceView) ||
       (s.reads && !(protocol.capabilities&mapped_payload_capability)))
        throw std::invalid_argument("incompatible asynchronous protocol version, layout or capabilities");
    if(s.prepared || s.poisoned || s.ranges.empty() || shapes.empty() || shapes.size()>256)throw std::invalid_argument("invalid asynchronous preparation");
    cudaDeviceProp prop{};ck(cudaGetDeviceProperties(&prop,s.ordinal));
    std::uint64_t total=0;
    for(const auto shape:shapes) {
        if(!shape.blocks || !shape.threads || shape.threads>static_cast<unsigned>(prop.maxThreadsPerBlock))throw std::invalid_argument("invalid asynchronous launch shape");
        total+=std::uint64_t{shape.blocks}*shape.threads;
        if(total+(s.media_ranges.empty()?0:1)>max_async_producers)throw std::invalid_argument("asynchronous producer bound exceeded");
    }
    std::uint64_t* epoch=nullptr;
    try {
        s.owners.resize(total);s.admitted_at.resize(total);s.pending.resize(total);s.dispatches.resize(total);
        s.launch_inflight.resize(shapes.size());
        s.deliveries.resize(total);
        if(s.reads) {
            const auto slots=static_cast<std::uint32_t>(std::min<std::uint64_t>(s.options.result_slots?s.options.result_slots:total,total));
            s.generations.resize(slots);s.free_slots.reserve(slots);
            for(auto slot=slots;slot;--slot)s.free_slots.push_back(slot-1);
            ck(cudaHostAlloc(reinterpret_cast<void**>(&s.host_pool),static_cast<std::size_t>(slots)*max_read_bytes,cudaHostAllocMapped));
            ck(cudaHostGetDevicePointer(reinterpret_cast<void**>(&s.device_pool),s.host_pool,0));
        }
        ck(cudaHostAlloc(reinterpret_cast<void**>(&s.host),total*sizeof(AsyncMailbox),cudaHostAllocMapped));
        for(std::size_t i=0;i<total;++i) {
            auto& m=*new(s.host+i)AsyncMailbox{};
            m.mailbox_bytes=sizeof(AsyncMailbox);m.pool_count=static_cast<unsigned>(s.generations.size());m.pool=s.device_pool;
        }
        ck(cudaHostGetDevicePointer(reinterpret_cast<void**>(&s.device),s.host,0));
        ck(cudaMalloc(reinterpret_cast<void**>(&s.device_ranges),s.ranges.size()*sizeof(Range)));
        ck(cudaMemcpy(s.device_ranges,s.ranges.data(),s.ranges.size()*sizeof(Range),cudaMemcpyHostToDevice));
        ck(cudaMalloc(reinterpret_cast<void**>(&epoch),sizeof(std::uint64_t)));
        read_epoch<<<1,1>>>(epoch);ck(cudaGetLastError());std::uint64_t gpu=0;
        ck(cudaMemcpy(&gpu,epoch,sizeof(gpu),cudaMemcpyDeviceToHost));ck(cudaFree(epoch));epoch=nullptr;
        s.wall_epoch=wall_ns();
        const auto sources=static_cast<unsigned>(total)+(s.media_ranges.empty()?0u:1u);
        s.order=std::make_unique<AsyncOrder>(sources,gpu,s.backend.now_ps(),s.options.time_scale);
        s.stats.gpu_epoch_ns=gpu;s.stats.model_epoch_ps=s.backend.now_ps();
        s.launches.resize(shapes.size());unsigned base=0;
        for(unsigned i=0;i<shapes.size();++i) {
            auto& l=s.launches[i];const auto shape=shapes[i];
            l.view={s.device+base,s.device_ranges,s.session,std::uint64_t{i}+1,s.options.timeout_ns,
                    static_cast<unsigned>(s.ranges.size()),shape.blocks,shape.threads,base,async_abi_version,s.reads?mapped_payload_capability:0u};
            ck(cudaEventCreateWithFlags(&l.event,cudaEventDisableTiming));
            for(unsigned j=0;j<shape.blocks*shape.threads;++j)s.owners[base+j]=i;
            base+=shape.blocks*shape.threads;
        }
        s.backend.begin_stream(total+(s.media_ranges.empty()?0:1));s.prepared=true;
    }catch(...){if(epoch)cudaFree(epoch);s.fail(Status::BackendError);throw;}
}
void AsyncRuntime::launch(std::uint32_t index,const void* kernel,const std::vector<void*>& args,cudaStream_t stream) {
    auto& s=*impl_;s.current();
    if(!s.prepared || s.live || s.served || s.poisoned || index>=s.launches.size() || !kernel || args.size()>64)
        throw std::invalid_argument("invalid asynchronous launch");
    auto& l=s.launches[index];if(l.launched)throw std::invalid_argument("launch identity already used");
    cudaStreamCaptureStatus capture{};ck(cudaStreamIsCapturing(stream,&capture));
    if(capture!=cudaStreamCaptureStatusNone)throw std::invalid_argument("asynchronous service cannot participate in graph capture");
    std::vector<void*> actual{&l.view};actual.insert(actual.end(),args.begin(),args.end());
    try {
        ck(cudaLaunchKernel(kernel,dim3(l.view.blocks),dim3(l.view.threads),actual.data(),0,stream));
        l.launched=true;l.stream=stream;ck(cudaEventRecord(l.event,stream));
    }catch(...){s.fail(Status::BackendError);if(l.launched)cudaStreamSynchronize(stream);throw;}
}
Status AsyncRuntime::serve() {
    auto& s=*impl_;s.current();
    if(!s.prepared || s.live || s.served || s.poisoned)throw std::runtime_error("invalid asynchronous service state");
    for(const auto& l:s.launches)if(!l.launched)throw std::runtime_error("launch all prepared kernels before service");
    s.served=true;Status status=Status::Ok;const auto start=wall_ns();
    try {
        for(;;) {
            if(wall_ns()-start>=s.options.service_timeout_ns){status=Status::Timeout;break;}
            status=s.poll();if(status!=Status::Ok)break;
            bool all=true;
            for(auto& l:s.launches) {
                if(!l.finished) {
                    const auto q=cudaEventQuery(l.event);
                    if(q==cudaSuccess) {
                        l.finished=true;
                        for(unsigned n=0;n<l.view.blocks*l.view.threads;++n) {
                            const auto i=l.view.producer_base+n;const auto state=s.order->slot(i);
                            if(const auto t=acquire(s.host[i].terminal)) {
                                status=t<=static_cast<unsigned>(Status::ProtocolError)?static_cast<Status>(t):Status::ProtocolError;break;
                            }
                            if(s.finish_producer(i)!=Status::Ok || state.state!=AsyncOrder::State::Parked || acquire(s.host[i].want_sequence)!=state.ticket ||
                               acquire(s.host[i].request_sequence)!=state.ticket || acquire(s.host[i].done_sequence)!=state.ticket) {
                                status=Status::ProtocolError;break;
                            }
                        }
                    }
                    else if(q!=cudaErrorNotReady)ck(q);
                }
                all=all && l.finished;
            }
            if(status!=Status::Ok)break;
            if(all) {
                // Completion events acquire final device publications. Recheck
                // for a producer that exited with an unpublished or unserved request.
                status=s.poll();if(status!=Status::Ok)break;
                if(!s.order->idle()){status=Status::ProtocolError;break;}
                while(s.backend.advance_before(UINT64_MAX)){}
                s.backend.end_stream();s.backend.finish();break;
            }
            std::this_thread::yield();
        }
    }catch(const std::invalid_argument&){status=Status::ProtocolError;}
     catch(...){status=Status::BackendError;}
    if(status!=Status::Ok)s.fail(status);
    for(auto& l:s.launches)if(cudaEventSynchronize(l.event)!=cudaSuccess){status=Status::BackendError;s.fail(status);}
    if(status!=Status::Ok){s.stop_launched();s.abort_data();}
    return status;
}
void AsyncRuntime::start_live(std::uint32_t producers,std::uint32_t limit,AsyncProtocolInfo protocol) {
    if(!limit || limit>256)throw std::invalid_argument("invalid live launch bound");
    prepare({{producers,1}},protocol);
    auto& s=*impl_;
    try {
        ck(cudaEventDestroy(s.launches[0].event));s.launches[0].event=nullptr;
        s.launches.clear();s.launches.resize(limit);s.launch_inflight.assign(limit,0);
        std::fill(s.owners.begin(),s.owners.end(),UINT32_MAX);
        for(auto& l:s.launches)ck(cudaEventCreateWithFlags(&l.event,cudaEventDisableTiming));
        s.live=true;
    }catch(...){s.fail(Status::BackendError);throw;}
}
std::uint64_t AsyncRuntime::launch_live(AsyncLaunchShape shape,const void* kernel,const std::vector<void*>& args,cudaStream_t stream,std::size_t shared_bytes) {
    return launch_live_impl(shape,kernel,args,stream,shared_bytes,false);
}
std::uint64_t AsyncRuntime::launch_driver_live(AsyncLaunchShape shape,std::uintptr_t function,const std::vector<void*>& args,cudaStream_t stream) {
    return launch_live_impl(shape,reinterpret_cast<const void*>(function),args,stream,0,true);
}
std::uint64_t AsyncRuntime::launch_live_impl(AsyncLaunchShape shape,const void* kernel,const std::vector<void*>& args,
                                      cudaStream_t stream,std::size_t shared_bytes,bool driver) {
    auto& s=*impl_;s.current();
    if(!s.live || s.served || s.poisoned)throw std::runtime_error("live session unavailable");
    cudaDeviceProp prop{};ck(cudaGetDeviceProperties(&prop,s.ordinal));
    const auto count=std::uint64_t{shape.blocks}*shape.threads;
    if(!kernel || args.size()>64 || !shape.blocks || !shape.threads ||
       shape.threads>static_cast<unsigned>(prop.maxThreadsPerBlock) || count>s.owners.size() || shared_bytes>prop.sharedMemPerBlock)
        throw std::invalid_argument("invalid live launch shape/arguments");
    cudaStreamCaptureStatus capture{};ck(cudaStreamIsCapturing(stream,&capture));
    if(capture!=cudaStreamCaptureStatusNone)throw std::invalid_argument("live graph capture unsupported");
    std::size_t li=0;while(li<s.launches.size() && s.launches[li].launched)++li;
    if(li==s.launches.size())return 0;
    std::size_t run=0,base=0;
    for(std::size_t i=0;i<s.owners.size();++i) {
        run=s.owners[i]==UINT32_MAX?run+1:0;
        if(run==count){base=i+1-count;break;}
    }
    if(run!=count)return 0;
    if(s.next_launch==UINT64_MAX)throw std::overflow_error("live launch identity exhausted");
    auto& l=s.launches[li];l.finished=false;l.stream=stream;l.started_at=wall_ns();
    l.view={s.device+base,s.device_ranges,s.session,s.next_launch++,s.options.timeout_ns,
            static_cast<unsigned>(s.ranges.size()),shape.blocks,shape.threads,static_cast<unsigned>(base),async_abi_version,s.reads?mapped_payload_capability:0u};
    for(std::size_t i=base;i<base+count;++i)s.owners[i]=static_cast<unsigned>(li);
    std::vector<void*> actual{&l.view};actual.insert(actual.end(),args.begin(),args.end());
    try {
        if(driver) {
            const auto code=cuLaunchKernel(reinterpret_cast<CUfunction>(const_cast<void*>(kernel)),shape.blocks,1,1,shape.threads,1,1,
                static_cast<unsigned>(shared_bytes),reinterpret_cast<CUstream>(stream),actual.data(),nullptr);
            if(code!=CUDA_SUCCESS)throw std::runtime_error("asynchronous Driver launch failed: "+std::to_string(static_cast<int>(code)));
        }else ck(cudaLaunchKernel(kernel,dim3(shape.blocks),dim3(shape.threads),actual.data(),shared_bytes,stream));
        l.launched=true;ck(cudaEventRecord(l.event,stream));++s.stats.launches_submitted;
    }catch(...){s.fail(Status::BackendError);if(l.launched)cudaStreamSynchronize(stream);throw;}
    return l.view.launch;
}
std::optional<AsyncPayloadKey> AsyncRuntime::live_read_key(std::uint64_t launch,std::uint32_t producer,
                                                          std::uint64_t ticket) const {
    auto& s=*impl_;s.current();
    if(!s.live || !s.reads || producer>=s.deliveries.size())return {};
    const auto& d=s.deliveries[producer];
    if(!d.claimed || !d.admitted || d.write || d.key.launch!=launch || d.key.ticket!=ticket)return {};
    return d.key;
}
AsyncRuntime::CancelRead AsyncRuntime::cancel_live_read(const AsyncPayloadKey& key) {
    auto& s=*impl_;s.current();
    if(!key.ticket || !s.live || !s.reads || key.producer>=s.deliveries.size())return CancelRead::Unknown;
    auto& d=s.deliveries[key.producer];
    if(same_payload(d.last_cancel,key))return CancelRead::AlreadyCancelled;
    if(same_payload(d.last_published,key))return CancelRead::TooLate;
    if(!d.admitted || !d.claimed || d.write || !same_payload(d.key,key))return CancelRead::Unknown;
    // Owner operations serialize with publish(), which releases done_sequence
    // before another public owner call can observe this delivery.
    if(d.published)return CancelRead::TooLate;
    d.cancelled=true;d.last_cancel=key;
    return CancelRead::Accepted;
}
Status AsyncRuntime::poll_live() {
    auto& s=*impl_;s.current();
    if(!s.live || s.served || s.poisoned)throw std::runtime_error("live polling unavailable");
    Status status=Status::Ok;
    try {
        status=s.poll();
        if(status==Status::Ok)for(auto& l:s.launches)if(l.launched) {
            const auto q=cudaEventQuery(l.event);
            if(q==cudaErrorNotReady) {
                if(wall_ns()-l.started_at>=s.options.service_timeout_ns){status=Status::Timeout;break;}
                continue;
            }
            ck(q);
            for(unsigned j=0;j<l.view.blocks*l.view.threads;++j) {
                const auto i=l.view.producer_base+j;const auto& state=s.order->slot(i);const auto& m=s.host[i];
                if(const auto t=acquire(m.terminal)){status=t<=5?static_cast<Status>(t):Status::ProtocolError;break;}
                if(s.finish_producer(i)!=Status::Ok || state.state!=AsyncOrder::State::Parked || acquire(m.want_sequence)!=state.ticket ||
                   acquire(m.request_sequence)!=state.ticket || acquire(m.done_sequence)!=state.ticket) {
                    status=Status::ProtocolError;break;
                }
            }
            if(status!=Status::Ok)break;
            // The completion event proves the last response was consumed and no
            // old device instruction can access these slots after reclamation.
            for(unsigned j=0;j<l.view.blocks*l.view.threads;++j)s.owners[l.view.producer_base+j]=UINT32_MAX;
            l.finished=true;l.launched=false;++s.stats.launches_completed;
        }
    }catch(const std::invalid_argument&){status=Status::ProtocolError;}
     catch(...){status=Status::BackendError;}
    if(status!=Status::Ok){s.fail(status);s.stop_launched();s.abort_data();}
    return status;
}
bool AsyncRuntime::live_idle() const {
    const auto& s=*impl_;s.current();
    if(!s.live || s.poisoned)return false;
    for(const auto& l:s.launches)if(l.launched)return false;
    return s.order->idle();
}
void AsyncRuntime::finish_live() {
    auto& s=*impl_;s.current();
    if(s.served || !live_idle())throw std::runtime_error("finish requires idle live session");
    try {while(s.backend.advance_before(UINT64_MAX)){}s.backend.end_stream();s.backend.finish();s.served=true;}
    catch(...){s.fail(Status::BackendError);throw;}
}
AsyncRuntimeStats AsyncRuntime::statistics() const {auto r=impl_->stats;r.backend=impl_->backend.statistics();r.model_now_ps=impl_->backend.now_ps();return r;}
std::vector<AsyncServiceTrace> AsyncRuntime::audit() const {return {impl_->traces.begin(),impl_->traces.end()};}
std::vector<AsyncServiceTrace> AsyncRuntime::take_audit() {
    auto& s=*impl_;s.current();
    std::vector<AsyncServiceTrace> result(s.traces.begin(),s.traces.end());s.traces.clear();return result;
}
bool AsyncRuntime::drained() const {return impl_->served && !impl_->poisoned && impl_->order->idle() && impl_->backend.drained();}
}
