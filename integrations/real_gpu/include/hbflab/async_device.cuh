#pragma once
#include "hbflab/async_protocol.hpp"
#include "hbflab/device.cuh"
#include <type_traits>
namespace hbflab {
class AsyncDeviceClient {
    AsyncDeviceView view_;
    __device__ unsigned local() const { return blockIdx.x*blockDim.x+threadIdx.x; }
    __device__ bool physical() const { return view_.capabilities==mapped_payload_capability; }
    __device__ AsyncMailbox& mailbox() const { return view_.mailboxes[local()]; }
    __device__ Status fail(AsyncMailbox& m,Status status,AsyncAccessTrace* trace=nullptr) const {
        if(trace){trace->access.status=status;trace->access.resumed_ns=gpu_now_ns();}
        release(m.terminal,static_cast<unsigned>(status));
        return status;
    }
    __device__ Status health(AsyncMailbox& m,std::uint64_t start) const {
        if(const auto terminal=acquire(m.terminal))return static_cast<Status>(terminal);
        return gpu_now_ns()-start>=view_.timeout_ns?Status::Timeout:Status::Ok;
    }
    __device__ Status wait(AsyncMailbox& m,std::uint64_t& word,std::uint64_t ticket,std::uint64_t start) const {
        while(acquire(word)!=ticket) {
            const auto s=health(m,start);if(s!=Status::Ok)return s;
            __nanosleep(128);
        }
        return health(m,start);
    }
    __device__ bool compatible() const {
        return view_.version==async_abi_version && view_.mailboxes && view_.ranges && view_.session && view_.launch &&
            view_.range_count && view_.range_count<=max_ranges && view_.timeout_ns &&
            view_.capabilities<=mapped_payload_capability && gridDim.x==view_.blocks && gridDim.y==1 && gridDim.z==1 &&
            blockDim.x==view_.threads && blockDim.y==1 && blockDim.z==1;
    }
    __device__ Status submit(const void* address_ptr,unsigned bytes,unsigned alignment,AsyncOperation op,const void* input,
                             AsyncPayloadKey& key,AsyncAccessTrace& t) {
        if(!compatible())return Status::Unsupported;
        auto& m=mailbox();
        if(m.version!=async_abi_version || m.common_version!=data_abi_version || m.mailbox_bytes!=sizeof(AsyncMailbox) ||
           (physical() && (!m.pool_count || !m.pool)))return fail(m,Status::ProtocolError,&t);
        if(op==AsyncOperation::WritePage && (!physical() || !input))return fail(m,Status::Unsupported,&t);
        const auto address=reinterpret_cast<std::uint64_t>(address_ptr);
        t={};t.wanted_ns=gpu_now_ns();t.address=address;t.bytes=bytes;
        Span span{};bool valid=false;
        if(address_ptr && bytes && bytes<=max_read_bytes && alignment && address%alignment==0) {
            for(unsigned i=0;i<view_.range_count;++i) {
                const auto r=view_.ranges[i];
                if(address>=r.gpu_base && bytes<=r.bytes && address-r.gpu_base<=r.bytes-bytes) {
                    if(op==AsyncOperation::WritePage && (r.logical_base+address-r.gpu_base)%max_read_bytes)break;
                    span={address,bytes,i};valid=true;break;
                }
            }
        }
        if(!valid)return fail(m,Status::InvalidRange,&t);
        const auto last=acquire(m.want_sequence);
        if(last==UINT64_MAX || acquire(m.done_sequence)!=last || (physical() && last && m.consumed.ticket!=last && acquire(m.fenced_sequence)!=last))
            return fail(m,Status::ProtocolError,&t);
        const auto ticket=last+1;
        t.session=view_.session;t.launch=view_.launch;t.ticket=ticket;t.producer=view_.producer_base+local();
        release(m.want_sequence,ticket);
        auto status=wait(m,m.grant_sequence,ticket,t.wanted_ns);
        if(status!=Status::Ok)return fail(m,status,&t);
        t.granted_ns=gpu_now_ns();t.floor_ns=m.floor_ns;
        key={view_.session,view_.launch,ticket,0,t.producer,UINT32_MAX,0,bytes};
        if(physical()) {
            const auto grant=m.grant;
            key.generation=grant.generation;key.slot=grant.slot;
            auto check=key;check.bytes=max_read_bytes;
            if(!same_payload(grant,check) || !grant.generation || grant.slot>=m.pool_count)
                return fail(m,Status::ProtocolError,&t);
            t.result_slot=key.slot;t.result_generation=key.generation;
        }
        while(gpu_now_ns()<t.floor_ns) {
            status=health(m,t.wanted_ns);if(status!=Status::Ok)return fail(m,status,&t);__nanosleep(128);
        }
        AsyncRequest r{};r.session=view_.session;r.launch=view_.launch;r.operation=op;r.payload=key;
        r.read.ticket=ticket;r.read.producer=t.producer;r.read.arrival_ns=gpu_now_ns();r.read.span_count=1;r.read.spans[0]=span;
        t.access.arrival_ns=r.read.arrival_ns;
        if(op==AsyncOperation::WritePage) {
            const auto* from=static_cast<const unsigned char*>(input);
            volatile unsigned char* to=m.pool+static_cast<std::size_t>(key.slot)*max_read_bytes;
            for(unsigned i=0;i<bytes;++i)to[i]=from[i];
        }
        m.request=r;release(m.request_sequence,ticket);
        return Status::Ok;
    }
    __device__ Status ready(const AsyncPayloadKey& key,AsyncAccessTrace& t) {
        auto& m=mailbox();
        auto status=wait(m,m.done_sequence,key.ticket,t.wanted_ns);if(status!=Status::Ok)return fail(m,status,&t);
        t.access.completion_seen_ns=gpu_now_ns();const auto c=m.completion;
        if(c.version!=data_abi_version || c.ticket!=key.ticket || (physical() && !same_payload(m.returned,key)))
            return fail(m,Status::ProtocolError,&t);
        if(c.status==Status::Cancelled && physical()) {
            // Confirm visibility of the terminal notice without reading any
            // payload; other producers and the kernel remain usable.
            const auto ack=acknowledge(key,nullptr);
            return ack==Status::Ok ? Status::Cancelled : ack;
        }
        if(c.status!=Status::Ok)return fail(m,c.status,&t);
        t.access.modeled_ps=c.modeled_ps;t.access.delay_ns=c.delay_ns;
        while(gpu_now_ns()-t.access.arrival_ns<c.delay_ns) {
            status=health(m,t.wanted_ns);if(status!=Status::Ok)return fail(m,status,&t);__nanosleep(128);
        }
        t.access.status=Status::Ok;
        return Status::Ok;
    }
    __device__ bool valid_result(const AsyncPayloadKey& key) const {
        auto& m=mailbox();
        return key.session==view_.session && key.launch==view_.launch && key.producer==view_.producer_base+local() &&
            key.generation && key.ticket && key.slot<m.pool_count && key.bytes && key.bytes<=max_read_bytes &&
            key.offset<=max_read_bytes-key.bytes && acquire(m.done_sequence)==key.ticket &&
            m.consumed.ticket!=key.ticket && same_payload(key,m.returned);
    }
    __device__ Status acknowledge(const AsyncPayloadKey& key,AsyncAccessTrace* trace) {
        auto& m=mailbox();
        if(physical()) {
            if(!valid_result(key))return fail(m,Status::ProtocolError,trace);
            const auto serial=acquire(m.consumed_sequence);
            if(serial==UINT64_MAX)return fail(m,Status::ProtocolError,trace);
            m.consumed=key;release(m.consumed_sequence,serial+1);
        }
        if(trace){trace->access.status=Status::Ok;trace->access.resumed_ns=gpu_now_ns();}
        return Status::Ok;
    }
    __device__ Status begin(const void* source,unsigned bytes,unsigned alignment,AsyncReadLease& lease,AsyncAccessTrace* trace) {
        AsyncAccessTrace t{};AsyncPayloadKey key{};
        auto status=submit(source,bytes,alignment,AsyncOperation::Read,nullptr,key,t);
        if(status==Status::Ok)status=ready(key,t);
        t.access.status=status;if(trace)*trace=t;
        if(status!=Status::Ok)return status;
        lease={key,physical()?mailbox().pool+static_cast<std::size_t>(key.slot)*max_read_bytes:
                              static_cast<const unsigned char*>(source),trace};
        return Status::Ok;
    }
public:
    __device__ explicit AsyncDeviceClient(AsyncDeviceView v):view_(v){}
    // Split data-capable submission from claim when a producer has work to do
    // between offering the request and claiming its mapped result.
    __device__ Status offer_mapped_read(const void* source,unsigned bytes,AsyncPayloadKey& key,AsyncAccessTrace& trace) {
        if(!physical())return Status::Unsupported;
        return submit(source,bytes,1,AsyncOperation::Read,nullptr,key,trace);
    }
    __device__ Status claim_mapped_read(const AsyncPayloadKey& key,AsyncReadLease& lease,AsyncAccessTrace& trace) {
        if(!physical() || !compatible())return Status::Unsupported;
        if(key.session!=view_.session || key.launch!=view_.launch || key.producer!=view_.producer_base+local() ||
           key.ticket!=trace.ticket || !key.generation || !key.bytes || key.slot>=mailbox().pool_count)
            return fail(mailbox(),Status::ProtocolError,&trace);
        auto status=ready(key,trace);
        if(status==Status::Ok) {
            if(!valid_result(key))return fail(mailbox(),Status::ProtocolError,&trace);
            lease={key,mailbox().pool+static_cast<std::size_t>(key.slot)*max_read_bytes,&trace};
        }
        return status;
    }
    __device__ Status begin_read(const void* source,unsigned bytes,AsyncReadLease& lease,AsyncAccessTrace* trace=nullptr) {
        return begin(source,bytes,1,lease,trace);
    }
    __device__ Status consume_read(AsyncReadLease& lease,void* output) {
        if(!compatible())return Status::Unsupported;
        auto& m=mailbox();
        if(!output || !lease.data || (physical() && (!valid_result(lease.key) ||
           lease.data!=m.pool+static_cast<std::size_t>(lease.key.slot)*max_read_bytes+lease.key.offset)))
            return fail(m,Status::ProtocolError,lease.trace);
        const volatile unsigned char* from=lease.data;auto* to=static_cast<unsigned char*>(output);
        for(unsigned i=0;i<lease.key.bytes;++i)to[i]=from[i];
        auto s=acknowledge(lease.key,lease.trace);lease.data=nullptr;return s;
    }
    __device__ Status read_span(const void* source,void* output,unsigned bytes,AsyncAccessTrace* trace=nullptr) {
        if(!output)return compatible()?fail(mailbox(),Status::InvalidRange,trace):Status::Unsupported;
        AsyncReadLease lease{};auto s=begin_read(source,bytes,lease,trace);
        return s==Status::Ok?consume_read(lease,output):s;
    }
    template<class T> __device__ Status load(const T* source,T& output,AsyncAccessTrace* trace=nullptr) {
        static_assert(std::is_trivially_copyable<T>::value && (sizeof(T)==1 || sizeof(T)==2 || sizeof(T)==4 || sizeof(T)==8 || sizeof(T)==16));
        AsyncReadLease lease{};auto s=begin(source,sizeof(T),alignof(T),lease,trace);
        return s==Status::Ok?consume_read(lease,&output):s;
    }
    __device__ Status gate_load(const void* source,unsigned bytes,unsigned alignment) {
        if(!compatible())return Status::Unsupported;
        if(physical())return fail(mailbox(),Status::Unsupported);
        AsyncReadLease lease{};return begin(source,bytes,alignment,lease,nullptr);
    }
    __device__ Status begin_write_page(const void* address,const void* input,AsyncWriteTicket& ticket,AsyncAccessTrace* trace=nullptr) {
        AsyncAccessTrace t{};AsyncPayloadKey key{};
        auto s=submit(address,max_read_bytes,1,AsyncOperation::WritePage,input,key,t);
        if(s==Status::Ok) {
            auto& m=mailbox();s=wait(m,m.captured_sequence,key.ticket,t.wanted_ns);
            if(s!=Status::Ok)fail(m,s,&t);
        }
        t.access.status=s;if(trace)*trace=t;
        if(s==Status::Ok)ticket={key,trace,t.wanted_ns,t.access.arrival_ns};
        return s;
    }
    __device__ Status finish_write(AsyncWriteTicket& ticket) {
        if(!compatible())return Status::Unsupported;
        auto& m=mailbox();const auto& key=ticket.key;
        if(!physical() || !key.ticket || key.producer!=view_.producer_base+local() || key.session!=view_.session ||
           key.launch!=view_.launch || acquire(m.captured_sequence)!=key.ticket || !same_payload(key,m.request.payload))
            return fail(m,Status::ProtocolError,ticket.trace);
        AsyncAccessTrace t{};if(ticket.trace)t=*ticket.trace;
        t.wanted_ns=ticket.wanted_ns;t.access.arrival_ns=ticket.arrival_ns;
        auto s=ready(key,t);if(ticket.trace)*ticket.trace=t;
        return s==Status::Ok?acknowledge(key,ticket.trace):s;
    }
    template<class T> __device__ Status warp_load_contiguous(const T* source,T& output,unsigned mask,AsyncAccessTrace* trace=nullptr) {
        static_assert(std::is_trivially_copyable<T>::value && (sizeof(T)==1 || sizeof(T)==2 || sizeof(T)==4 || sizeof(T)==8 || sizeof(T)==16));
        const unsigned lane=threadIdx.x&31;if(!mask || !(mask&(1u<<lane)))return Status::Unsupported;
        const unsigned leader=__ffs(mask)-1,rank=__popc(mask&((1u<<lane)-1));
        const auto address=reinterpret_cast<unsigned long long>(source);
        const auto base=__shfl_sync(mask,address,leader);
        const unsigned bytes=__popc(mask)*sizeof(T);
        const bool valid=base && base<=~0ull-bytes && address==base+rank*sizeof(T) && address%alignof(T)==0;
        const bool all_valid=__all_sync(mask,valid);
        AsyncReadLease lease{};Status status=Status::Unsupported;
        if(lane==leader)status=begin(all_valid?reinterpret_cast<const void*>(base):nullptr,bytes,alignof(T),lease,trace);
        status=static_cast<Status>(__shfl_sync(mask,static_cast<unsigned>(status),leader));
        if(status!=Status::Ok)return status;
        const auto result=__shfl_sync(mask,reinterpret_cast<unsigned long long>(lease.data),leader);
        const auto* from=reinterpret_cast<const volatile unsigned char*>(result)+rank*sizeof(T);
        auto* to=reinterpret_cast<unsigned char*>(&output);
        for(unsigned i=0;i<sizeof(T);++i)to[i]=from[i];
        __syncwarp(mask);
        if(lane==leader)status=acknowledge(lease.key,trace);
        return static_cast<Status>(__shfl_sync(mask,static_cast<unsigned>(status),leader));
    }
};
}
