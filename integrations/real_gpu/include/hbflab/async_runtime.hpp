#pragma once
#include "hbflab/backend.hpp"
#include "hbflab/async_protocol.hpp"
#include <cuda_runtime_api.h>
#include <memory>
#include <optional>
namespace hbflab {
struct AsyncLaunchShape {std::uint32_t blocks=1,threads=1;};
struct AsyncRuntimeOptions {
    BackendOptions backend{};
    std::uint32_t time_scale=1;
    std::uint64_t timeout_ns=500000000;
    std::uint64_t service_timeout_ns=10000000000ull;
    std::size_t audit_limit=4096;
    std::uint32_t result_slots=0; // Zero selects one physical page per producer.
    // Minimum host wall time from a successful physical read becoming ready to GPU publication.
    std::uint64_t read_delivery_delay_ns=0;
    // Called on the owner after a real input enters the single model. Kept
    // separate from successful publication so failed/cancelled offers can replay.
    std::function<void(const AsyncPayloadKey&,std::uint64_t,std::uint64_t,const TimedRead&)> on_read_admitted;
    std::function<void(const AsyncPayloadKey&,std::uint64_t,bool)> on_result_reclaimed;
    std::function<void(const AsyncPayloadKey&,std::uint64_t)> on_result_leased;
};
struct AsyncServiceTrace {
    std::uint64_t launch=0,ticket=0,arrival_ns=0,arrival_ps=0,end_ps=0;
    std::uint32_t producer=0,sectors=0;
    std::uint64_t dispatch=0,grant_floor_ns=0;
    std::uint64_t first_address=0;
    std::uint32_t first_bytes=0,span_count=0;
    std::uint32_t result_slot=UINT32_MAX;
    std::uint64_t result_generation=0,admitted_ps=0,data_ready_wall_ns=0,published_wall_ns=0,backend_lateness_ns=0;
    bool write=false;
    // Host steady clock immediately after backend submission, for physical requests.
    std::uint64_t admitted_wall_ns=0;
};
struct AsyncRuntimeStats {
    std::uint64_t grants=0,submitted=0,completed=0,audit_dropped=0;
    std::uint64_t launches_submitted=0,launches_completed=0;
    std::uint64_t gpu_epoch_ns=0,model_epoch_ps=0,model_now_ps=0;
    std::size_t peak_inflight=0;
    std::size_t peak_active_launches=0;
    BackendStats backend{};
    std::uint64_t media_submitted=0,media_completed=0;
    std::size_t peak_gpu_during_media=0;
    std::uint64_t result_leases=0,result_acks=0,fence_reclaims=0,duplicate_acks=0;
    std::size_t active_results=0,peak_results=0;
    std::uint64_t captured_writes=0,committed_writes=0;
    std::uint64_t cancelled_reads=0,cancelled_acks=0;
};
struct AsyncMediaTrace {
    std::uint64_t ticket=0,dispatch=0,arrival_ns=0,arrival_ps=0,end_ps=0,floor_ns=0,logical=0;
    std::uint32_t producer=0,bytes=0,replayed_pages=0;
    bool write=false;
    std::uint64_t ready_wall_ns=0,completion_wall_ns=0,resumed_wall_ns=0,delay_ns=0;
};
// One owner host thread/context; multiple GPU streams/kernels/CTAs.
// Batch sessions predeclare all launches; live sessions reuse bounded slots.
// Both keep registered ranges frozen until completion.
class AsyncRuntime {
public:
    explicit AsyncRuntime(AsyncRuntimeOptions={});
    AsyncRuntime(AsyncRuntimeOptions,hbf_eventlab::data::ReadLifecycle&);
    ~AsyncRuntime();
    AsyncRuntime(const AsyncRuntime&)=delete;
    AsyncRuntime& operator=(const AsyncRuntime&)=delete;
    const void* upload(const void* source,std::size_t bytes);
    // Borrow immutable framework memory until the session has finished.
    void register_readonly(const void* source,std::size_t bytes);
    // Register a GPU address and explicitly initialize its logical SSD payload.
    void register_payload(const void* device_address,const void* initial_bytes,std::size_t bytes);
    std::uint64_t reserve_media(std::uint64_t bytes);
    ReadResult read_media(std::uint64_t logical,std::uint32_t bytes);
    WriteResult write_media(std::uint64_t logical,const std::array<std::uint64_t,64>&);
    std::vector<AsyncMediaTrace> take_media_audit();
    void abort();
    void prepare(const std::vector<AsyncLaunchShape>&, AsyncProtocolInfo = {});
    // Kernel first parameter MUST be AsyncDeviceView by value. args contains
    // pointers to the remaining arguments. Copies arguments before returning.
    // Each prepared index may be launched exactly once, on its chosen stream.
    void launch(std::uint32_t index,const void* kernel,const std::vector<void*>& args,cudaStream_t stream);
    Status serve();
    // Persistent alternative to prepare/launch/serve. The same owner pumps all
    // launches; unused slots cannot timestamp requests. Ranges stay frozen.
    void start_live(std::uint32_t producers,std::uint32_t launch_limit=16,AsyncProtocolInfo = {});
    // Returns 0 on bounded pool pressure; retry after poll_live(). Arguments are
    // copied by CUDA before return. The first kernel argument is AsyncDeviceView.
    std::uint64_t launch_live(AsyncLaunchShape,const void* kernel,const std::vector<void*>& args,
                              cudaStream_t stream,std::size_t shared_bytes=0);
    std::uint64_t launch_driver_live(AsyncLaunchShape,std::uintptr_t function,const std::vector<void*>& args,cudaStream_t);
    Status poll_live();
    // Owner-thread operations. The key identifies one admitted read and bounds
    // cancellation to its original session, launch, ticket and slot generation.
    enum class CancelRead { Accepted, AlreadyCancelled, TooLate, Unknown };
    std::optional<AsyncPayloadKey> live_read_key(std::uint64_t launch, std::uint32_t producer,
                                                 std::uint64_t ticket) const;
    CancelRead cancel_live_read(const AsyncPayloadKey&);
    bool live_idle() const;
    void finish_live();
    AsyncRuntimeStats statistics() const;
    std::vector<AsyncServiceTrace> audit() const;
    // Transfer completed audit records without resetting counters or epochs.
    std::vector<AsyncServiceTrace> take_audit();
    bool drained() const;
private:
    std::uint64_t launch_live_impl(AsyncLaunchShape,const void*,const std::vector<void*>&,cudaStream_t,std::size_t,bool);
    struct Impl;std::unique_ptr<Impl> impl_;
};
}
