#pragma once
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include <cuda_runtime_api.h>

namespace hbflab {

struct SsdGpuTicket {
    std::uint64_t pool, generation;
    std::size_t slot;
};
struct SsdGpuResult {
    SsdGpuTicket ticket;
    const std::uint8_t* device_bytes;
    std::size_t size;
};
enum class SsdGpuDelivery { ReadUnavailable, SlotBusy, ResultAlreadyTaken, Uploaded };
struct SsdGpuUpload {
    hbf_eventlab::data::ReadTicketState state;
    std::optional<SsdGpuResult> lease;
    SsdGpuDelivery delivery;
};

// Single session owner, current CUDA device. The session already uses reads
// as its data port. Both must outlive the pool. Caller streams are explicit
// kernel-boundary streams and remain valid until their leases are retired.
class SsdGpuTransfers {
public:
    SsdGpuTransfers(hbf_eventlab::SimulationSession&, hbf_eventlab::data::ReadLifecycle&,
                    std::size_t slot_count, const std::filesystem::path& audit);
    ~SsdGpuTransfers();
    SsdGpuTransfers(const SsdGpuTransfers&) = delete;
    SsdGpuTransfers& operator=(const SsdGpuTransfers&) = delete;

    // The source belongs to the producer through return. Success means the
    // entire immutable page has crossed D2H. Pool pressure performs no DMA.
    std::optional<SsdGpuTicket> try_capture(hbf_eventlab::GlobalRequest, const std::uint8_t* device_page,
                                            cudaStream_t producer);
    // Backpressure retains the same capture for retry. Other dispositions
    // retire the capture. Registration is through the regular Host API.
    hbf_eventlab::InputAdmission try_submit(SsdGpuTicket);
    void discard_capture(SsdGpuTicket);

    // The port's terminal error/await state is preserved. A successful lease
    // owns the read result and orders consumer after its H2D copy. The caller
    // queues its final GPU use on that stream, then calls finish.
    SsdGpuUpload try_upload(hbf_eventlab::GlobalRequestId, cudaStream_t consumer);
    void finish(SsdGpuTicket);
    std::size_t poll(); // reap acknowledged uses whose GPU event has completed
    void drain();       // final kernel boundary, includes uses without an explicit finish
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace hbflab
