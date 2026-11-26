#pragma once
#include <cstddef>
#include <cstdint>

namespace hbf_eventlab::data {
// Optional correctness witness, invoked only on an actual NAND source read.
// All borrowed pointers expire when observe returns. The native event allows
// the owner to query completion without touching a live DMA destination.
struct ReadTransferObservation {
    std::uint64_t offset;
    std::size_t bytes, copied;
    const std::uint8_t* destination;
    const void* operation;
    void* completion_event;
    unsigned submit_error;
};
class ReadTransferProbe {
public:
    virtual ~ReadTransferProbe() = default;
    virtual void observe(ReadTransferObservation) noexcept = 0;
    // A diagnostic RAM read can fail after the observed prefix reaches the
    // real worker buffer. Existing observers continue the remainder normally.
    virtual bool fail_partial_ram_read() const noexcept { return false; }
};
}
