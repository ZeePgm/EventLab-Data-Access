#pragma once

#include "hbf_eventlab/common/types.hpp"
#include "hbf_eventlab/data/byte_store.hpp"
#include "hbf_eventlab/data/ssd_store.hpp" // compatibility for existing clients of this header
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

namespace hbf_eventlab::data {

enum class PendingFailureOrigin { Write, StoreFailed, StoreClosed };

struct PendingFailure {
    PendingFailureOrigin origin;
    StoreStatus status;
    // Actual failing write or store's first failing job. Empty for a clean
    // close that prevented submission of a dirty page.
    std::optional<StoreCompletion> cause;
};

// One generation of one DLU. The model owner accepts fragments first, then
// flushes at a batch boundary. The event owner also polls outstanding work.
// All calls occur on the owner thread; the store must outlive this object.
class PendingPage {
public:
    // Reserve the extent, one working page and the reusable job/buffer for
    // every subsequent snapshot before handing this DLU to the model.
    static std::unique_ptr<PendingPage> try_open(ByteStore& store, StoreRegion region = StoreRegion::Pending);
    static std::unique_ptr<PendingPage> try_open(ByteStore& store, StoreRegion region, const StoreLane&);
    ~PendingPage();
    PendingPage(const PendingPage&) = delete;
    PendingPage& operator=(const PendingPage&) = delete;

    void accept_fragment(std::size_t slot, const std::uint8_t* bytes, std::size_t length);
    void flush();     // Nonblocking. Also consumes a completed write, if any.
    void wait_one();  // Wait for the current write, then flush accumulated fragments.
    void drain();     // Flush even a final, partial page and wait for its result.
    bool try_renew(StoreExtent& reserved_destination);

    const StoreExtent& extent() const noexcept { return extent_; }
    std::uint64_t received_mask() const noexcept { return received_; }
    std::uint64_t ready_mask() const noexcept { return ready_; }
    std::uint64_t in_flight_mask() const noexcept { return issued_mask_; }
    std::optional<StoreJob> in_flight_job() const noexcept { return job_; }
    const std::optional<PendingFailure>& failure() const noexcept { return failure_; }

private:
    PendingPage(ByteStore&, StoreExtent, StoreLane, std::shared_ptr<StoreWorkingPage>);
    void finish(const StoreCompletion&);
    void submit_dirty();

    ByteStore& store_;
    StoreExtent extent_;
    StoreLane lane_;
    std::shared_ptr<StoreWorkingPage> working_;
    std::uint64_t received_ = 0, ready_ = 0, issued_mask_ = 0;
    std::optional<StoreJob> job_;
    std::optional<PendingFailure> failure_;
};

} // namespace hbf_eventlab::data
