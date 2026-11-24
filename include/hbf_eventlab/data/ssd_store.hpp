#pragma once

#include "hbf_eventlab/data/direct_file.hpp"
#include "hbf_eventlab/data/resources.hpp"

#include <array>
#include <optional>
#include <stdexcept>

namespace hbf_eventlab::data {

enum class SsdRegion { InputRetention, Pending, Nand, Cache, Temporary };
enum class SsdFault { None, ShortRead, ShortWrite, Error };
enum class SsdStatus { Ok, Cancelled, ShortIo, Error };
class SsdStopped : public std::logic_error {
public:
    SsdStopped() : std::logic_error("SSD store is closed to new work") {}
};

struct SsdConfig {
    std::array<std::size_t, 5> region_pages{1, 1, 1, 1, 1};
    std::size_t jobs = 4, buffers = 4;
    bool paused = false;
    // Mutable assembly/read pages are independent of aligned in-flight DMA buffers.
    // Zero selects the same bound as buffers.
    std::size_t working_pages = 0;
};

struct SsdUsage {
    std::size_t extents = 0, jobs = 0, buffers = 0, working_pages = 0;
    std::size_t outstanding_jobs = 0; // queued or issued; jobs also includes unused reserved lanes
};
using SsdWorkingPage = std::array<std::uint8_t, AlignedPage::size_bytes>;

struct SsdJob {
    std::uint64_t session = 0, generation = 0;
    std::size_t slot = 0;
};

struct SsdCompletion {
    SsdJob job;
    SsdStatus status = SsdStatus::Ok;
    std::size_t expected_bytes = 0, actual_bytes = 0;
    int system_error = 0;
};

namespace detail {
struct SsdAllocation;
struct SsdReservation;
}

class SsdExtent {
public:
    SsdExtent() = default;
    SsdRegion region() const;
    ExtentId id() const;
    std::uint64_t offset() const;
    explicit operator bool() const noexcept { return bool(allocation_); }

private:
    friend class SsdStore;
    explicit SsdExtent(std::shared_ptr<const detail::SsdAllocation> allocation);
    std::shared_ptr<const detail::SsdAllocation> allocation_;
};

// Reserves one reusable job slot and one aligned page before a caller commits
// model state. Reaping each completion makes the lane available again.
class SsdLane {
public:
    SsdLane() = default;
    SsdLane(SsdLane&&) noexcept = default;
    SsdLane& operator=(SsdLane&&) noexcept = default;
    SsdLane(const SsdLane&) = delete;
    SsdLane& operator=(const SsdLane&) = delete;
    explicit operator bool() const noexcept { return bool(reservation_); }
    // Sharing grants use of the same one-at-a-time job and buffer. A busy
    // lane returns backpressure, including to another holder of this lease.
    SsdLane share() const { return SsdLane(reservation_); }
    std::uint64_t session() const noexcept;

private:
    friend class SsdStore;
    explicit SsdLane(std::shared_ptr<const detail::SsdReservation> reservation);
    std::shared_ptr<const detail::SsdReservation> reservation_;
};

class SsdStore {
public:
    SsdStore(const std::filesystem::path& exclusive_file, const SsdConfig& config);
    ~SsdStore();
    SsdStore(const SsdStore&) = delete;
    SsdStore& operator=(const SsdStore&) = delete;

    std::optional<SsdExtent> allocate(SsdRegion region);
    // Transfer two exclusively held allocations to new generations without
    // exposing their reserved slots to another allocator. Busy references
    // include issued physical I/O and consumers of a published result.
    bool try_renew_pair(SsdExtent&, SsdExtent&);
    bool try_renew(SsdExtent&);
    std::optional<SsdLane> try_reserve_lane();
    std::shared_ptr<SsdWorkingPage> try_working_page();
    std::optional<SsdJob> try_write(const SsdExtent&, const std::uint8_t*,
        std::size_t bytes = 4096, std::size_t extent_offset = 0, SsdFault = SsdFault::None);
    std::optional<SsdJob> try_write(const SsdLane&, const SsdExtent&, const std::uint8_t*,
        std::size_t bytes = 4096, std::size_t extent_offset = 0, SsdFault = SsdFault::None);
    std::optional<SsdJob> try_read(const SsdExtent&, std::size_t bytes = 4096,
        std::size_t extent_offset = 0, SsdFault = SsdFault::None);
    std::optional<SsdJob> try_read(const SsdLane&, const SsdExtent&, std::size_t bytes = 4096,
        std::size_t extent_offset = 0, SsdFault = SsdFault::None);
    std::optional<SsdJob> try_copy(const SsdExtent& source, const SsdExtent& destination,
        SsdFault = SsdFault::None);
    std::optional<SsdJob> try_copy(const SsdLane&, const SsdExtent& source,
        const SsdExtent& destination, SsdFault = SsdFault::None);
    // Input bytes are immutable once captured. Snapshot only the received
    // and ready 64-byte slots into a Pending page, using the same aligned
    // buffer for the native input read and Pending write.
    std::optional<SsdJob> try_pending_snapshot(const SsdLane&, const SsdExtent& input,
        const SsdExtent& pending, std::uint64_t fragment_mask);

    // An absent target explicitly discards a successful read. A short target
    // is rejected before consuming the completion. Each job is taken once.
    SsdCompletion wait(SsdJob, std::uint8_t* target = nullptr, std::size_t capacity = 0);
    std::optional<SsdCompletion> try_take(SsdJob, std::uint8_t* target = nullptr,
                                          std::size_t capacity = 0);
    bool cancel(SsdJob);
    bool abandon(SsdJob) noexcept;
    void close();
    bool failed() const;
    std::optional<SsdCompletion> stop_reason() const;
    std::uint64_t session() const noexcept;
    const DirectFileInfo& info() const noexcept;
    const SsdConfig& config() const noexcept;
    const std::filesystem::path& audit_path() const noexcept;
    SsdUsage usage() const;
    SsdUsage peak() const;

    // Controls act before physical data access. step admits one whole queued
    // operation; pause_after_issue holds an already issued job until released.
    void pause();
    void resume();
    void step();
    bool can_step() const;
    // Wait for issued work and all currently dispatchable jobs to finish.
    // Paused jobs without their own step permission can remain queued.
    void wait_dispatch_idle();
    void pause_after_issue(bool hold);
    bool wait_issued(SsdJob);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace hbf_eventlab::data
