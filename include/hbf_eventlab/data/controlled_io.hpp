#pragma once

#include "hbf_eventlab/data/payload.hpp"
#include "hbf_eventlab/data/resources.hpp"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace hbf_eventlab::data {

struct IoJobId {
    std::uint64_t session;
    std::size_t slot;
    std::uint64_t generation;
};

inline bool operator==(IoJobId a, IoJobId b) {
    return a.session == b.session && a.slot == b.slot && a.generation == b.generation;
}
inline bool operator!=(IoJobId a, IoJobId b) { return !(a == b); }

enum class IoFault { None, FailBeforeAction };
enum class IoStatus { Success, Failed, Cancelled };
struct IoCompletion {
    IoJobId id;
    IoStatus status;
    std::size_t bytes;  // Bytes actually transferred, including on an issued then cancelled job.
};

// Deterministic in-memory executor. Its methods are called by a single owner.
// A queued job owns the bytes it will access. An executed job keeps only its
// notification and job credit until deliver(), independently of data leases.
class ControlledIo {
public:
    explicit ControlledIo(ResourcePool&);
    // Destruction aborts queued work and drains any irrevocably issued byte
    // actions. Call close() first when callers need the terminal notifications.
    ~ControlledIo();
    ControlledIo(const ControlledIo&) = delete;
    ControlledIo& operator=(const ControlledIo&) = delete;

    IoJobId submit_write(Reservation&, PayloadSlice source, ExtentLease destination,
                         std::size_t destination_offset = 0);
    IoJobId submit_copy(Reservation&, ExtentLease source, std::size_t source_offset,
                        ExtentLease destination, std::size_t destination_offset, std::size_t bytes);

    // start() makes a job irrevocable without accessing any bytes. execute()
    // may also dispatch a still-queued job. Stale IDs and repeated steps have no effect.
    bool start(IoJobId);
    bool execute(IoJobId, IoFault fault = IoFault::None);
    bool cancel(IoJobId);
    std::optional<IoCompletion> deliver(IoJobId);
    // Close admission, finish all remaining actions and return each outstanding
    // notification once. Abort mode suppresses queued actions; issued ones still run.
    std::vector<IoCompletion> close(bool cancel_pending = false);
    std::size_t active() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace hbf_eventlab::data
