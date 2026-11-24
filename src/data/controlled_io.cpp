#include "hbf_eventlab/data/controlled_io.hpp"
#include <algorithm>
#include <array>
#include <stdexcept>
#include <utility>
#include <variant>

namespace hbf_eventlab::data {
namespace {

void check_range(std::size_t capacity, std::size_t offset, std::size_t bytes) {
    if (bytes == 0 || offset > capacity || bytes > capacity - offset)
        throw std::out_of_range("I/O requires a nonempty range within the allocation");
}

struct Transfer {
    std::variant<PayloadSlice, ExtentLease> source;
    ExtentLease destination;
    std::size_t source_offset;
    std::size_t destination_offset;
    std::size_t bytes;

    void perform() {
        if (const auto* payload = std::get_if<PayloadSlice>(&source)) {
            destination.write(destination_offset, payload->data(), bytes);
            return;
        }
        const auto& extent = std::get<ExtentLease>(source);
        const bool copy_backward = extent.id() == destination.id() &&
            destination_offset > source_offset && destination_offset - source_offset < bytes;
        std::array<std::uint8_t, 256> buffer;
        std::size_t copied = 0;
        while (copied != bytes) {
            const auto count = std::min(bytes - copied, buffer.size());
            const auto offset = copy_backward ? bytes - copied - count : copied;
            extent.read(source_offset + offset, buffer.data(), count);
            destination.write(destination_offset + offset, buffer.data(), count);
            copied += count;
        }
    }
};

enum class Phase { Queued, Issued, Done };

struct Job {
    IoJobId id;
    Credit credit;
    std::optional<Transfer> action;
    Phase phase = Phase::Queued;
    bool cancel_requested = false;
    IoStatus status = IoStatus::Success;
    std::size_t completed_bytes = 0;

    void finish(IoStatus outcome, std::size_t count) {
        action.reset();  // No byte access is possible beyond this boundary.
        phase = Phase::Done;
        status = outcome;
        completed_bytes = count;
    }
};

} // namespace

struct ControlledIo::Impl {
    explicit Impl(ResourcePool& pool) : session(pool.session()), jobs(pool.limits().jobs) {}

    std::uint64_t session;
    std::vector<std::optional<Job>> jobs;
    std::size_t active = 0;
    bool closed = false;

    Job* find(IoJobId id) {
        if (id.session != session || id.slot >= jobs.size()) return nullptr;
        auto& slot = jobs[id.slot];
        return slot && slot->id == id ? &*slot : nullptr;
    }

    IoJobId submit(Reservation& reservation, Transfer action) {
        if (closed) throw std::logic_error("I/O executor is closed");
        if (reservation.session() != session)
            throw std::invalid_argument("I/O reservation belongs to a different session");
        auto slot = std::find_if(jobs.begin(), jobs.end(), [](const auto& entry) { return !entry; });
        if (slot == jobs.end()) throw std::logic_error("no reserved job slot available");
        // Generations are issued by the pool, including across simultaneous or
        // successive executors using that pool. Numeric slot reuse is safe.
        const IoJobId id{session, static_cast<std::size_t>(slot - jobs.begin()),
                         reservation.next_job_generation()};
        slot->emplace(Job{id, reservation.take_job(), std::move(action)});
        ++active;
        return id;
    }
};

ControlledIo::ControlledIo(ResourcePool& pool) : impl_(std::make_unique<Impl>(pool)) {}
ControlledIo::~ControlledIo() {
    for (auto& slot : impl_->jobs) {
        if (slot && slot->phase == Phase::Issued) execute(slot->id);
    }
}

IoJobId ControlledIo::submit_write(Reservation& reservation, PayloadSlice source,
                                   ExtentLease destination, std::size_t destination_offset) {
    if (source.id().session != impl_->session || !destination || destination.id().session != impl_->session)
        throw std::invalid_argument("write requires a payload and destination from this session");
    const auto bytes = source.size();
    check_range(destination.size(), destination_offset, bytes);
    return impl_->submit(reservation, {std::move(source), std::move(destination), 0, destination_offset, bytes});
}

IoJobId ControlledIo::submit_copy(Reservation& reservation, ExtentLease source, std::size_t source_offset,
                                  ExtentLease destination, std::size_t destination_offset, std::size_t bytes) {
    if (!source || !destination || source.id().session != impl_->session || destination.id().session != impl_->session)
        throw std::invalid_argument("copy requires both extents from this session");
    check_range(source.size(), source_offset, bytes);
    check_range(destination.size(), destination_offset, bytes);
    return impl_->submit(reservation, {std::move(source), std::move(destination), source_offset, destination_offset, bytes});
}

bool ControlledIo::start(IoJobId id) {
    auto* job = impl_->find(id);
    if (!job || job->phase != Phase::Queued) return false;
    job->phase = Phase::Issued;
    return true;
}

bool ControlledIo::execute(IoJobId id, IoFault fault) {
    auto* job = impl_->find(id);
    if (!job || job->phase == Phase::Done) return false;
    if (fault == IoFault::FailBeforeAction) {
        job->finish(IoStatus::Failed, 0);
    } else {
        job->action->perform();
        job->finish(job->cancel_requested ? IoStatus::Cancelled : IoStatus::Success, job->action->bytes);
    }
    return true;
}

bool ControlledIo::cancel(IoJobId id) {
    auto* job = impl_->find(id);
    if (!job || job->phase == Phase::Done || job->cancel_requested) return false;
    if (job->phase == Phase::Queued) job->finish(IoStatus::Cancelled, 0);
    else job->cancel_requested = true;
    return true;
}

std::optional<IoCompletion> ControlledIo::deliver(IoJobId id) {
    auto* job = impl_->find(id);
    if (!job || job->phase != Phase::Done) return std::nullopt;
    const IoCompletion completion{id, job->status, job->completed_bytes};
    impl_->jobs[id.slot].reset();
    --impl_->active;
    return completion;
}

std::vector<IoCompletion> ControlledIo::close(bool cancel_pending) {
    std::vector<IoCompletion> completions;
    completions.reserve(impl_->active);
    impl_->closed = true;
    for (auto& slot : impl_->jobs) {
        if (!slot) continue;
        const auto id = slot->id;
        if (cancel_pending) cancel(id);
        execute(id);
        completions.push_back(*deliver(id));
    }
    return completions;
}

std::size_t ControlledIo::active() const { return impl_->active; }

} // namespace hbf_eventlab::data
