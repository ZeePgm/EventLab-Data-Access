#include "hbf_eventlab/data/ssd_store.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <fstream>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace hbf_eventlab::data {
namespace detail {

struct SsdAllocation {
    ExtentId id;
    SsdRegion region;
};

struct SsdReservation {
    std::uint64_t session;
    std::size_t slot, buffer;
};

} // namespace detail

namespace {

constexpr std::size_t page_bytes = AlignedPage::size_bytes;
constexpr std::size_t no_slot = std::numeric_limits<std::size_t>::max();
using Clock = std::chrono::steady_clock;
enum class Operation { Read, Write, Copy };
enum class Phase { Free, Queued, Issued, Done };

struct RegionLayout {
    explicit RegionLayout(const SsdConfig& config) {
        if (!config.jobs || !config.buffers)
            throw std::invalid_argument("SSD jobs and buffers must both have positive capacity");
        for (std::size_t i = 0; i < config.region_pages.size(); ++i) {
            if (config.region_pages[i] > no_slot - first[i])
                throw std::length_error("SSD region layout exceeds address space");
            first[i + 1] = first[i] + config.region_pages[i];
        }
        if (!first.back() || first.back() > std::numeric_limits<std::int64_t>::max() / page_bytes)
            throw std::length_error("unsupported SSD backing length");
    }
    std::array<std::size_t, 6> first{};
    std::uint64_t file_bytes() const { return std::uint64_t(first.back()) * page_bytes; }
};

const char* region_name(SsdRegion region) {
    constexpr std::array<const char*, 5> names{"InputRetention", "Pending", "Nand", "Cache", "Temporary"};
    return names.at(static_cast<std::size_t>(region));
}

const char* status_name(SsdStatus status) {
    switch (status) {
        case SsdStatus::Ok: return "Ok";
        case SsdStatus::Cancelled: return "Cancelled";
        case SsdStatus::ShortIo: return "ShortIo";
        default: return "Error";
    }
}

int io_error_code() { return std::make_error_code(std::errc::io_error).value(); }

void complete_count(SsdCompletion& result, std::size_t count) {
    result.actual_bytes = count;
    result.status = count == result.expected_bytes ? SsdStatus::Ok : SsdStatus::ShortIo;
    result.system_error = result.status == SsdStatus::Ok ? 0 : io_error_code();
}

std::uint64_t next_generation(std::uint64_t& generation) {
    if (generation == std::numeric_limits<std::uint64_t>::max())
        throw std::overflow_error("SSD generation exhausted");
    return ++generation;
}

struct ExtentSlot {
    std::weak_ptr<const detail::SsdAllocation> owner;
    std::uint64_t generation = 0;
};

struct Buffer {
    explicit Buffer(std::size_t alignment) : page(std::make_unique<AlignedPage>(alignment)) {}
    std::unique_ptr<AlignedPage> page;
    std::weak_ptr<const detail::SsdReservation> lane;
    bool in_use = false;
};

struct Job {
    std::weak_ptr<const detail::SsdReservation> lane;
    SsdCompletion result;
    SsdExtent source, destination;
    std::size_t buffer = no_slot;
    Operation op = Operation::Read;
    std::uint64_t fragment_mask = UINT64_MAX;
    SsdFault fault = SsdFault::None;
    Phase phase = Phase::Free;
    bool cancelled = false, abandoned = false;
    bool step_permitted = false;
};

} // namespace

SsdExtent::SsdExtent(std::shared_ptr<const detail::SsdAllocation> value)
    : allocation_(std::move(value)) {}
ExtentId SsdExtent::id() const {
    if (!allocation_) throw std::invalid_argument("empty SSD extent");
    return allocation_->id;
}
SsdRegion SsdExtent::region() const {
    if (!allocation_) throw std::invalid_argument("empty SSD extent");
    return allocation_->region;
}
std::uint64_t SsdExtent::offset() const { return std::uint64_t(id().slot) * page_bytes; }
SsdLane::SsdLane(std::shared_ptr<const detail::SsdReservation> value)
    : reservation_(std::move(value)) {}
std::uint64_t SsdLane::session() const noexcept { return reservation_ ? reservation_->session : 0; }

struct SsdStore::Impl {
    Impl(const std::filesystem::path& path, const SsdConfig& config)
        : config_at_open(config), layout(config), extents(layout.first.back()), jobs(config.jobs),
          working(config.working_pages),
          audit_file(path.native() + std::filesystem::path(".io.tsv").native()), paused(config.paused) {
        if (std::filesystem::exists(audit_file))
            throw std::invalid_argument("SSD audit file already exists");
        file = std::make_unique<DirectFile>(path, layout.file_bytes());
        info = file->info();
        buffers.reserve(config.buffers);
        for (std::size_t n = 0; n < config.buffers; ++n) buffers.emplace_back(info.alignment_bytes);
        audit.open(audit_file);
        audit << "wall_ns\tsession\tjob\tjob_slot\tevent\taction\tregion\textent\tgeneration\t"
                 "offset\texpected_bytes\tactual_bytes\tstatus\tsystem_error\n";
        audit.flush();
        if (!audit) throw std::runtime_error("could not open SSD audit file");
        worker = std::thread([this] { run(); });
    }

    SsdUsage usage_locked() const {
        SsdUsage usage;
        for (const auto& slot : extents) usage.extents += !slot.owner.expired();
        for (const auto& job : jobs) {
            usage.jobs += job.phase != Phase::Free || !job.lane.expired();
            usage.outstanding_jobs += job.phase == Phase::Queued || job.phase == Phase::Issued;
        }
        for (const auto& buf : buffers) usage.buffers += buf.in_use || !buf.lane.expired();
        for (const auto& page : working) usage.working_pages += !page.expired();
        return usage;
    }

    void record_peak() {
        const auto usage = usage_locked();
        high.extents = std::max(high.extents, usage.extents);
        high.jobs = std::max(high.jobs, usage.jobs);
        high.buffers = std::max(high.buffers, usage.buffers);
        high.working_pages = std::max(high.working_pages, usage.working_pages);
        high.outstanding_jobs = std::max(high.outstanding_jobs, usage.outstanding_jobs);
    }

    void require_accepting() const {
        if (stopping || backend_failed) throw SsdStopped();
    }

    std::optional<SsdExtent> allocate(SsdRegion region) {
        std::lock_guard<std::mutex> lock(mutex);
        require_accepting();
        const auto r = static_cast<std::size_t>(region);
        if (r >= layout.first.size() - 1) throw std::invalid_argument("unknown SSD region");
        for (auto i = layout.first[r]; i < layout.first[r + 1]; ++i) {
            auto& s = extents[i];
            if (!s.owner.expired() || s.generation == std::numeric_limits<std::uint64_t>::max())
                continue;
            auto lease = std::make_shared<detail::SsdAllocation>(
                detail::SsdAllocation{ExtentId{session, i, s.generation + 1}, region});
            ++s.generation;
            s.owner = lease;
            record_peak();
            return SsdExtent(std::move(lease));
        }
        return std::nullopt;
    }

    std::pair<std::size_t, std::size_t> free_pair() const {
        std::size_t j = 0, b = 0;
        while (j < jobs.size() && (jobs[j].phase != Phase::Free || !jobs[j].lane.expired())) ++j;
        while (b < buffers.size() && (buffers[b].in_use || !buffers[b].lane.expired())) ++b;
        return {j, b};
    }
    bool renew(SsdExtent& a, SsdExtent* b) {
        std::lock_guard<std::mutex> lock(mutex);
        require_accepting();
        validate(a);
        if (b) {
            validate(*b);
            if (a.id().slot == b->id().slot) throw std::invalid_argument("distinct SSD reservations required");
        }
        if (a.allocation_.use_count() != 1 || (b && b->allocation_.use_count() != 1)) return false;
        auto renewed = [](const SsdExtent& prior) {
            auto id = prior.id();
            next_generation(id.generation);
            return std::make_shared<detail::SsdAllocation>(detail::SsdAllocation{id,prior.region()});
        };
        auto first = renewed(a), second = b ? renewed(*b) : nullptr;
        auto install = [this](SsdExtent& target, std::shared_ptr<const detail::SsdAllocation> value) {
            auto& slot = extents[value->id.slot];
            slot.owner = value;
            slot.generation = value->id.generation;
            target = SsdExtent(std::move(value));
        };
        install(a,std::move(first));
        if (b) install(*b,std::move(second));
        return true;
    }

    std::optional<SsdLane> reserve_lane() {
        std::lock_guard<std::mutex> lock(mutex);
        require_accepting();
        auto [j, b] = free_pair();
        if (j == jobs.size() || b == buffers.size()) return std::nullopt;
        auto lane = std::make_shared<detail::SsdReservation>(detail::SsdReservation{session, j, b});
        jobs[j].lane = lane;
        buffers[b].lane = lane;
        record_peak();
        return SsdLane(std::move(lane));
    }

    std::shared_ptr<SsdWorkingPage> acquire_working() {
        std::lock_guard<std::mutex> lock(mutex);
        require_accepting();
        for (auto& slot : working) {
            if (!slot.expired()) continue;
            auto page = std::make_shared<SsdWorkingPage>();
            slot = page;
            record_peak();
            return page;
        }
        return {};
    }

    void validate(const SsdExtent& extent) const {
        auto id = extent.id();
        if (id.session != session || id.slot >= extents.size() ||
            extents[id.slot].owner.lock() != extent.allocation_)
            throw std::invalid_argument("foreign or stale SSD extent");
    }

    std::optional<SsdJob> enqueue(Operation op, const SsdLane* lane, SsdExtent source,
        SsdExtent destination, const std::uint8_t* input, std::size_t bytes,
        std::size_t offset, SsdFault fault, std::uint64_t fragment_mask = UINT64_MAX) {
        std::lock_guard<std::mutex> lock(mutex);
        require_accepting();
        if (op != Operation::Read) validate(destination);
        if (op != Operation::Write) validate(source);
        if (offset > page_bytes || bytes > page_bytes - offset)
            throw std::out_of_range("SSD job crosses extent boundary");
        if (bytes != page_bytes || offset != 0)
            throw std::invalid_argument("SSD operations require one complete aligned page");
        if (op == Operation::Write && !input) throw std::invalid_argument("missing SSD write source");
        if ((op == Operation::Write && fault == SsdFault::ShortRead) ||
            (op == Operation::Read && fault == SsdFault::ShortWrite))
            throw std::invalid_argument("injected SSD fault does not match operation");
        std::size_t j, b;
        if (lane) {
            const auto& owner = lane->reservation_;
            if (!owner || owner->session != session || jobs.at(owner->slot).lane.lock() != owner)
                throw std::invalid_argument("foreign or expired SSD lane");
            j = owner->slot;
            b = owner->buffer;
            if (jobs[j].phase != Phase::Free) return std::nullopt;
        } else {
            auto slots = free_pair();
            j = slots.first;
            b = slots.second;
            if (j == jobs.size() || b == buffers.size()) return std::nullopt;
        }
        SsdJob id{session, next_generation(last_job), j};
        auto& job = jobs[j];
        job.result = {id, SsdStatus::Ok, bytes, 0, 0};
        job.source = std::move(source);
        job.destination = std::move(destination);
        job.op = op;
        job.fragment_mask = fragment_mask;
        job.fault = fault;
        job.buffer = b;
        job.phase = Phase::Queued;
        job.step_permitted = false;
        job.cancelled = false;
        job.abandoned = false;
        buffers[b].in_use = true;
        if (input) std::memcpy(buffers[b].page->data(), input, bytes);
        record_peak();
        changed.notify_all();
        return id;
    }

    Job* lookup(SsdJob id) {
        if (id.session != session || id.slot >= jobs.size()) return nullptr;
        auto& job = jobs[id.slot];
        return job.phase != Phase::Free && job.result.job.generation == id.generation ? &job : nullptr;
    }

    Job& checked(SsdJob id) {
        auto* found = lookup(id);
        if (!found) throw std::invalid_argument("foreign, stale or already reaped SSD job");
        return *found;
    }

    std::optional<SsdCompletion> take(SsdJob id, bool block, std::uint8_t* target,
                                      std::size_t capacity) {
        std::unique_lock<std::mutex> lock(mutex);
        auto& job = checked(id);
        if (target && (job.op != Operation::Read || capacity < page_bytes))
            throw std::invalid_argument("invalid SSD read result target");
        if (block) changed.wait(lock, [&] { return checked(id).phase == Phase::Done; });
        if (job.phase != Phase::Done) return std::nullopt;
        const auto result = job.result;
        if (target && result.status == SsdStatus::Ok)
            std::memcpy(target, buffers[job.buffer].page->data(), result.actual_bytes);
        reap(job);
        return result;
    }

    void reap(Job& job) {
        buffers[job.buffer].in_use = false;
        job.buffer = no_slot;
        job.phase = Phase::Free;
        job.step_permitted = false;
        changed.notify_all();
    }

    void finish(Job& job, SsdCompletion result, const char* event) {
        if (job.source)
            audit_action(result.job, event, false, job.source, result.actual_bytes, result.status, result.system_error);
        if (job.destination)
            audit_action(result.job, event, true, job.destination, result.actual_bytes, result.status, result.system_error);
        job.result = result;
        job.source = {};
        job.destination = {};
        job.phase = Phase::Done;
        job.step_permitted = false;
        if (job.abandoned) reap(job);
        changed.notify_all();
    }

    bool cancel(SsdJob id, bool abandon) {
        std::lock_guard<std::mutex> lock(mutex);
        Job* found = lookup(id);
        if (!found) return false;
        Job& job = *found;
        if (job.phase == Phase::Done) {
            if (abandon) reap(job);
            return abandon;
        }
        job.abandoned |= abandon;
        const bool first = !job.cancelled;
        job.cancelled = true;
        if (job.phase == Phase::Queued) {
            auto result = job.result;
            result.status = SsdStatus::Cancelled;
            finish(job, result, "cancelled_queued");
        }
        return first || abandon;
    }

    // Scan only preallocated slots. Submission sequence imposes FIFO on both
    // ends of a copy as well as on reads and writes of the same allocation.
    Job* next_queued(bool unpermitted_only = false) {
        Job* next = nullptr;
        for (auto& job : jobs) {
            if (job.phase != Phase::Queued || (unpermitted_only && job.step_permitted)) continue;
            if (!next || job.result.job.generation < next->result.job.generation)
                next = &job;
        }
        return next;
    }

    Job* next_dispatchable() {
        auto* next = next_queued();
        if (next && (stopping || !paused || next->step_permitted)) return next;
        return nullptr;
    }

    bool audit_action(const SsdJob& job, const char* event, bool write, const SsdExtent& extent,
                      std::size_t actual, SsdStatus status, int system_error) {
        std::lock_guard<std::mutex> guard(audit_mutex);
        const auto time = std::chrono::duration_cast<std::chrono::nanoseconds>(
            Clock::now().time_since_epoch()).count();
        audit << time << '\t' << session << '\t' << job.generation << '\t' << job.slot << '\t'
              << event << '\t' << (write ? "write" : "read") << '\t' << region_name(extent.region())
              << '\t' << extent.id().slot << '\t' << extent.id().generation << '\t' << extent.offset()
              << '\t' << page_bytes << '\t' << actual << '\t' << status_name(status)
              << '\t' << system_error << '\n';
        audit.flush();
        return bool(audit);
    }

    SsdCompletion transfer(const Job& job, bool write, const SsdExtent& extent) {
        auto result = job.result;
        auto* page = buffers[job.buffer].page->data();
        if (job.fault == SsdFault::Error) {
            result.status = SsdStatus::Error;
            result.system_error = io_error_code();
            audit_action(result.job, "injected", write, extent, 0, result.status, result.system_error);
            return result;
        }
        if (!audit_action(result.job, "submit", write, extent, 0, SsdStatus::Ok, 0)) {
            result.status = SsdStatus::Error;
            result.system_error = io_error_code();
            return result;
        }
        try {
            const auto count = write ? file->write(extent.offset(), page, page_bytes)
                                     : file->read(extent.offset(), page, page_bytes);
            complete_count(result, count);
        } catch (const std::system_error& error) {
            result.status = SsdStatus::Error;
            result.system_error = error.code().value();
        } catch (const std::exception&) {
            result.status = SsdStatus::Error;
            result.system_error = io_error_code();
        }
        if (!audit_action(result.job, "complete", write, extent, result.actual_bytes, result.status, result.system_error)) {
            result.status = SsdStatus::Error;
            result.system_error = io_error_code();
        }
        // Sector alignment constrains the native request. Override only the
        // completion count for injection, keeping the original OS count in the
        // complete record. Both counts go through the production length check.
        if (result.status == SsdStatus::Ok &&
            job.fault == (write ? SsdFault::ShortWrite : SsdFault::ShortRead)) {
            complete_count(result, page_bytes / 2);
            audit_action(result.job, "injected", write, extent, result.actual_bytes, result.status, result.system_error);
        }
        return result;
    }

    void run() {
        std::unique_lock<std::mutex> lock(mutex);
        for (;;) {
            changed.wait(lock, [&] { return stopping || next_dispatchable(); });
            auto* job = next_dispatchable();
            if (!job) return;  // signalled by close, after draining
            job->phase = Phase::Issued;
            job->step_permitted = false;
            changed.notify_all();
            changed.wait(lock, [&] { return !hold_issued || stopping; });
            lock.unlock();
            SsdCompletion result;
            if (job->op == Operation::Write) {
                result = transfer(*job, true, job->destination);
            } else {
                result = transfer(*job, false, job->source);
                if (job->op == Operation::Copy && result.status == SsdStatus::Ok) {
                    if (job->fragment_mask != UINT64_MAX) {
                        static_assert(page_bytes == 64 * 64);
                        auto* data = buffers[job->buffer].page->data();
                        for (unsigned i=0; i<64; ++i)
                            if (!(job->fragment_mask & (std::uint64_t{1} << i)))
                                std::fill_n(data + i*64, 64, std::uint8_t{});
                    }
                    result = transfer(*job, true, job->destination);
                }
            }
            lock.lock();
            if (result.status != SsdStatus::Ok) {
                backend_failed = true;
                first_error = result;
                for (auto& queued : jobs) {
                    if (queued.phase != Phase::Queued) continue;
                    auto failed = queued.result;
                    failed.status = SsdStatus::Error;
                    failed.system_error = result.system_error;
                    finish(queued, failed, "failed_queued");
                }
            } else if (job->cancelled) {
                result.status = SsdStatus::Cancelled;
            }
            finish(*job, result, "terminal");
        }
    }

    void close() {
        std::lock_guard<std::mutex> close_lock(closer);
        {
            std::lock_guard<std::mutex> lock(mutex);
            stopping = true;
            changed.notify_all();
        }
        if (worker.joinable()) worker.join();
        file.reset();
    }

    const std::uint64_t session = ResourcePool(Demand{}, 0).session();
    const SsdConfig config_at_open;
    const RegionLayout layout;
    std::vector<ExtentSlot> extents;
    std::vector<Job> jobs;
    std::vector<Buffer> buffers;
    std::vector<std::weak_ptr<SsdWorkingPage>> working;
    DirectFileInfo info;
    std::unique_ptr<DirectFile> file;
    const std::filesystem::path audit_file;
    std::ofstream audit;
    std::mutex mutex, closer, audit_mutex;
    std::condition_variable changed;
    std::thread worker;
    std::uint64_t last_job = 0;
    SsdUsage high;
    std::optional<SsdCompletion> first_error;
    bool paused, hold_issued = false, stopping = false, backend_failed = false;
};

SsdStore::SsdStore(const std::filesystem::path& path, const SsdConfig& config)
    : impl_(nullptr) {
    auto effective = config;
    if (!effective.working_pages) effective.working_pages = effective.buffers;
    impl_ = std::make_unique<Impl>(path, effective);
}
SsdStore::~SsdStore() { impl_->close(); }
std::optional<SsdExtent> SsdStore::allocate(SsdRegion region) { return impl_->allocate(region); }
bool SsdStore::try_renew_pair(SsdExtent& a, SsdExtent& b) { return impl_->renew(a,&b); }
bool SsdStore::try_renew(SsdExtent& a) { return impl_->renew(a,nullptr); }
std::optional<SsdLane> SsdStore::try_reserve_lane() { return impl_->reserve_lane(); }
std::shared_ptr<SsdWorkingPage> SsdStore::try_working_page() { return impl_->acquire_working(); }
std::optional<SsdJob> SsdStore::try_pending_snapshot(const SsdLane& lane, const SsdExtent& input,
        const SsdExtent& pending, std::uint64_t mask) {
    if (input.region()!=SsdRegion::InputRetention || pending.region()!=SsdRegion::Pending || !mask)
        throw std::invalid_argument("a Pending snapshot needs an Input extent and received bytes");
    return impl_->enqueue(Operation::Copy, &lane, input, pending, nullptr, page_bytes, 0, SsdFault::None, mask);
}

std::optional<SsdJob> SsdStore::try_write(const SsdExtent& dst, const std::uint8_t* src,
        std::size_t bytes, std::size_t offset, SsdFault fault) {
    return impl_->enqueue(Operation::Write, nullptr, {}, dst, src, bytes, offset, fault);
}
std::optional<SsdJob> SsdStore::try_write(const SsdLane& lane, const SsdExtent& dst,
        const std::uint8_t* src, std::size_t bytes, std::size_t offset, SsdFault fault) {
    return impl_->enqueue(Operation::Write, &lane, {}, dst, src, bytes, offset, fault);
}
std::optional<SsdJob> SsdStore::try_read(const SsdExtent& src, std::size_t bytes,
        std::size_t offset, SsdFault fault) {
    return impl_->enqueue(Operation::Read, nullptr, src, {}, nullptr, bytes, offset, fault);
}
std::optional<SsdJob> SsdStore::try_read(const SsdLane& lane, const SsdExtent& src,
        std::size_t bytes, std::size_t offset, SsdFault fault) {
    return impl_->enqueue(Operation::Read, &lane, src, {}, nullptr, bytes, offset, fault);
}
std::optional<SsdJob> SsdStore::try_copy(const SsdExtent& src, const SsdExtent& dst, SsdFault fault) {
    return impl_->enqueue(Operation::Copy, nullptr, src, dst, nullptr, page_bytes, 0, fault);
}
std::optional<SsdJob> SsdStore::try_copy(const SsdLane& lane, const SsdExtent& src,
        const SsdExtent& dst, SsdFault fault) {
    return impl_->enqueue(Operation::Copy, &lane, src, dst, nullptr, page_bytes, 0, fault);
}
SsdCompletion SsdStore::wait(SsdJob job, std::uint8_t* target, std::size_t capacity) {
    return *impl_->take(job, true, target, capacity);
}
std::optional<SsdCompletion> SsdStore::try_take(SsdJob job, std::uint8_t* target, std::size_t capacity) {
    return impl_->take(job, false, target, capacity);
}
bool SsdStore::cancel(SsdJob job) { return impl_->cancel(job, false); }
bool SsdStore::abandon(SsdJob job) noexcept { return impl_->cancel(job, true); }
void SsdStore::close() { impl_->close(); }
bool SsdStore::failed() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->backend_failed;
}
std::optional<SsdCompletion> SsdStore::stop_reason() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->first_error) return impl_->first_error;
    if (impl_->stopping) return SsdCompletion{{}, SsdStatus::Cancelled, 0, 0, 0};
    return std::nullopt;
}
std::uint64_t SsdStore::session() const noexcept { return impl_->session; }
const DirectFileInfo& SsdStore::info() const noexcept { return impl_->info; }
const SsdConfig& SsdStore::config() const noexcept { return impl_->config_at_open; }
const std::filesystem::path& SsdStore::audit_path() const noexcept { return impl_->audit_file; }
SsdUsage SsdStore::usage() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->usage_locked();
}
SsdUsage SsdStore::peak() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->high;
}
void SsdStore::pause() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->paused = true;
    for (auto& job : impl_->jobs) job.step_permitted = false;
    impl_->changed.notify_all();
}
void SsdStore::resume() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->paused = false;
    impl_->changed.notify_all();
}
void SsdStore::step() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (!impl_->paused) throw std::logic_error("step requires a paused SSD worker");
    if (auto* next = impl_->next_queued(true)) next->step_permitted = true;
    impl_->changed.notify_all();
}
bool SsdStore::can_step() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->paused && impl_->next_queued(true);
}
void SsdStore::wait_dispatch_idle() {
    std::unique_lock<std::mutex> lock(impl_->mutex);
    impl_->changed.wait(lock, [&] {
        return !impl_->next_dispatchable() && std::none_of(impl_->jobs.begin(), impl_->jobs.end(),
            [](const Job& job) { return job.phase == Phase::Issued; });
    });
}
void SsdStore::pause_after_issue(bool hold) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->hold_issued = hold;
    impl_->changed.notify_all();
}
bool SsdStore::wait_issued(SsdJob id) {
    std::unique_lock<std::mutex> lock(impl_->mutex);
    impl_->changed.wait(lock, [&] { return impl_->checked(id).phase != Phase::Queued; });
    return impl_->checked(id).phase == Phase::Issued;
}

} // namespace hbf_eventlab::data
