#include "hbf_eventlab/data/pending_store.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

namespace hbf_eventlab::data {

static_assert(fragments_per_dlu == std::numeric_limits<std::uint64_t>::digits);

std::unique_ptr<PendingPage> PendingPage::try_open(ByteStore& store, StoreRegion region) {
    if (region != StoreRegion::Pending && region != StoreRegion::InputRetention)
        throw std::invalid_argument("fragment staging requires an input or Pending region");
    auto lane = store.try_reserve_lane();
    if (!lane) return {};
    return try_open(store, region, *lane);
}

std::unique_ptr<PendingPage> PendingPage::try_open(ByteStore& store, StoreRegion region, const StoreLane& lane) {
    if (region != StoreRegion::Pending && region != StoreRegion::InputRetention)
        throw std::invalid_argument("fragment staging requires an input or Pending region");
    if (lane.session()!=store.session()) throw std::invalid_argument("Pending lane belongs to another session");
    auto working = store.try_working_page();
    if (!working) return {};
    auto extent = store.allocate_writable(region);
    if (!extent) return {};
    return std::unique_ptr<PendingPage>(new PendingPage(store, std::move(*extent), lane.share(), std::move(working)));
}

PendingPage::PendingPage(ByteStore& store, StoreExtent extent, StoreLane lane, std::shared_ptr<StoreWorkingPage> working)
    : store_(store), extent_(std::move(extent)), lane_(std::move(lane)), working_(std::move(working)) {}

PendingPage::~PendingPage() {
    if (job_) store_.abandon(*job_);
}

void PendingPage::accept_fragment(std::size_t slot, const std::uint8_t* bytes, std::size_t length) {
    if (failure_) throw std::logic_error("Pending I/O already failed");
    if (slot >= fragments_per_dlu || !bytes || length != host_unit_bytes)
        throw std::invalid_argument("invalid Pending fragment");
    const auto bit = std::uint64_t{1} << slot;
    if (received_ & bit) throw std::logic_error("overlapping Pending fragment");
    std::copy_n(bytes, length, working_->data() + slot * host_unit_bytes);
    received_ |= bit;
}

void PendingPage::finish(const StoreCompletion& completion) {
    if (completion.status == StoreStatus::Ok && completion.actual_bytes == working_->size()) {
        ready_ = issued_mask_;
    } else {
        failure_ = PendingFailure{PendingFailureOrigin::Write,
            completion.status == StoreStatus::Ok ? StoreStatus::ShortIo : completion.status, completion};
        ready_ = 0;
    }
    job_.reset();
    issued_mask_ = 0;
}

void PendingPage::submit_dirty() {
    if (failure_ || job_ || ready_ == received_) return;
    try {
        job_ = store_.try_write(lane_, extent_, working_->data(), working_->size());
    } catch (const std::logic_error&) {
        // A different job can stop the store concurrently with submission.
        // Preserve that job's diagnostic without inventing an I/O for this page.
        const auto stop = store_.stop_reason();
        if (!stop) throw;
        const bool clean_close = stop->status == StoreStatus::Cancelled;
        failure_ = PendingFailure{clean_close ? PendingFailureOrigin::StoreClosed : PendingFailureOrigin::StoreFailed,
                                  clean_close ? StoreStatus::Cancelled : StoreStatus::Error,
                                  clean_close ? std::nullopt : stop};
        ready_ = 0;
        return;
    }
    if (!job_) return; // Another phase still owns this shared page's job.
    // The store has copied the bytes into this lane's aligned, in-flight page.
    issued_mask_ = received_;
}

void PendingPage::flush() {
    if (job_) {
        auto completion = store_.try_take(*job_);
        if (completion) finish(*completion);
    }
    submit_dirty();
}

void PendingPage::wait_one() {
    if (job_) finish(store_.wait(*job_));
    submit_dirty();
}

void PendingPage::drain() {
    flush();
    while (job_) wait_one();
}

bool PendingPage::try_renew(StoreExtent& destination) {
    if (job_ || failure_ || !store_.try_renew_pair(extent_, destination)) return false;
    working_->fill(0);
    received_ = ready_ = issued_mask_ = 0;
    return true;
}

} // namespace hbf_eventlab::data
