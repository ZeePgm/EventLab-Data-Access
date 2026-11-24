#include "hbf_eventlab/data/payload.hpp"
#include <cstring>
#include <limits>
#include <stdexcept>
#include <utility>
#include <vector>

namespace hbf_eventlab::data {
namespace {
void check_range(std::size_t capacity, std::size_t offset, std::size_t length) {
    if (offset > capacity || length > capacity - offset)
        throw std::out_of_range("byte range exceeds its owner");
}
}

struct PayloadSlice::Snapshot {
    Snapshot(const std::uint8_t* source, std::size_t length) : bytes(length) {
        std::memcpy(bytes.data(), source, length);
    }
    PayloadId id;
    Credit credit;
    std::vector<std::uint8_t> bytes;
};

PayloadSlice::PayloadSlice(std::shared_ptr<const Snapshot> snapshot, std::size_t offset,
                           std::size_t length)
    : snapshot_(std::move(snapshot)), offset_(offset), length_(length) {}

PayloadId PayloadSlice::id() const noexcept {
    return snapshot_ ? snapshot_->id : PayloadId{};
}

const std::uint8_t* PayloadSlice::data() const noexcept {
    return size() ? snapshot_->bytes.data() + offset_ : nullptr;
}

PayloadSlice PayloadSlice::slice(std::size_t offset, std::size_t length) const {
    check_range(size(), offset, length);
    return PayloadSlice(snapshot_, this->offset() + offset, length);
}

PayloadSlice PayloadRegistry::capture(Reservation& reservation, const std::uint8_t* bytes,
                                      std::size_t length) {
    if (reservation.session() != session_)
        throw std::invalid_argument("capture reservation belongs to another session");
    if (!bytes || !length)
        throw std::invalid_argument("payload must contain at least one byte");
    if (length > static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max()))
        throw std::length_error("payload exceeds addressable range");

    if (length > reservation.remaining_payload_bytes())
        throw std::logic_error("payload exceeds batch reservation");

    // The reservation holds the full charge while allocation can still fail.
    // Its owner thread transfers that charge only when the snapshot is ready.
    auto snapshot = std::make_shared<PayloadSlice::Snapshot>(bytes, length);
    snapshot->id = {session_, reservation.next_payload_serial()};
    snapshot->credit = reservation.take_payload(length);
    return PayloadSlice(std::move(snapshot), 0, length);
}

ReplicaRef::ReplicaRef(ReplicaVersion version, const PayloadSlice& payload, ExtentLease extent,
                       std::size_t extent_offset)
    : version_(std::move(version)), payload_id_(payload.id()), payload_offset_(payload.offset()),
      length_(payload.size()), extent_(std::move(extent)), offset_(extent_offset) {
    if (!extent_ || !length_)
        throw std::invalid_argument("replica requires captured bytes and an allocated extent");
    const auto session = std::visit([](const auto& key) { return key.session; }, version_);
    if (session != payload_id_.session || session != extent_.id().session)
        throw std::invalid_argument("replica content, extent and version must share a session");
    check_range(extent_.size(), offset_, size());
}

void ReplicaRef::read(std::size_t offset, std::uint8_t* destination, std::size_t count) const {
    check_range(size(), offset, count);
    extent_.read(offset_ + offset, destination, count);
}

} // namespace hbf_eventlab::data
