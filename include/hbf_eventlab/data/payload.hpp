#pragma once
#include "hbf_eventlab/common/types.hpp"
#include "hbf_eventlab/data/resources.hpp"
#include "hbf_eventlab/runtime/device_runtime_state.hpp"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <variant>

namespace hbf_eventlab::data {

struct PayloadId {
    std::uint64_t session = 0, serial = 0;
    friend bool operator==(PayloadId a, PayloadId b) {
        return a.session == b.session && a.serial == b.serial;
    }
    friend bool operator!=(PayloadId a, PayloadId b) { return !(a == b); }
};

// A slice keeps the complete captured allocation and its byte credit alive.
class PayloadSlice {
public:
    PayloadSlice() = default;
    PayloadId id() const noexcept;
    std::size_t size() const noexcept { return snapshot_ ? length_ : 0; }
    std::size_t offset() const noexcept { return snapshot_ ? offset_ : 0; }
    const std::uint8_t* data() const noexcept;
    PayloadSlice slice(std::size_t offset, std::size_t length) const;

private:
    friend class PayloadRegistry;
    struct Snapshot;
    PayloadSlice(std::shared_ptr<const Snapshot> snapshot, std::size_t offset, std::size_t length);
    std::shared_ptr<const Snapshot> snapshot_;
    std::size_t offset_ = 0, length_ = 0;
};

class PayloadRegistry {
public:
    explicit PayloadRegistry(ResourcePool& pool) : session_(pool.session()) {}
    PayloadSlice capture(Reservation&, const std::uint8_t* bytes, std::size_t length);

private:
    std::uint64_t session_;
};

using PendingGeneration = Quantity<struct PendingGenerationTag>;
using EraseEpoch = Quantity<struct EraseEpochTag>;
using CacheGeneration = Quantity<struct CacheGenerationTag>;

struct PendingKey {
    std::uint64_t session;
    DluKey dlu;
    PendingGeneration generation;
    friend bool operator==(const PendingKey& a, const PendingKey& b) {
        return a.session == b.session && a.dlu.channel == b.dlu.channel &&
               a.dlu.dlu == b.dlu.dlu && a.generation == b.generation;
    }
    friend bool operator!=(const PendingKey& a, const PendingKey& b) { return !(a == b); }
};

struct NandVersion {
    std::uint64_t session;
    PhysicalBlockKey block;
    EraseEpoch epoch;
    PageId page;
    friend bool operator==(const NandVersion& a, const NandVersion& b) {
        return a.session == b.session && a.block == b.block && a.epoch == b.epoch && a.page == b.page;
    }
    friend bool operator!=(const NandVersion& a, const NandVersion& b) { return !(a == b); }
};

struct CacheVersion {
    std::uint64_t session;
    BankKey bank;
    std::uint32_t slot;
    CacheGeneration generation;
    friend bool operator==(const CacheVersion& a, const CacheVersion& b) {
        return a.session == b.session && a.bank.channel == b.bank.channel &&
               a.bank.die == b.bank.die && a.bank.bank == b.bank.bank &&
               a.slot == b.slot && a.generation == b.generation;
    }
    friend bool operator!=(const CacheVersion& a, const CacheVersion& b) { return !(a == b); }
};

using ReplicaVersion = std::variant<PendingKey, NandVersion, CacheVersion>;

// Pins the chosen replica's extent. Its producer keeps the input slice until
// materialization finishes; retention takes its own slice when replay needs it.
// The owner serializes overlapping writes and waits for materialization before
// reading. A new version gets a separate extent while the old one is live.
class ReplicaRef {
public:
    ReplicaRef(ReplicaVersion, const PayloadSlice&, ExtentLease, std::size_t extent_offset = 0);
    const ReplicaVersion& version() const noexcept { return version_; }
    PayloadId payload_id() const noexcept { return payload_id_; }
    std::size_t payload_offset() const noexcept { return payload_offset_; }
    ExtentId extent_id() const { return extent_.id(); }
    std::size_t offset() const noexcept { return offset_; }
    std::size_t size() const noexcept { return length_; }
    void read(std::size_t offset, std::uint8_t* destination, std::size_t count) const;

private:
    ReplicaVersion version_;
    PayloadId payload_id_;
    std::size_t payload_offset_, length_;
    ExtentLease extent_;
    std::size_t offset_;
};

} // namespace hbf_eventlab::data
