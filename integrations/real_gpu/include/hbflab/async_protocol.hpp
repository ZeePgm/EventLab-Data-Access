#pragma once
#include "hbflab/protocol.hpp"
namespace hbflab {
inline constexpr std::uint32_t async_abi_version=2;
inline constexpr std::uint32_t mapped_payload_capability=1;
enum class AsyncOperation : std::uint32_t { Read, WritePage };
// Only the versioned data-capable bridge produces these wire headers.
template<class Record>
#if defined(__CUDACC__)
__host__ __device__
#endif
constexpr Record data_record() {
    Record header{};
    header.version = data_abi_version;
    return header;
}
struct AsyncPayloadKey {
    std::uint64_t session=0,launch=0,ticket=0,generation=0;
    std::uint32_t producer=0,slot=UINT32_MAX,offset=0,bytes=0;
};
struct AsyncRequest {
    std::uint64_t session=0,launch=0;
    Request read = data_record<Request>();
    std::uint32_t version=async_abi_version;
    AsyncOperation operation=AsyncOperation::Read;
    AsyncPayloadKey payload{};
};
struct alignas(64) AsyncMailbox {
    alignas(64) std::uint64_t want_sequence=0;
    alignas(64) std::uint64_t grant_sequence=0;
    std::uint64_t floor_ns=0;
    AsyncPayloadKey grant{};
    alignas(64) std::uint64_t request_sequence=0;
    AsyncRequest request{};
    alignas(64) std::uint64_t captured_sequence=0;
    alignas(64) std::uint64_t done_sequence=0;
    Completion completion = data_record<Completion>();
    AsyncPayloadKey returned{};
    alignas(64) std::uint64_t consumed_sequence=0; // Notification serial independent of ticket.
    AsyncPayloadKey consumed{};
    alignas(64) std::uint64_t fenced_sequence=0; // Host-proven kernel completion without an explicit ack.
    alignas(64) std::uint32_t terminal=0;
    // Immutable descriptors set by the host before launch.
    std::uint32_t common_version=data_abi_version,version=async_abi_version,mailbox_bytes=0,pool_count=0;
    unsigned char* pool=nullptr;
};
struct AsyncDeviceView {
    AsyncMailbox* mailboxes=nullptr;
    const Range* ranges=nullptr;
    std::uint64_t session=0,launch=0,timeout_ns=0;
    std::uint32_t range_count=0,blocks=0,threads=0,producer_base=0;
    std::uint32_t version=async_abi_version,capabilities=0;
};
struct AsyncProtocolInfo {
    std::uint32_t common_version=data_abi_version,version=async_abi_version;
    std::uint32_t view_bytes=sizeof(AsyncDeviceView),mailbox_bytes=sizeof(AsyncMailbox);
    std::uint32_t capabilities=mapped_payload_capability;
};
struct AsyncAccessTrace {
    std::uint64_t wanted_ns=0,granted_ns=0,floor_ns=0;
    AccessTrace access{};
    std::uint64_t session=0,launch=0,ticket=0;
    std::uint32_t producer=0;
    std::uint64_t address=0;
    std::uint32_t bytes=0,result_slot=UINT32_MAX;
    std::uint64_t result_generation=0;
};
struct AsyncReadLease {
    AsyncPayloadKey key{};
    const unsigned char* data=nullptr;
    AsyncAccessTrace* trace=nullptr;
};
struct AsyncWriteTicket {
    AsyncPayloadKey key{};
    AsyncAccessTrace* trace=nullptr;
    std::uint64_t wanted_ns=0,arrival_ns=0;
};
#if defined(__CUDACC__)
__host__ __device__
#endif
inline bool same_payload(const AsyncPayloadKey& a,const AsyncPayloadKey& b) {
    return a.session==b.session && a.launch==b.launch && a.ticket==b.ticket && a.generation==b.generation &&
           a.producer==b.producer && a.slot==b.slot && a.offset==b.offset && a.bytes==b.bytes;
}
static_assert(sizeof(AsyncDeviceView)==64 && alignof(AsyncDeviceView)==8);
static_assert(offsetof(AsyncMailbox,consumed_sequence)%64==0);
}
