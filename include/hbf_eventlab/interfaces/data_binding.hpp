#pragma once
#include "hbf_eventlab/common/types.hpp"
#include <memory>

namespace hbf_eventlab {
// Membership in Host's recovery store. Copies returned to a caller of find()
// do not keep this membership alive after the entry is evicted.
struct RetentionMembership {};
// Implemented by the byte backend. The core transports ownership and ranges;
// only the concrete backend knows how to materialize a particular source.
class ByteSource {
public:
    virtual ~ByteSource()=default;
    virtual std::uint64_t size() const noexcept=0;
    virtual std::shared_ptr<const RetentionMembership> retention_membership() const noexcept { return {}; }
};

struct ByteSlice {
    std::shared_ptr<const ByteSource> source;
    std::uint64_t offset=0, length=0;
};

struct FragmentBinding {
    GlobalRequestId parent;
    std::uint64_t content=0, request_offset=0;
    ByteSlice slice;
};
class IModelDataPort;
}
