#pragma once
#include "hbf_eventlab/data/ram_store.hpp"
#include "hbf_eventlab/data/ssd_store.hpp"
#include "ssd_test_support.hpp"

namespace gpu_store_test {
namespace data = hbf_eventlab::data;

inline std::unique_ptr<data::ByteStore> open(const std::string& backend,
        const std::filesystem::path& path, const data::StoreConfig& config) {
    std::size_t pages = 0;
    for (const auto count : config.region_pages) pages += count;
    auto store = data::open_byte_store(backend, "Host", path, config, pages * hbf_eventlab::dlu_bytes);
    if (auto* ssd = dynamic_cast<data::SsdStore*>(store.get())) ssd_test::record(ssd->info(), path);
    return store;
}
}
