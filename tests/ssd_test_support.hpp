#pragma once
#include "hbf_eventlab/data/direct_file.hpp"
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>

namespace ssd_test {
namespace fs = std::filesystem;
using Page = std::array<std::uint8_t, 4096>;

inline void require(bool value, const char* reason) {
    if (!value) throw std::runtime_error(reason);
}

inline Page oracle(const fs::path& dir, const char* name) {
    Page page;
    std::ifstream input(dir / name, std::ios::binary);
    require(bool(input.read(reinterpret_cast<char*>(page.data()), page.size())), "short oracle");
    require(input.peek() == std::char_traits<char>::eof(), "long oracle");
    return page;
}

inline std::string utf8_path(const fs::path& path) {
    const auto encoded = path.u8string();
    return {reinterpret_cast<const char*>(encoded.data()), encoded.size()};
}

inline void record(const hbf_eventlab::data::DirectFileInfo& info, const fs::path& file) {
    auto record_path = file;
    record_path += ".volume.tsv";
    std::ofstream out(record_path);
#ifdef __linux__
    out << "path\tbytes\tdevice_id\tinode\tmemory_alignment_bytes\toffset_alignment_bytes\n"
        << utf8_path(info.final_path) << '\t' << info.file_bytes << '\t' << info.device_id << '\t'
        << info.inode << '\t' << info.memory_alignment_bytes << '\t' << info.offset_alignment_bytes << '\n';
#else
    out << utf8_path(info.final_path) << '\t' << utf8_path(info.volume_guid_path) << '\t'
        << info.file_bytes << '\t' << info.logical_sector_bytes << '\t' << info.physical_sector_bytes
        << '\t' << info.handle_alignment_bytes << '\t' << info.alignment_bytes << '\t'
        << info.volume_serial << '\n';
#endif
    out.close();
    require(bool(out), "writing file-handle identity");
}

inline fs::path fresh_file(const fs::path& root, const std::string& scenario) {
    require(!scenario.empty() && scenario.find_first_not_of(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == std::string::npos,
        "scenario must be a plain directory name");
    fs::create_directories(root);
    const auto serial = std::chrono::system_clock::now().time_since_epoch().count();
    auto run = root / (scenario + "-" + std::to_string(serial) + "-" + std::to_string(std::random_device{}()));
    require(fs::create_directory(run), "fresh run directory required");
    auto file = run / "backing.bin";
    std::cout << "backing=" << utf8_path(file) << std::endl;
    return file;
}
} // namespace ssd_test
