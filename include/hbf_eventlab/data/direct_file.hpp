#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>

namespace hbf_eventlab::data {
class ReadTransferProbe;

enum class DirectFileMode { OpenReadOnly };

struct DirectFileInfo {
    std::filesystem::path final_path;
    std::filesystem::path volume_guid_path;
    std::uint64_t volume_serial = 0;
    std::uint64_t file_bytes = 0;
    std::size_t logical_sector_bytes = 0;
    std::size_t physical_sector_bytes = 0;
    std::size_t handle_alignment_bytes = 0;
    std::size_t alignment_bytes = 0;
};

// Owns one 4096-byte staging buffer. The address meets the actual file
// alignment requirement supplied by the caller.
class AlignedPage {
public:
    static constexpr std::size_t size_bytes = 4096;
    explicit AlignedPage(std::size_t alignment_bytes = size_bytes);
    ~AlignedPage();
    AlignedPage(const AlignedPage&) = delete;
    AlignedPage& operator=(const AlignedPage&) = delete;
    std::uint8_t* data() noexcept { return data_; }
    const std::uint8_t* data() const noexcept { return data_; }

private:
    std::uint8_t* data_ = nullptr;
};

// New files are created exclusively. The read-only constructor opens an
// existing file for independent verification after the writer has closed.
// Each call uses a separate overlapped request and waits for its completion.
class DirectFile {
public:
    DirectFile(const std::filesystem::path& exclusive_path, std::uint64_t file_bytes);
    DirectFile(const std::filesystem::path& existing_path, DirectFileMode mode);
    ~DirectFile();
    DirectFile(const DirectFile&) = delete;
    DirectFile& operator=(const DirectFile&) = delete;

    const DirectFileInfo& info() const noexcept { return info_; }
    std::size_t read(std::uint64_t offset, std::uint8_t* buffer, std::size_t bytes,
                     ReadTransferProbe* probe = nullptr);
    std::size_t write(std::uint64_t offset, const std::uint8_t* buffer, std::size_t bytes);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
    DirectFileInfo info_;
};

} // namespace hbf_eventlab::data
