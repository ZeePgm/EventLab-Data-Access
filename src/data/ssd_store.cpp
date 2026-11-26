#include "hbf_eventlab/data/ssd_store.hpp"

namespace hbf_eventlab::data {
namespace {

// DirectFile owns alignment checks, exclusive creation, overlapped I/O and native errors.
// The common executor owns request identities and preserves both native and injected counts.
class SsdMedium final : public ByteMedium {
public:
    std::filesystem::path open(const std::filesystem::path& path, std::uint64_t bytes) override {
        file_ = std::make_unique<DirectFile>(path, bytes);
        info = file_->info();
        return info.final_path;
    }
    void close() noexcept override { file_.reset(); }
    std::shared_ptr<std::uint8_t> make_transfer_buffer() override {
        auto aligned = std::make_shared<AlignedPage>(info.alignment_bytes);
        return std::shared_ptr<std::uint8_t>(aligned, aligned->data());
    }
    std::size_t transfer_granule() const noexcept override { return AlignedPage::size_bytes; }
    std::size_t read(const StoreExtent& extent, StoreRange range, std::uint8_t* dst) override {
        return file_->read(extent.offset() + range.offset, dst, range.bytes);
    }
    std::size_t write(const StoreExtent& extent, StoreRange range, const std::uint8_t* src) override {
        return file_->write(extent.offset() + range.offset, src, range.bytes);
    }
    DirectFileInfo info;

private:
    std::unique_ptr<DirectFile> file_;
};

static_assert(dlu_bytes == AlignedPage::size_bytes);

} // namespace

SsdStore::SsdStore(const std::filesystem::path& path, const SsdConfig& config)
    : ByteStore(path, config, std::make_unique<SsdMedium>()) {}

const DirectFileInfo& SsdStore::info() const noexcept {
    return static_cast<const SsdMedium&>(medium()).info;
}

} // namespace hbf_eventlab::data
