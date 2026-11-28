#include "hbf_eventlab/data/direct_file.hpp"
#include "hbf_eventlab/data/ssd_store.hpp"
#include "ssd_test_support.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#ifdef __linux__
#include <fcntl.h>
#include <unistd.h>
#endif

namespace fs = std::filesystem;
namespace data = hbf_eventlab::data;
void test_pending_snapshot_order(const fs::path&, const fs::path&);

namespace {
using namespace data;
using ssd_test::Page;
using ssd_test::require;
using ssd_test::oracle;
using ssd_test::record;
constexpr std::array regions{SsdRegion::InputRetention, SsdRegion::Pending, SsdRegion::Nand,
                             SsdRegion::Cache, SsdRegion::Temporary};

template<class Error = std::exception, class F> void rejected(F action, const char* reason) {
    try { action(); } catch (const Error&) { return; }
    throw std::runtime_error(reason);
}

SsdConfig limits(std::size_t jobs = 2, std::size_t buffers = 2) {
    SsdConfig config;
    config.region_pages.fill(1);
    config.jobs = jobs;
    config.buffers = buffers;
    return config;
}

void expect_disk_page(DirectFile& file, std::size_t disk_page, const Page& expected) {
    AlignedPage actual(file.info().alignment_bytes);
    require(file.read(disk_page * 4096, actual.data(), 4096) == 4096, "short independent read");
    require(std::equal(expected.begin(), expected.end(), actual.data()), "independent physical page mismatch");
}

void file_contract(const fs::path& file, const fs::path& fixtures) {
    constexpr auto page = AlignedPage::size_bytes;
    const auto expected = oracle(fixtures, "page-0-v17.bin");
    const auto invalid = file.parent_path() / "invalid.bin";
    rejected<std::invalid_argument>([&]{ DirectFile empty(invalid, 0); }, "zero capacity accepted");
    rejected<std::invalid_argument>([&]{ DirectFile overflow(invalid, std::numeric_limits<std::uint64_t>::max()); },
                                    "unrepresentable capacity accepted");
    rejected([&]{ DirectFile missing(invalid, DirectFileMode::OpenReadOnly); }, "opened missing file");
    require(!fs::exists(invalid), "failed open left a backing file");
    {
        DirectFile created(file, page);
        AlignedPage buffer(created.info().alignment_bytes);
        std::copy(expected.begin(), expected.end(), buffer.data());
        require(created.write(0, buffer.data(), page) == page, "initial write was short");
        rejected([&]{ DirectFile duplicate(file, page); }, "exclusive open replaced existing bytes");
        rejected<std::out_of_range>([&]{ created.write(page, buffer.data(), page); }, "out-of-range write accepted");
        const auto offset = std::numeric_limits<std::uint64_t>::max() - (page - 1);
        rejected<std::out_of_range>([&]{ created.read(offset, buffer.data(), page); }, "wrapping read accepted");
        if (created.info().offset_alignment_bytes > 1) {
            rejected<std::invalid_argument>([&]{ DirectFile misaligned(invalid, page - 1); }, "unaligned capacity accepted");
            require(!fs::exists(invalid), "failed allocation left a backing file");
        }
    }
    {
        DirectFile reader(file, DirectFileMode::OpenReadOnly);
        AlignedPage buffer(reader.info().alignment_bytes);
        rejected<std::logic_error>([&]{ reader.write(0, buffer.data(), page); }, "read-only backing accepted a write");
        expect_disk_page(reader, 0, expected);
    }
#ifdef __linux__
    // st_blocks can include extents beyond EOF; these do not cover the hole at byte zero.
    const auto sparse = file.parent_path() / "sparse.bin";
    const int fd = ::open(sparse.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
    require(fd >= 0, "could not create sparse-file fixture");
    const bool prepared = ::ftruncate(fd, page) == 0 && ::fallocate(fd, FALLOC_FL_KEEP_SIZE, 2 * page, page) == 0;
    const int closed = ::close(fd);
    require(prepared && closed == 0, "could not reserve sparse-file blocks beyond EOF");
    rejected([&]{ DirectFile holes(sparse, DirectFileMode::OpenReadOnly); }, "reopened an unallocated range");

    // The reader retains its original capacity. Shortening this private test
    // file makes the real pread return first a short prefix and then EOF.
    const auto short_file = file.parent_path() / "short-read.bin";
    {
        DirectFile created(short_file, page);
        AlignedPage buffer(created.info().alignment_bytes);
        std::copy(expected.begin(), expected.end(), buffer.data());
        require(created.write(0, buffer.data(), page) == page, "short-read setup failed");
    }
    DirectFile reader(short_file, DirectFileMode::OpenReadOnly);
    AlignedPage buffer(reader.info().alignment_bytes);
    fs::resize_file(short_file, page / 2);
    require(reader.read(0, buffer.data(), page) == page / 2 &&
            std::equal(expected.begin(), expected.begin() + page / 2, buffer.data()),
            "native short read did not preserve count and prefix");
    fs::resize_file(short_file, 0);
    require(reader.read(0, buffer.data(), page) == 0, "native EOF did not return zero");
#endif
}

void completed(SsdStore& store, const SsdJob& job) {
    const auto result = store.wait(job);
    require(result.status == SsdStatus::Ok && result.actual_bytes == result.expected_bytes,
            "incomplete successful transfer");
}

void round_trip(const fs::path& file, const fs::path& fixtures) {
    auto a = oracle(fixtures, "page-0-v17.bin");
    auto b = oracle(fixtures, "page-0-v18.bin");
    auto c = oracle(fixtures, "page-1-v17.bin");
    std::array<Page, 5> expected{a,b,c,b,a};
    {
        SsdStore store(file, limits());
        std::array<SsdExtent, 5> extents;
        for (std::size_t i = 0; i < regions.size(); ++i) {
            extents[i] = store.allocate(regions[i]).value();
            Page caller = expected[i];
            auto job = store.try_write(extents[i], caller.data()).value();
            caller.fill(0xff);
            completed(store, job);
            Page actual{};
            auto read = store.try_read(extents[i]).value();
            require(store.wait(read, actual.data(), actual.size()).status == SsdStatus::Ok &&
                    actual == expected[i], "component write/read mismatch");
        }
        completed(store, store.try_copy(extents[2], extents[4]).value());
        expected[4] = c;
        store.close();
    }
    DirectFile reopened(file, DirectFileMode::OpenReadOnly);
    for (std::size_t i = 0; i < expected.size(); ++i) expect_disk_page(reopened, i, expected[i]);
    std::cout << "five region reads and five independent reopen comparisons; NAND to temporary copy\n";
}

void sentinels(const fs::path& file, const fs::path& fixtures) {
    std::array<Page, 5> expected;
    for (std::size_t i = 0; i < regions.size(); ++i) {
        auto& p = expected[i];
        p.fill(static_cast<std::uint8_t>(29 + 18 * i));
        p.front() = static_cast<std::uint8_t>(201 + i);
        p.back() = static_cast<std::uint8_t>(127 - i);
    }
    {
        SsdStore store(file, limits());
        std::array<SsdExtent, 5> extents;
        for (std::size_t i = 0; i < regions.size(); ++i) {
            extents[i] = store.allocate(regions[i]).value();
            require(extents[i].offset() == i * 4096, "unexpected partition offset");
            completed(store, store.try_write(extents[i], expected[i].data()).value());
        }
        for (auto bad : {std::size_t{1}, std::size_t{4096}, std::numeric_limits<std::size_t>::max()}) {
            rejected([&]{store.try_write(extents[2], expected[0].data(), 4096, bad);}, "extent overflow admitted");
            rejected([&]{store.try_read(extents[2], 4096, bad);}, "read crossed region");
        }
        require(!store.allocate(SsdRegion::Nand), "allocator spilled into adjacent region");
        expected[2] = oracle(fixtures, "page-0-v18.bin");
        completed(store, store.try_write(extents[2], expected[2].data()).value());
        store.close();
    }
    DirectFile reopened(file, DirectFileMode::OpenReadOnly);
    for (std::size_t i = 0; i < expected.size(); ++i) expect_disk_page(reopened, i, expected[i]);
    std::cout << "six invalid transfers rejected; verified five independent ranges including endpoints\n";
}

void alignment_errors(const fs::path& file, const fs::path& fixtures) {
    auto bytes = oracle(fixtures, "page-0-v17.bin");
    {
        DirectFile native(file, 8192);
        const auto& info = native.info();
        require(info.alignment_bytes && 4096 % info.alignment_bytes == 0, "unsupported direct 4K alignment");
        alignas(4096) std::array<std::uint8_t, 8192> buffer{};
        if (info.memory_alignment_bytes > 1)
            rejected<std::invalid_argument>([&]{native.write(0, buffer.data()+1, 4096);}, "unaligned pointer accepted");
        if (info.offset_alignment_bytes > 1) {
            rejected<std::invalid_argument>([&]{native.read(1, buffer.data(), 4096);}, "unaligned offset accepted");
            rejected<std::invalid_argument>([&]{native.write(0, buffer.data(), 4095);}, "unaligned length accepted");
        }
        rejected<std::out_of_range>([&]{native.read(8192, buffer.data(), 4096);}, "out-of-file read accepted");
        rejected([&]{DirectFile duplicate(file, 4096);}, "existing file replaced");
    }
    for (auto fault : {SsdFault::ShortRead, SsdFault::ShortWrite, SsdFault::Error}) {
        auto subdir = file.parent_path() / ("fault-" + std::to_string(static_cast<int>(fault)));
        require(fs::create_directory(subdir), "fault directory already in use");
        auto target = subdir / "backing.bin";
        SsdStore store(target, limits());
        record(store.info(), target);
        auto extent = store.allocate(SsdRegion::Pending).value();
        completed(store, store.try_write(extent, bytes.data()).value());
        const auto job = fault == SsdFault::ShortRead ? store.try_read(extent, 4096, 0, fault) :
                                                       store.try_write(extent, bytes.data(), 4096, 0, fault);
        const auto result = store.wait(job.value());
        if (fault == SsdFault::Error) {
            require(result.status == SsdStatus::Error && result.system_error, "missing error diagnostics");
        } else {
            require(result.status == SsdStatus::ShortIo && result.actual_bytes > 0 &&
                    result.actual_bytes < result.expected_bytes,
                    "short completion reported success");
        }
        store.close();
        auto usage = store.usage();
        require(usage.jobs == 0 && usage.buffers == 0, "fault leaked transient quota");
    }
    std::cout << "alignment and exclusive-open checks; injected short read, short write, backend error\n";
}

void cancelled_step(const fs::path& parent, const Page& original, const Page& replacement) {
    auto dir = parent / "cancelled-step";
    require(fs::create_directory(dir), "fresh step cancellation directory required");
    auto file = dir / "backing.bin";
    {
        SsdStore store(file, limits(2,2));
        record(store.info(), file);
        auto target = store.allocate(SsdRegion::Nand).value();
        auto other = store.allocate(SsdRegion::Temporary).value();
        completed(store, store.try_write(target, original.data()).value());
        store.pause();
        store.pause_after_issue(true);
        auto issued = store.try_write(other, original.data()).value();
        store.step();
        require(store.wait_issued(issued), "first job did not reach physical data gate");
        auto withdrawn = store.try_write(target, replacement.data()).value();
        store.step();
        require(store.cancel(withdrawn) && store.wait(withdrawn).status == SsdStatus::Cancelled,
                "queued step-authorized write not cancelled");
        auto later = store.try_write(target, replacement.data()).value();
        require(later.slot == withdrawn.slot && later.generation != withdrawn.generation,
                "test did not reuse the cancelled job slot");
        store.pause_after_issue(false);
        completed(store, issued);
        store.wait_dispatch_idle();
        require(!store.try_take(later), "new job executed on the cancelled job's step");
        require(store.cancel(later) && store.wait(later).status == SsdStatus::Cancelled,
                "new generation did not remain cancellable before issuing");
        store.close();
    }
    DirectFile reopened(file, DirectFileMode::OpenReadOnly);
    expect_disk_page(reopened, 2, original);
}

void quota(const fs::path& file, const fs::path& fixtures) {
    auto a = oracle(fixtures, "page-0-v17.bin");
    auto b = oracle(fixtures, "page-0-v18.bin");
    cancelled_step(file.parent_path(), a, b);
    auto config = limits(2,1);
    config.paused = true;
    {
        SsdStore store(file, config);
        auto retained = store.allocate(SsdRegion::Nand).value();
        auto owner = store.allocate(SsdRegion::Pending);
        auto old = owner->id();
        auto job = store.try_write(*owner, a.data()).value();
        require(!store.try_read(retained), "buffer exhaustion did not apply backpressure");
        owner.reset();
        require(!store.allocate(SsdRegion::Pending), "released location before actual action");
        store.resume();
        completed(store, job);
        owner = store.allocate(SsdRegion::Pending);
        require(owner && owner->id().slot == old.slot && owner->id().generation != old.generation,
                "released location did not get new generation");
        store.pause();
        auto cancelled = store.try_write(retained, b.data()).value();
        store.cancel(cancelled);
        require(store.wait(cancelled).status == SsdStatus::Cancelled, "queued cancel did not terminate");
        store.pause_after_issue(true);
        auto issued = store.try_write(*owner, b.data()).value();
        store.resume();
        require(store.wait_issued(issued), "issued job did not reach its physical data gate");
        owner.reset();
        store.cancel(issued);
        require(!store.allocate(SsdRegion::Pending), "issued cancellation released extent before actual completion");
        store.pause_after_issue(false);
        require(store.wait(issued).status == SsdStatus::Cancelled, "issued cancel not recorded");
        auto close_job = store.try_write(retained, a.data()).value();
        store.close();
        completed(store, close_job);
        auto used = store.usage(), peak = store.peak();
        require(peak.jobs <= config.jobs && peak.buffers == 1 && peak.extents == 2, "exceeded quota");
        require(used.jobs == 0 && used.buffers == 0 && used.extents == 1, "quiescence ownership mismatch");
        std::cout << "peak jobs=" << peak.jobs << " buffers=" << peak.buffers << " extents=" << peak.extents
                  << "; outstanding jobs=0 buffers=0 retained NAND owners=1\n";
    }
    DirectFile reopened(file, DirectFileMode::OpenReadOnly);
    expect_disk_page(reopened, 2, a);
    expect_disk_page(reopened, 1, b);

    auto dir = file.parent_path() / "job-capacity";
    require(fs::create_directory(dir), "fresh job-capacity directory required");
    auto target = dir / "backing.bin";
    auto one_job = limits(1,2);
    SsdStore limited(target, one_job);
    record(limited.info(), target);
    auto extent = limited.allocate(SsdRegion::InputRetention).value();
    auto lane = limited.try_reserve_lane();
    require(lane && !limited.try_write(extent, a.data()), "reserved job unavailable to its owner");
    auto write = limited.try_write(*lane, extent, a.data()).value();
    completed(limited, write);
    require(!limited.try_read(extent), "lane returned job capacity before release");
    lane.reset();
    auto read = limited.try_read(extent).value();
    limited.close();
    Page output{};
    rejected([&]{limited.wait(read, output.data(), 63);}, "read completion accepted undersized target");
    require(limited.wait(read, output.data(), output.size()).status == SsdStatus::Ok && output == a,
            "released job could not be retried through close");
    require(limited.usage().jobs == 0 && limited.peak().jobs == 1, "job reservation leak");
}
}

void record_ssd_volume(const data::DirectFileInfo& info, const fs::path& file) {
    record(info, file);
}

int main(int argc, char** argv) {
    try {
        if (argc != 4) throw std::invalid_argument("scenario, dedicated SSD root and oracle directory required");
        const std::string scenario = argv[1];
        const fs::path base = argv[2], fixture = argv[3];
        auto file = ssd_test::fresh_file(base, scenario);
        if (scenario == "ssd_round_trip") round_trip(file, fixture);
        else if (scenario == "ssd_file_contract") file_contract(file, fixture);
        else if (scenario == "ssd_region_sentinels") sentinels(file, fixture);
        else if (scenario == "ssd_alignment_short_io") alignment_errors(file, fixture);
        else if (scenario == "pending_snapshot_order") test_pending_snapshot_order(file, fixture);
        else if (scenario == "ssd_quota_drain") quota(file, fixture);
        else throw std::invalid_argument("unknown scenario");
        DirectFile verified(file, DirectFileMode::OpenReadOnly);
        record(verified.info(), file);
        return 0;
    } catch (const std::exception& failure) {
        std::cerr << failure.what() << '\n';
        return 1;
    }
}
