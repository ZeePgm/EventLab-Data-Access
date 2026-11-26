#include "hbf_eventlab/data/ssd_store.hpp"
#include "hbf_eventlab/data/direct_file.hpp"
#ifndef R0_CONCRETE_BASELINE
#include "hbf_eventlab/data/byte_store.hpp"
#endif
#define NOMINMAX
#include <windows.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <system_error>

namespace fs = std::filesystem;
using namespace hbf_eventlab::data;
using Page = std::array<std::uint8_t, 4096>;
#ifdef R0_CONCRETE_BASELINE
using Port = SsdStore;
#else
using Port = ByteStore;
#endif

namespace {
void check(bool value, const char* message) {
    if (!value) throw std::runtime_error(message);
}

std::int64_t ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

Page input(const fs::path& dir, unsigned i) {
    const auto name = "object-" + std::to_string(1 + i / 4) + "-v" + std::to_string(17 + i / 2 % 2) + ".bin";
    std::ifstream file(dir / name, std::ios::binary);
    file.seekg(4096 * (i % 2));
    Page data;
    check(bool(file.read(reinterpret_cast<char*>(data.data()), data.size())), "short fixture read");
    return data;
}

void volume(const DirectFileInfo& info, const fs::path& dir) {
    std::ofstream out(dir / "volume.tsv");
    out << "path\tvolume\tcapacity\tlogical\tphysical\thandle_alignment\talignment\tserial\n"
        << info.final_path.u8string() << '\t' << info.volume_guid_path.u8string() << '\t'
        << info.file_bytes << '\t' << info.logical_sector_bytes << '\t' << info.physical_sector_bytes << '\t'
        << info.handle_alignment_bytes << '\t' << info.alignment_bytes << '\t' << info.volume_serial << '\n';
    check(bool(out), "write handle identity");
}

void require_ok(Port& port, SsdJob job, std::uint8_t* bytes = nullptr, std::size_t capacity = 0) {
    auto result = port.wait(job, bytes, capacity);
    check(result.status == SsdStatus::Ok && result.actual_bytes == 4096 && result.expected_bytes == 4096,
          "page did not complete successfully");
}

void roundtrip(const fs::path& dir, const fs::path& fixtures) {
    auto backing = dir / "backing.bin";
    SsdConfig config;
    config.region_pages = {0,0,8,0,1};
    config.jobs = config.buffers = config.working_pages = 2;
    {
        SsdStore disk(backing, config);
        volume(disk.info(), dir);
        Port& port = disk;
        std::array<SsdExtent, 8> pages;
        for (auto& page : pages) page = port.allocate(SsdRegion::Nand).value();
        auto destination = port.allocate(SsdRegion::Temporary).value();
        std::ofstream observed(dir / "through-port.bin", std::ios::binary);
        for (unsigned i : {7u,0u,3u,4u,1u,6u,2u,5u}) {
            auto data = input(fixtures, i);
            auto write = port.try_write(pages.at(i), data.data()).value();
            data.fill(0);
            require_ok(port, write);
        }
        for (auto& source : pages) {
            Page result{};
            require_ok(port, port.try_read(source).value(), result.data(), result.size());
            observed.write(reinterpret_cast<const char*>(result.data()), result.size());
        }
        check(bool(observed), "write observed readback");
        auto source_id = pages[7].id();
        auto dest_id = destination.id();
        std::ofstream ownership(dir / "ownership.tsv");
        ownership << "event\twall_ns\tsession\tjob\tsource_slot\tsource_gen\tdest_slot\tdest_gen\n";
        port.pause_after_issue(true);
        auto copy = port.try_copy(pages[7], destination).value();
        auto event = [&](const char* name) {
            ownership << name << '\t' << ns() << '\t' << copy.session << '\t' << copy.generation << '\t'
                      << source_id.slot << '\t' << source_id.generation << '\t' << dest_id.slot << '\t'
                      << dest_id.generation << '\n';
        };
        check(port.wait_issued(copy), "copy did not issue");
        pages[7] = {}; destination = {};
        check(!port.allocate(SsdRegion::Nand) && !port.allocate(SsdRegion::Temporary),
              "copy allowed an in-flight allocation to be reused");
        event("issued-both-owners-dropped-reuse-refused");
        event("gate-release");
        port.pause_after_issue(false);
        require_ok(port, copy);
        event("taken");
        bool duplicate = false;
        try { port.try_take(copy); } catch (const std::invalid_argument&) { duplicate = true; }
        check(duplicate, "duplicate copy take accepted");
        auto next_source = port.allocate(SsdRegion::Nand).value().id();
        auto next_dest = port.allocate(SsdRegion::Temporary).value().id();
        check(next_source.slot == source_id.slot && next_source.generation > source_id.generation &&
              next_dest.slot == dest_id.slot && next_dest.generation > dest_id.generation, "wrong renewed identity");
        event("source-and-destination-reused-new-generations");
        check(bool(ownership), "write ownership witness");
        port.close();
    }
    // Reopen without the store and read every physical page, including first and last.
    DirectFile reopened(backing, DirectFileMode::OpenReadOnly);
    AlignedPage buffer(reopened.info().alignment_bytes);
    std::ofstream output(dir / "reopened.bin", std::ios::binary);
    for (unsigned i = 0; i != 9; ++i) {
        check(reopened.read(i * 4096, buffer.data(), 4096) == 4096, "short reopened page");
        output.write(reinterpret_cast<const char*>(buffer.data()), 4096);
    }
    check(bool(output), "write independent readback");
    unsigned alignment_rejections = 0;
    for (unsigned n = 0; n < 3; ++n) {
        try {
            reopened.read(n == 0 ? 1 : 0, buffer.data() + (n == 1 ? 1 : 0), n == 2 ? 4095 : 4096);
        } catch (const std::invalid_argument&) { ++alignment_rejections; }
    }
    check(alignment_rejections == 3, "alignment not enforced");
    std::cout << "alignment_rejections=" << alignment_rejections << "\n";
}

// A separate file object may read the closed writer's backing, then lock a byte range.
// The independent DirectFile::read reaches ReadFile/GetOverlappedResult and receives
// a real sharing error from Windows. No fault flag is used for this action.
void locked_read(const fs::path& dir) {
    auto backing = dir / "backing.bin";
    { DirectFile writer(backing, 4096); volume(writer.info(), dir); }
    DirectFile reader(backing, DirectFileMode::OpenReadOnly);
    AlignedPage dest(reader.info().alignment_bytes);
    HANDLE handle = CreateFileW(backing.c_str(), GENERIC_READ, FILE_SHARE_READ, nullptr, OPEN_EXISTING, 0, nullptr);
    check(handle != INVALID_HANDLE_VALUE, "lock file handle");
    OVERLAPPED range{};
    if (!LockFileEx(handle, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 4096, 0, &range)) {
        auto code = GetLastError(); CloseHandle(handle);
        throw std::system_error(static_cast<int>(code), std::system_category(), "LockFileEx");
    }
    std::error_code actual;
    try { reader.read(0, dest.data(), 4096); }
    catch (const std::system_error& error) {
        actual = error.code();
        std::cout << "native_exception=" << error.what() << "\n";
    }
    auto unlocked = UnlockFileEx(handle, 0, 4096, 0, &range);
    CloseHandle(handle);
    check(unlocked, "failed to unlock owned range");
    check(actual.category() == std::system_category() && actual.value() == ERROR_LOCK_VIOLATION,
          "expected genuine ERROR_LOCK_VIOLATION from the real read");
    check(reader.read(0, dest.data(), 4096) == 4096, "read after unlock failed");
    std::cout << "native_error=" << actual.value() << " bytes_after_unlock=4096\n";
}

void injected(const fs::path& dir, const fs::path& fixtures, const std::string& test) {
    SsdConfig cfg;
    SsdStore disk(dir / "backing.bin", cfg);
    volume(disk.info(), dir);
    Port& port = disk;
    auto data = input(fixtures, 0);
    auto extent = port.allocate(SsdRegion::Nand).value();
    require_ok(port, port.try_write(extent, data.data()).value());
    bool writing = test == "short-write";
    auto fault = test == "error" ? SsdFault::Error : writing ? SsdFault::ShortWrite : SsdFault::ShortRead;
    auto job = writing ? port.try_write(extent, data.data(), 4096, 0, fault).value()
                       : port.try_read(extent, 4096, 0, fault).value();
    auto r = port.wait(job);
    check(r.status == (fault == SsdFault::Error ? SsdStatus::Error : SsdStatus::ShortIo) &&
          r.actual_bytes == (fault == SsdFault::Error ? 0 : 2048) && r.expected_bytes == 4096 &&
          r.system_error != 0 && port.stop_reason() && port.stop_reason()->status == r.status,
          "terminal job lost fault layer or byte count");
    port.close();
    std::cout << "job=" << job.generation << " expected_bytes=" << r.expected_bytes
              << " actual_bytes=" << r.actual_bytes << " system_error=" << r.system_error << "\n";
}
}

int main(int argc, char** argv) {
    try {
        check(argc == 4, "CASE NEW_OUTPUT FIXTURES required");
        std::string test = argv[1];
        fs::path dir = argv[2], fixtures = argv[3];
        check(fs::create_directory(dir), "output already exists");
        if (test == "bytes") roundtrip(dir, fixtures);
        else if (test == "locked-read") locked_read(dir);
        else if (test == "short-write" || test == "short-read" || test == "error") injected(dir, fixtures, test);
        else throw std::invalid_argument("unknown case");
    } catch (const std::exception& error) {
        std::cerr << error.what() << "\n"; return 1;
    }
    return 0;
}
