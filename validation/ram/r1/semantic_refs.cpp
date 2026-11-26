#include "hbf_eventlab/data/ssd_store.hpp"
#include "read_test_support.hpp"
#include <chrono>
#include <system_error>

#define NOMINMAX
#include <windows.h>

namespace fs = std::filesystem;
using namespace hbf_eventlab::data;
using ssd_test::require;

static void witness(const fs::path& output, const fs::path& fixture) {
    const auto input = ssd_test::oracle(fixture, "page-0-v17.bin");
    const auto file = output / "backing.bin";
    std::ofstream rows(output / "references.tsv");
    rows << "host_ns\tevent\tsession\tjob\tsource_slot\tsource_gen\tdestination_slot\tdestination_gen\n";
    std::uint64_t dest_offset = 0;
    {
        SsdConfig cfg;
        cfg.region_pages = {1, 0, 1, 0, 0};
        cfg.jobs = cfg.buffers = cfg.working_pages = 1;
        SsdStore store(file, cfg);
        ssd_test::record(store.info(), file);
        auto src = store.allocate(SsdRegion::InputRetention).value();
        auto dst = store.allocate(SsdRegion::Nand).value();
        dest_offset = dst.offset();
        require(store.wait(store.try_write(src, input.data()).value()).status == SsdStatus::Ok, "seed failed");
        const auto source = src.id(), destination = dst.id();
        store.pause_after_issue(true);
        const auto job = store.try_copy(src, dst).value();
        auto log = [&](const char* event, ExtentId a, ExtentId b) {
            rows << std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count() << '\t' << event
                << '\t' << job.session << '\t' << job.generation << '\t' << a.slot << '\t' << a.generation
                << '\t' << b.slot << '\t' << b.generation << '\n';
        };
        require(store.wait_issued(job), "worker did not issue");
        log("issued-before-native", source, destination);
        // Worker now owns both extents. Drop the only client references, then ask for each exhausted pool.
        src = {};
        dst = {};
        require(!store.allocate(SsdRegion::InputRetention) && !store.allocate(SsdRegion::Nand) &&
                !store.try_take(job), "copy lost source/destination before release");
        log("client-dropped-both-reuse-refused", source, destination);
        log("release-worker", source, destination);
        store.pause_after_issue(false);
        auto result = store.wait(job);
        require(result.status == SsdStatus::Ok, "copy completion failed");
        log("taken-once", source, destination);
        bool stale = false;
        try { (void)store.try_take(job); }
        catch (const std::invalid_argument&) { stale = true; }
        require(stale, "duplicate completion accepted");
        src = store.allocate(SsdRegion::InputRetention).value();
        dst = store.allocate(SsdRegion::Nand).value();
        require(src.id().slot == source.slot && src.id().generation > source.generation &&
                dst.id().slot == destination.slot && dst.id().generation > destination.generation,
                "dead extent generation survived reuse");
        log("new-generation", src.id(), dst.id());
    }
    // Independent, real Windows error on DirectFile::read: a separate read handle locks just this new file.
    HANDLE locker = CreateFileW(file.c_str(), GENERIC_READ, FILE_SHARE_READ, nullptr, OPEN_EXISTING,
                                FILE_ATTRIBUTE_NORMAL, nullptr);
    require(locker != INVALID_HANDLE_VALUE, "cannot open read-only lock handle");
    OVERLAPPED range{};
    range.Offset = static_cast<DWORD>(dest_offset);
    require(LockFileEx(locker, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 4096, 0, &range),
            "cannot lock exclusive destination byte range");
    DirectFile reader(file, DirectFileMode::OpenReadOnly);
    AlignedPage page(reader.info().alignment_bytes);
    int code = 0;
    try { (void)reader.read(dest_offset, page.data(), 4096); }
    catch (const std::system_error& e) { code = e.code().value(); }
    require(UnlockFileEx(locker, 0, 4096, 0, &range), "unlock failed");
    require(CloseHandle(locker), "lock handle did not close");
    require(code == ERROR_LOCK_VIOLATION, "native read did not observe ERROR_LOCK_VIOLATION");
    require(reader.read(dest_offset, page.data(), 4096) == 4096 &&
            std::equal(input.begin(), input.end(), page.data()), "reopen/released full page differs");
    std::ofstream bytes(output / "reopened-page.bin", std::ios::binary);
    bytes.write(reinterpret_cast<const char*>(page.data()), 4096);
    require(bool(bytes), "cannot save full returned page");
    std::cout << "native-error operation=DirectFile::read win32=" << code
              << " offset=" << dest_offset << " injected=0 after_unlock_read=4096\n";
}

static void admission(const fs::path& output, const fs::path& fixture) {
    using namespace hbf_eventlab;
    const auto page = ssd_test::oracle(fixture, "page-0-v17.bin");
    ssd_read_test::Session s(output / "admission.bin", 1, ReadLimits{1, 8});
    s.write(1, 0, page.data(), page.size());
    s.committed(1);
    auto first = s.read(2, 0, 128);
    s.submit(first);
    ssd_read_test::check_bytes(s.result(2), page.data(), 128);
    auto second = s.read(3, 128, 128);
    std::ofstream rows(output / "admission.tsv");
    rows << "event\tparent\tinput_tick\tnow\tmodel_handoffs\tmodel_accepted\textents\tjobs\tbuffers\tcallback_count\n";
    auto log = [&](const char* state) {
        const auto& stats = s.sim.device().statistics();
        const auto used = s.store.usage();
        const auto callback = s.callbacks.find(second.id);
        rows << state << '\t' << second.id.value << '\t' << second.not_before.value
             << '\t' << s.sim.now().value << '\t' << stats.handoffs << '\t' << stats.accepted
             << '\t' << used.extents << '\t' << used.jobs << '\t' << used.buffers
             << '\t' << (callback == s.callbacks.end() ? 0 : callback->second) << '\n';
    };
    log("offered");
    require(s.sim.try_submit(second).disposition == InputDisposition::Backpressured, "result limit failed");
    log("backpressured");
    s.consume(2);
    require(s.sim.try_submit(second).disposition == InputDisposition::Registered, "second attempt failed");
    log("registered");
    const auto& result = s.result(3);
    ssd_read_test::check_bytes(result, page.data() + 128, 128);
    require(result.fragments.size()==2, "two-sector read lost a fragment");
    std::ofstream actual(output / "parent3.bin", std::ios::binary);
    actual.write(reinterpret_cast<const char*>(result.bytes.data()), result.bytes.size());
    s.consume(3);
    log("consumed");
}

int main(int argc, char** argv) try {
    if (argc != 3 || !fs::create_directory(fs::path(argv[1]))) throw std::runtime_error("fresh output required");
    witness(argv[1], argv[2]);
    admission(argv[1], argv[2]);
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
