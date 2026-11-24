#include "hbf_eventlab/data/pending_store.hpp"
#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>

using namespace hbf_eventlab;
using namespace hbf_eventlab::data;

void record_ssd_volume(const DirectFileInfo&, const std::filesystem::path&);

namespace {
using Page = std::array<std::uint8_t, dlu_bytes>;

void require(bool ok, const char* reason) {
    if (!ok) throw std::runtime_error(reason);
}

Page frozen_page(const std::filesystem::path& oracle_dir) {
    std::ifstream source(oracle_dir / "page-0-v17.bin", std::ios::binary);
    Page bytes{};
    require(source.read(reinterpret_cast<char*>(bytes.data()), bytes.size()).good(), "missing frozen Pending oracle");
    require(source.peek() == std::char_traits<char>::eof(), "invalid frozen Pending oracle size");
    return bytes;
}

void dirty_after_close(const std::filesystem::path& parent, const Page& fixture) {
    const auto dir = parent / "closed-pending";
    require(std::filesystem::create_directory(dir), "fresh close test directory required");
    const auto file = dir / "backing.bin";
    SsdStore store(file, {});
    record_ssd_volume(store.info(), file);
    auto page = PendingPage::try_open(store);
    require(bool(page), "could not reserve a DLU before close");
    page->accept_fragment(5, fixture.data() + 5 * 64, 64);
    store.close();
    page->flush();
    page->drain();
    const auto& failure = page->failure();
    require(failure && failure->origin == PendingFailureOrigin::StoreClosed &&
                failure->status == SsdStatus::Cancelled && !failure->cause && !page->in_flight_job() &&
                !page->ready_mask(), "dirty page retried or reported ready after store close");
    page.reset();
    const auto used = store.usage();
    require(!used.extents && !used.jobs && !used.buffers, "closed dirty DLU retained resources");
}
}

void test_pending_snapshot_order(const std::filesystem::path& backing_file,
                                 const std::filesystem::path& oracle_dir) {
    const Page fixture = frozen_page(oracle_dir);
    Page first_expected{}, final_expected{};
    std::copy_n(fixture.begin(), 64, first_expected.begin());
    std::copy_n(fixture.begin(), 128, final_expected.begin());
    require(first_expected != final_expected, "fixture must distinguish snapshots");
    dirty_after_close(backing_file.parent_path(), fixture);
    std::uint64_t pending_offset = 0;
    {
        SsdConfig config;
        config.jobs = config.buffers = 2;
        config.paused = true;
        SsdStore store(backing_file, config);
        {
            auto cancelled = PendingPage::try_open(store);
            require(bool(cancelled), "failed to reserve DLU for cancellation");
            cancelled->accept_fragment(63, fixture.data() + 63 * 64, 64);
            cancelled->flush();
            require(store.cancel(*cancelled->in_flight_job()), "could not cancel queued Pending write");
            cancelled->drain();
            require(cancelled->failure() && cancelled->failure()->status == SsdStatus::Cancelled &&
                        cancelled->ready_mask() == 0 && !cancelled->in_flight_job(),
                    "cancelled snapshot published its mask or retried a failed write");
        }
        auto pending = PendingPage::try_open(store);
        require(bool(pending), "failed to reserve first DLU");
        require(!PendingPage::try_open(store), "second DLU used occupied Pending extent");
        pending_offset = pending->extent().offset();

        Page input = fixture;
        pending->accept_fragment(0, input.data(), 64);
        pending->flush();
        require(pending->in_flight_mask() == 1 && pending->ready_mask() == 0, "wrong initial snapshot");
        store.pause_after_issue(true);
        store.step();
        require(store.wait_issued(*pending->in_flight_job()), "S1 did not reach the physical action gate");

        // Order a physical read between writes to expose a mutation of S1's
        // issued buffer even when the eventual S2 happens to be correct.
        auto intermediate_read = store.try_read(pending->extent());
        require(bool(intermediate_read), "failed to queue the intermediate SSD read");
        pending->accept_fragment(1, input.data() + 64, 64);
        input.fill(0xee);
        pending->flush();
        require(pending->received_mask() == 3 && pending->in_flight_mask() == 1 && pending->ready_mask() == 0,
                "S2 overtook an issued S1 or announced bytes before the data action");

        store.pause_after_issue(false);
        pending->wait_one();
        require(pending->ready_mask() == 1 && pending->in_flight_mask() == 3,
                "S1 completion did not publish just f0 and issue the accumulated S2");
        store.step();
        Page first_actual{};
        const auto intermediate = store.wait(*intermediate_read, first_actual.data(), first_actual.size());
        require(intermediate.status == SsdStatus::Ok && intermediate.actual_bytes == first_actual.size() &&
                    first_actual == first_expected, "actual SSD page after S1 did not match its sealed snapshot");

        store.step();
        pending->drain();
        require(!pending->failure() && pending->ready_mask() == 3 && !pending->in_flight_job(),
                "S2 did not publish exactly its two received fragments");

        // f2 is dirty but has no job at the moment a different lane fails.
        // The independently reopened file must therefore still contain S2.
        pending->accept_fragment(2, fixture.data() + 128, 64);
        auto other = store.allocate(SsdRegion::Temporary).value();
        auto broken = store.try_read(other, 4096, 0, SsdFault::ShortRead).value();
        store.step();
        const auto short_read = store.wait(broken);
        require(short_read.status == SsdStatus::ShortIo, "other SSD lane did not produce short read");
        pending->flush();
        pending->drain();
        const auto& failed = pending->failure();
        require(failed && failed->origin == PendingFailureOrigin::StoreFailed && failed->status == SsdStatus::Error &&
                    failed->cause && failed->cause->status == SsdStatus::ShortIo &&
                    failed->cause->job.generation == broken.generation && !pending->ready_mask() &&
                    !pending->in_flight_job(), "dirty Pending did not preserve the other lane's terminal error");
        other = {};
        pending.reset();
        store.close();
        const auto used = store.usage();
        require(!used.extents && !used.jobs && !used.buffers, "Pending shutdown leaked data resources");
        std::cout << "Pending S1 ready=0x1 S2 ready=0x3 offset=" << pending_offset
                  << " audit=" << store.audit_path() << '\n';
    }

    // Destroy both staging pages and the writer before checking the final
    // bytes with an independent unbuffered, read-only file handle.
    DirectFile reopened(backing_file, DirectFileMode::OpenReadOnly);
    AlignedPage final_actual(reopened.info().alignment_bytes);
    require(reopened.read(pending_offset, final_actual.data(), final_expected.size()) == final_expected.size() &&
                std::equal(final_expected.begin(), final_expected.end(), final_actual.data()),
            "independent SSD reopen lost f0/f1 or changed unreceived fill");
    std::cout << "Compared all 4096 bytes after S1 and all 4096 bytes after S2 reopen\n";
}
