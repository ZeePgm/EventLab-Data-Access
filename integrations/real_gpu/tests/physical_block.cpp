#include "hbflab/backend.hpp"
#include "hbf_eventlab/data/write_lifecycle.hpp"
#include "ssd_test_support.hpp"
#include <algorithm>
#include <array>
#include <iostream>

namespace {
using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
using namespace ssd_test;

void check_page(DirectFile& file, std::uint64_t offset, const Page& expected) {
    AlignedPage buffer(file.info().alignment_bytes);
    require(file.read(offset, buffer.data(), expected.size()) == expected.size(),
            "incomplete independent NAND read");
    require(std::equal(expected.begin(), expected.end(), buffer.data()), "physical NAND bytes differ");
}

void failed_suffix(const fs::path& file, const Page& a, const Page& b) {
    SsdConfig config;
    config.region_pages = {4,4,4,1,1};
    config.jobs = config.buffers = 12;
    SsdStore store(file, config);
    record(store.info(), file);
    WriteLifecycle life(store);
    hbflab::BackendOptions options;
    options.geometry = {1,1,1,2,4,1};
    options.resident_fragments = 64;
    hbflab::TimingBackend backend(options, life);
    std::array<std::uint8_t,8192> initial{};
    std::copy(a.begin(), a.end(), initial.begin());
    std::copy(a.begin(), a.end(), initial.begin()+4096);
    backend.reserve_bytes(initial.data(), initial.size());
    backend.begin_stream(1);
    const auto arrival = backend.now_ps()+1;
    life.inject_next_program(SsdFault::Error);
    require(backend.submit_write_bytes(2, arrival, 0, b.data(), b.size()) == InputDisposition::Registered,
            "error case could not submit block");
    auto horizon = arrival;
    while (life.stats().program_issued == 2) {
        horizon += 10000;
        require(horizon - arrival < 10000000, "first program did not issue");
        while (backend.advance_before(horizon)) {}
    }
    require(backend.statistics().registered_globals == 3,
            "second snapshot page was registered before the first released its Host credit");
    life.drain_io();
    require(store.failed(), "injected physical program error did not fail the session");
    require(backend.submit_write_bytes(3, backend.now_ps()+1, 0, a.data(), a.size()) ==
                InputDisposition::BackendError && backend.statistics().registered_globals == 3,
            "failed admission reported capacity pressure or registered a new Global");
    while (backend.advance_before(UINT64_MAX)) {}
    const auto done = backend.take_completed_writes();
    const auto totals = backend.statistics();
    require(done.size() == 1 && done.front().result.status == hbflab::Status::BackendError &&
                totals.registered_globals == 3 && totals.completed_globals == 3 &&
                !totals.host.logical_failed && life.tickets() == 0,
            "backend failure changed model outcome, admitted a suffix, or lost the write terminal");
    backend.end_stream();
    require(backend.write_page_bytes(0, a.data(), a.size()).status == hbflab::Status::BackendError,
            "synchronous write misreported stopped data admission");
    bool rejected_initialization = false;
    try { backend.reserve_bytes(a.data(), a.size()); }
    catch (const SsdStopped&) { rejected_initialization = true; }
    require(rejected_initialization && backend.statistics().registered_globals == totals.registered_globals,
            "failed initialization returned capacity pressure or changed model registration");
    backend.finish();
}

void snapshot(const fs::path& file, const fs::path& oracle_dir) {
    const auto a = oracle(oracle_dir, "page-0-v17.bin");
    const auto b = oracle(oracle_dir, "page-0-v18.bin");
    const auto c = oracle(oracle_dir, "page-1-v17.bin");
    std::array<std::uint64_t,4> offsets{};
    {
        SsdConfig config;
        config.region_pages = {4, 4, 4, 1, 1};
        config.jobs = config.buffers = 12;
        SsdStore store(file, config);
        record(store.info(), file);
        WriteLifecycle life(store);
        hbflab::BackendOptions options;
        options.geometry = {1,1,1,2,4,1};
        options.resident_fragments = 64; // two-page snapshot, one model page of credit
        hbflab::TimingBackend backend(options, life);
        std::array<std::uint8_t,8192> input{};
        std::copy(a.begin(), a.end(), input.begin());
        std::copy(c.begin(), c.end(), input.begin() + 4096);
        require(backend.reserve_bytes(input.data(), input.size()) == 0, "unexpected initial logical range");
        input.fill(0xee);
        const PhysicalNandAddress first{0,0,0,0,0,0}, second{0,0,0,0,1,0};
        auto old_a = life.nand(first).value();
        auto old_c = life.nand(second).value();
        require(old_a.ready && old_c.ready && old_a.epoch == old_c.epoch, "initial NAND versions");
        offsets[0] = old_a.extent.offset();
        offsets[1] = old_c.extent.offset();
        const auto initial_epoch = old_a.epoch;
        const auto before = backend.statistics();
        backend.begin_stream(1);
        const auto arrival = backend.now_ps() + 1;
        auto replacement = b;
        // Hold enough native job credit to prevent provisioning the whole block.
        std::vector<SsdLane> occupied;
        while (auto lane = store.try_reserve_lane()) occupied.push_back(std::move(*lane));
        require(backend.submit_write_bytes(51, arrival, 0, replacement.data(), replacement.size()) ==
                    InputDisposition::Backpressured, "block reservation did not apply backpressure");
        require(backend.statistics().registered_globals == before.registered_globals &&
                    life.nand(first)->epoch == initial_epoch && life.tickets() == 0,
                "partially published a rejected block version");
        occupied.clear();
        store.pause_after_issue(true);
        const auto old_io = store.try_write(old_a.extent, a.data()).value();
        require(store.wait_issued(old_io), "old extent did not reach the actual I/O gate");
        old_a.extent = {};
        old_c.extent = {};
        require(backend.submit_write_bytes(51, arrival, 0, replacement.data(), replacement.size()) ==
                    InputDisposition::Registered, "retry did not admit the complete block");
        replacement.fill(0x55);
        while (backend.advance_before(UINT64_MAX)) {}
        const auto modeled = backend.statistics();
        require(modeled.completed_globals == before.completed_globals + 2 &&
                    modeled.registered_globals == before.registered_globals + 2 &&
                    modeled.peak_resident_fragments == 64,
                "block update changed the number of model pages or its admission window");
        require(backend.take_completed_writes().empty(), "write published before its physical bytes");
        auto new_b = life.nand(first).value(), new_c = life.nand(second).value();
        require(new_b.epoch == initial_epoch + 1 && new_c.epoch == new_b.epoch,
                "update did not bind both pages to the new erase epoch");
        offsets[2] = new_b.extent.offset();
        offsets[3] = new_c.extent.offset();
        require(offsets[0] != offsets[2] && offsets[0] != offsets[3],
                "an old issued action can overwrite the new block snapshot");
        const auto model_time = backend.now_ps();
        store.pause_after_issue(false);
        require(store.wait(old_io).status == SsdStatus::Ok, "late old-generation write failed");
        life.drain_io();
        auto done = backend.take_completed_writes();
        require(done.size() == 1 && done.front().id == 51 &&
                    done.front().result.status == hbflab::Status::Ok && done.front().result.replayed_pages == 2 &&
                    done.front().result.end_ps == model_time && backend.now_ps() == model_time,
                "physical join lost the model timestamp or block completion");
        require(backend.take_completed_writes().empty() && life.tickets() == 0 &&
                    life.nand(first)->ready && life.nand(second)->ready, "incomplete or duplicate block delivery");
        backend.end_stream();
        backend.finish();
        std::cout << "old epoch=" << initial_epoch << " offsets=" << offsets[0] << ',' << offsets[1]
                  << " new epoch=" << new_b.epoch << " offsets=" << offsets[2] << ',' << offsets[3]
                  << " model tick=" << model_time << " native delayed job=" << old_io.generation << '\n';
    }
    DirectFile reader(file, DirectFileMode::OpenReadOnly);
    check_page(reader, offsets[0], a);
    check_page(reader, offsets[1], c);
    check_page(reader, offsets[2], b);
    check_page(reader, offsets[3], c);
    auto fault_dir = file.parent_path() / "failed-snapshot";
    require(fs::create_directory(fault_dir), "fresh error scope required");
    failed_suffix(fault_dir / "backing.bin", a, b);
}
}

int main(int argc, char** argv) try {
    ssd_test::require(argc == 3, "dedicated SSD root and oracle directory required");
    snapshot(ssd_test::fresh_file(argv[1], "block_snapshot_epoch"), argv[2]);
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
