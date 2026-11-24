#include "hbf_eventlab/data/controlled_io.hpp"
#include "hbf_eventlab/data/payload.hpp"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

using namespace hbf_eventlab;
using namespace hbf_eventlab::data;

namespace {
using Bytes = std::vector<std::uint8_t>;
constexpr std::size_t page = 4096;

void check(bool result, const char* why) {
    if (!result) throw std::runtime_error(why);
}

template<class Error, class Action> void rejects(Action action, const char* why) {
    try { action(); } catch (const Error&) { return; }
    throw std::runtime_error(why);
}

Bytes oracle(const std::filesystem::path& folder, const char* name) {
    std::ifstream in(folder / name, std::ios::binary);
    Bytes bytes(page);
    check(in.read(reinterpret_cast<char*>(bytes.data()), page).good(), "missing/short frozen page");
    check(in.peek() == std::char_traits<char>::eof(), "extra bytes in frozen page");
    return bytes;
}

Reservation reserve(ResourcePool& pool, Demand need) {
    auto result = pool.try_reserve(need);
    check(result.has_value(), "unexpected resource pressure");
    return std::move(*result);
}

void usage(Demand actual, Demand expected, const char* why) {
    check(actual.payload_bytes == expected.payload_bytes && actual.extents == expected.extents
          && actual.jobs == expected.jobs, why);
}

Bytes read(const ExtentLease& extent) {
    Bytes bytes(extent.size());
    extent.read(0, bytes.data(), bytes.size());
    return bytes;
}

void completed(ControlledIo& io, IoJobId job, IoStatus status, std::size_t bytes) {
    const auto event = io.deliver(job);
    check(event && event->id == job && event->status == status && event->bytes == bytes,
          "wrong or missing terminal notification");
    check(!io.deliver(job), "duplicate notification");
}

void payload_capture(const Bytes& a, const Bytes& b) {
    ResourcePool pool({page,1,1}, page);
    PayloadRegistry registry(pool);
    ControlledIo io(pool);
    auto batch = reserve(pool, {page,1,1});
    auto destination = batch.take_extent();
    destination.write(0, b.data(), b.size());

    Bytes caller = a;
    auto captured = registry.capture(batch, caller.data(), caller.size());
    std::copy(b.begin(), b.end(), caller.begin());
    auto part = captured.slice(64, 256).slice(64, 64);
    check(part.id() == captured.id() && part.size() == 64 &&
          std::equal(part.data(), part.data()+64, a.begin()+128), "nested immutable slice");
    rejects<std::out_of_range>([&]{ captured.slice(1, std::numeric_limits<std::size_t>::max()); },
                               "overflowing slice accepted");
    const auto job = io.submit_write(batch, captured, destination);
    part = {}; captured = {};
    check(io.start(job) && read(destination) == b, "start performed the physical write");
    check(!io.deliver(job), "completion before data action");
    check(io.execute(job) && read(destination) == a, "delayed write lost captured bytes");
    completed(io, job, IoStatus::Success, page);
    destination = {};
    usage(pool.used(), {}, "capture or job leaked");
}

void identity_transfer(const Bytes& a, const Bytes& b) {
    ResourcePool pool({2*page,2,2},page);
    PayloadRegistry first(pool), second(pool);
    ControlledIo io(pool);
    auto batch = reserve(pool, {2*page,2,2});
    auto pa = first.capture(batch, a.data(), page), pb = second.capture(batch, b.data(), page);
    check(pa.id() != pb.id() && pa.id().session == pb.id().session, "payload identities collided");
    auto ea = batch.take_extent(), eb = batch.take_extent();
    const DluKey same_address{0, LocalDlu{7}};
    const PendingKey old_key{pool.session(), same_address, PendingGeneration{1}};
    const PendingKey new_key{pool.session(), same_address, PendingGeneration{2}};
    std::optional<ReplicaRef> owner{std::in_place, old_key, pa, ea};
    auto fixed = *owner;
    const auto old_job = io.submit_write(batch, pa, ea);
    owner.emplace(new_key, pb, eb);
    const auto new_job = io.submit_write(batch, pb, eb);

    ResourcePool foreign({0,1,0},page);
    auto foreign_extent = reserve(foreign, {0,1,0}).take_extent();
    rejects<std::invalid_argument>([&]{ ReplicaRef bad(old_key, pa, foreign_extent); },
                                   "cross-session replica bound");
    auto wrong_session = new_job;
    wrong_session.session = foreign.session();
    auto wrong_generation = new_job;
    ++wrong_generation.generation;
    check(!io.execute(wrong_session) && !io.deliver(wrong_generation), "foreign/stale job accepted");
    check(io.execute(new_job) && io.execute(old_job), "versioned writes did not execute");
    check(!io.deliver(wrong_session) && !io.deliver(wrong_generation), "foreign completion claimed ready job");
    completed(io, old_job, IoStatus::Success, page);
    completed(io, new_job, IoStatus::Success, page);
    auto reused_batch = reserve(pool, {0,0,1});
    const auto reused_job = io.submit_write(reused_batch, pb, eb);
    check(reused_job.slot == old_job.slot && reused_job.generation != old_job.generation, "slot not recycled safely");
    check(!io.execute(old_job) && io.execute(reused_job), "stale execution reached a newer job");
    check(!io.deliver(old_job), "old ID consumed a newer completion");
    completed(io, reused_job, IoStatus::Success, page);
    ControlledIo other_executor(pool);
    auto next = reserve(pool, {0,0,1});
    const auto other_job = other_executor.submit_write(next, pb, eb);
    check(other_job.slot == old_job.slot && other_job != old_job, "same-session executor reused job identity");
    check(!other_executor.cancel(old_job) && other_executor.execute(other_job), "wrong executor acted on a job");
    completed(other_executor, other_job, IoStatus::Success, page);
    ea = {}; eb = {}; pa = {}; pb = {};
    Bytes bytes(page);
    fixed.read(0, bytes.data(), page);
    check(bytes == a && std::get<PendingKey>(fixed.version()) == old_key, "fixed read followed latest mapping");
    owner->read(0, bytes.data(), page);
    check(bytes == b && std::get<PendingKey>(owner->version()) == new_key, "new version lost");
    owner.reset();
    usage(pool.used(), {0,1,0}, "materialized replica retained unrelated input or released its extent");
    auto again = reserve(pool, {2*page,0,0});
    auto later_payload = first.capture(again, b.data(), page);
    check(fixed.payload_id() != later_payload.id() && fixed.payload_offset() == 0,
          "new capture aliased fixed content metadata");
}

void late_io_extent_reuse(const Bytes& a, const Bytes& b) {
    ResourcePool pool({2*page,2,2},page);
    PayloadRegistry registry(pool);
    ControlledIo io(pool);
    auto old_batch = reserve(pool, {page,1,1});
    auto old = old_batch.take_extent();
    const auto old_id = old.id();
    auto before = io.submit_write(old_batch, registry.capture(old_batch, a.data(),page), old);
    check(io.start(before), "old write could not issue");
    old = {}; // The in-flight operation is the only remaining owner.
    check(!pool.try_reserve({0,2,0}), "reclaimed an extent while actual write was paused");
    auto new_batch = reserve(pool, {page,1,1});
    auto fresh = new_batch.take_extent();
    check(fresh.id().slot != old_id.slot, "assigned in-flight storage to new content");
    auto after = io.submit_write(new_batch, registry.capture(new_batch,b.data(),page), fresh);
    check(io.execute(after) && read(fresh)==b, "new write did not materialize");
    completed(io, after, IoStatus::Success, page);
    check(io.execute(before) && read(fresh)==b, "late actual write corrupted new version");
    auto recycled = reserve(pool, {0,1,0}).take_extent();
    check(recycled.id().slot == old_id.slot && recycled.id().generation != old_id.generation,
          "completed data action did not release old allocation to a fresh generation");
    recycled.write(0,b.data(),page);
    completed(io, before, IoStatus::Success, page); // Old notification arrives after extent reuse.
    check(read(recycled)==b && read(fresh)==b, "old notification altered an extent");
    fresh={}; recycled={};
    usage(pool.used(), {}, "late I/O references leaked");

    // Keep a result reference this time so the late action itself is observable.
    auto batch = reserve(pool,{page,2,1});
    auto input = registry.capture(batch,a.data(),page);
    auto prior = batch.take_extent(), current = batch.take_extent();
    prior.write(0,b.data(),page);
    current.write(0,b.data(),page);
    ReplicaRef result(PendingKey{pool.session(),{0, LocalDlu{7}},PendingGeneration{1}},input,prior);
    const auto late = io.submit_write(batch,input,prior);
    check(io.start(late), "write not issued");
    check(read(prior)==b, "paused action changed the observed storage");
    prior = {}; input = {};
    Bytes observed(page);
    check(io.execute(late), "late data action missing");
    result.read(0,observed.data(),page);
    check(observed==a && read(current)==b, "late action skipped or wrote the new version");
    completed(io,late,IoStatus::Success,page);
}

void lease_terminal_once(const Bytes& a, const Bytes& b) {
    ResourcePool pool({page,2,2},page);
    PayloadRegistry registry(pool);
    ControlledIo io(pool);
    auto batch = reserve(pool, {page,2,2});
    auto input = registry.capture(batch,a.data(),page);
    auto source = batch.take_extent(), destination = batch.take_extent();
    source.write(0, a.data(), page);
    destination.write(0, b.data(), page);
    auto result = source, recovery = source;
    auto copy = io.submit_copy(batch, source, 0, destination, 0, page);
    auto failed = io.submit_write(batch, input, destination);
    source = {}; input = {};
    check(io.execute(failed, IoFault::FailBeforeAction) && read(destination)==b, "failure wrote bytes");
    completed(io, failed, IoStatus::Failed, 0);
    check(read(destination)==b && io.execute(copy) && read(destination)==a, "copy/action boundary");
    recovery = {};
    check(!pool.try_reserve({0,1,0}), "recycled source while result held a lease");
    result = {};
    check(pool.try_reserve({0,1,0}).has_value(), "unreferenced source still pinned");
    completed(io, copy, IoStatus::Success, page);

    auto more = reserve(pool, {page,0,2});
    input = registry.capture(more,b.data(),page);
    auto queued = io.submit_write(more,input,destination);
    auto issued = io.submit_write(more,input,destination);
    check(io.start(issued), "issue failed");
    check(io.cancel(queued) && !io.execute(queued) && read(destination)==a, "queued cancel touched bytes");
    completed(io, queued, IoStatus::Cancelled, 0);
    check(io.cancel(issued) && !io.deliver(issued) && read(destination)==a, "cancel discarded in-flight I/O");
    check(io.execute(issued) && read(destination)==b, "issued action did not complete");
    const auto cancelled = io.deliver(issued);
    check(cancelled && cancelled->status==IoStatus::Cancelled && cancelled->bytes==page && !io.deliver(issued),
          "issued cancellation lost actual byte count or terminated twice");

    // Cover both overlap directions across multiple executor copy-buffer chunks.
    for (bool forward : {false, true}) {
        destination.write(0, a.data(), page);
        const std::size_t from = forward ? 113 : 0, to = forward ? 0 : 113;
        const std::size_t count = page - 113;
        Bytes expected = a;
        std::copy_n(a.begin() + from, count, expected.begin() + to);
        auto overlap_batch = reserve(pool, {0,0,1});
        const auto overlap = io.submit_copy(overlap_batch, destination, from, destination, to, count);
        check(io.execute(overlap) && read(destination)==expected, "overlapping extent copy corrupted data");
        completed(io, overlap, IoStatus::Success, count);
    }

    auto last = reserve(pool, {0,0,2});
    auto cancelled_on_close = io.submit_write(last,input,destination);
    auto issued_on_close = io.submit_write(last,input,destination);
    check(io.start(issued_on_close), "closing write did not issue");
    auto terminal = io.close(true);
    check(terminal.size()==2 && terminal[0].id!=terminal[1].id && io.active()==0, "abort failed to drain once");
    for (const auto& event : terminal) {
        check((event.id==cancelled_on_close || event.id==issued_on_close) && event.status==IoStatus::Cancelled,
              "abort returned unexpected job");
    }
    check(io.close(true).empty() && !io.deliver(issued_on_close), "repeated close redelivered");
    input={}; destination={};
    usage(pool.used(), {}, "cancel/abort leaked");

    // Leave the I/O job, the recovery lease, and the model owner last in turn.
    for (unsigned last_holder = 0; last_holder < 3; ++last_holder) {
        ControlledIo later(pool);
        auto resources = reserve(pool, {page,1,1});
        auto owner = resources.take_extent();
        auto recovery_pin = owner;
        auto job = later.submit_write(resources, registry.capture(resources, a.data(), page), owner);
        if (last_holder != 0) check(later.execute(job), "write did not finish");
        if (last_holder != 1) recovery_pin = {};
        if (last_holder != 2) owner = {};
        check(pool.used().extents==1 && !pool.try_reserve({0,2,0}), "last live reference lost its extent");
        if (last_holder == 0) check(later.execute(job), "last in-flight reference lost the action");
        recovery_pin = {}; owner = {};
        usage(pool.used(), {0,0,1}, "finished job kept data or lost notification credit");
        completed(later,job,IoStatus::Success,page);
        usage(pool.used(), {}, "last holder released incorrectly");
    }
}

void batch_reservation(const Bytes& a, const Bytes& b) {
    ResourcePool pool({page,2,2},page);
    auto held = reserve(pool, {1,1,1});
    auto extent = held.take_extent();
    extent.write(0,a.data(),page);
    const Demand initial{1,1,1};
    for (auto need : {Demand{page,1,1},Demand{1,2,1},Demand{1,1,2}}) {
        check(!pool.try_reserve(need), "partial batch accepted");
        usage(pool.used(),initial,"rejected batch changed usage");
        usage(pool.peak(),initial,"rejected batch changed peak");
        check(read(extent)==a,"rejected batch changed data");
    }
    rejects<std::length_error>([&]{ pool.try_reserve({page+1,0,0}); }, "permanently oversized batch accepted");
    auto old = extent.id();
    extent={};
    { auto release = std::move(held); }
    usage(pool.used(),{},"abandoned reservation leaked");
    PayloadRegistry registry(pool);
    ControlledIo io(pool);
    {
        auto all = reserve(pool,{page,2,2});
        auto one=all.take_extent(), two=all.take_extent();
        const auto reused = one.id().slot==old.slot ? one.id() : two.id();
        check(reused.slot==old.slot && reused.generation!=old.generation,"reuse generation did not advance");
        const Bytes oversized(page+1, 0x5a);
        rejects<std::logic_error>([&]{ registry.capture(all,oversized.data(),oversized.size()); },
                                  "capture bypassed reservation");
        auto payload=registry.capture(all,b.data(),page);
        auto first=io.submit_write(all,payload,one);
        auto second=io.submit_write(all,payload,two);
        const auto finished=io.close();
        check(finished.size()==2 && finished[0].id!=finished[1].id && io.active()==0, "normal close lost jobs");
        for (const auto& event:finished) {
            check((event.id==first || event.id==second) && event.status==IoStatus::Success && event.bytes==page,
                  "normal close did not collect success");
        }
        check(read(one)==b && read(two)==b,"retry after capacity release did not progress");
    }
    usage(pool.peak(),{page,2,2},"peak differs from configured capacities");
    usage(pool.used(),{},"resources remained after normal close");
}
}

int main(int argc, char** argv) try {
    check(argc==3,"expected scenario and frozen fixture directory");
    const auto a=oracle(argv[2],"page-0-v17.bin"), b=oracle(argv[2],"page-0-v18.bin");
    check(a!=b,"two content generations have identical oracle");
    const std::string scenario=argv[1];
    if (scenario=="payload_capture") payload_capture(a,b);
    else if (scenario=="identity_transfer") identity_transfer(a,b);
    else if (scenario=="late_io_extent_reuse") late_io_extent_reuse(a,b);
    else if (scenario=="lease_terminal_once") lease_terminal_once(a,b);
    else if (scenario=="batch_reservation") batch_reservation(a,b);
    else throw std::invalid_argument("unknown scenario");
    std::cout << "PASS " << scenario << " (controlled executor, frozen byte vectors)\n";
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
