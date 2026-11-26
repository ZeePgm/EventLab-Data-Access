#include "hbf_eventlab/data/write_lifecycle.hpp"
#include "hbf_eventlab/data/payload.hpp"
#include <algorithm>
#include <array>
#include <bitset>
#include <chrono>
#include <fstream>
#include <map>
#include <set>

namespace hbf_eventlab::data {
namespace {
using PageKey = std::pair<DluKey, std::uint64_t>;
using AttemptKey = std::pair<DluKey, Generation>;
using Address = std::pair<PhysicalBlockKey, PageId>;
constexpr auto full_page = UINT64_MAX;
std::size_t holes(std::uint64_t received) { return 64 - std::bitset<64>(received).count(); }
std::uint64_t bit(std::size_t index) { return std::uint64_t{1} << index; }
Address address(PhysicalNandAddress page) { return {block_of(page), page.page}; }

struct Capture final : ByteSource {
    explicit Capture(PayloadSlice value) : bytes(std::move(value)) {}
    std::uint64_t size() const noexcept override { return bytes.size(); }
    PayloadSlice bytes;
};

struct Destination : PhysicalReadVersion {
    std::uint64_t epoch = 0;
    OperationId operation{};
    bool ready = false, model_success = false;
    // Write acknowledgements need the physical completion, without pinning the
    // published NAND extent across independent later erases.
    std::shared_ptr<bool> bytes_ready = std::make_shared<bool>(false);
};

struct GenerationStorage {
    StoreExtent pending;
    StoreExtent destination;
    bool used = false;
};

struct InputPage;
struct Attempt {
    std::shared_ptr<InputPage> input;
    GenerationStorage storage;
    std::shared_ptr<Destination> version;
    std::shared_ptr<PhysicalReadVersion> pending_version;
    std::uint64_t received = 0, snapshot_mask = 0;
    std::optional<StoreJob> snapshot, program_copy;
    StoreFault fault = StoreFault::None;
    bool issued = false, retired = false, finished = false;
};

using Attempts = std::map<AttemptKey,Attempt>;
using Nodes = std::vector<Attempts::node_type>;
struct InputPage final : ByteSource {
    std::uint64_t size() const noexcept override { return dlu_bytes; }
    std::shared_ptr<const RetentionMembership> retention_membership() const noexcept override { return membership; }
    std::shared_ptr<const RetentionMembership> membership = std::make_shared<RetentionMembership>();
    std::unique_ptr<PendingPage> staging;
    std::optional<StoreLane> lane;
    StoreExtent extent;
    std::uint64_t content = 0, captured = 0, ready = 0;
    std::vector<GenerationStorage> provisioned;
    Nodes descriptors;
    std::optional<LogicalNandAddress> logical;
    std::size_t outstanding_globals = 0, ticket_reserve = 0;
    bool block_prepaid = false;
};

struct Ticket {
    WriteCompletion result{WriteTicketState::InFlight, {}};
    std::vector<std::shared_ptr<InputPage>> pages;
    std::vector<std::shared_ptr<const bool>> dependencies;
    bool taken = false, cancelled = false;
};

bool terminal(WriteTicketState state) {
    return state != WriteTicketState::InFlight && state != WriteTicketState::AwaitPayload;
}
} // namespace

struct WriteLifecycle::Impl {
    Impl(ByteStore& storage, WriteLimits bounds)
        : store(storage), limits(bounds), memory(Demand{bounds.capture_bytes, 0, 0}, 0), registry(memory),
          trace_file(storage.trace_base().native() + std::filesystem::path(".model.tsv").native()) {
        if (!bounds.max_tickets || !bounds.generations_per_page || !bounds.capture_bytes)
            throw std::invalid_argument("positive write lifecycle limits required");
        if (std::filesystem::exists(trace_file)) throw std::invalid_argument("model data trace already exists");
        trace.open(trace_file);
        trace << "wall_ns\ttick\tevent\tparent\tcommand\tchannel\tdlu\tgeneration\tmask\tepoch\toperation\textent_offset\tjob\towner_sequence\n";
        if (!trace) throw std::runtime_error("cannot open model data trace");
    }
    void log(const char* event, GlobalRequestId parent = {}, CommandId cmd = {}, DluKey key = {},
             Generation generation = {}, std::uint64_t mask = 0, std::uint64_t epoch = 0,
             OperationId op = {}, const StoreExtent& extent = {}, std::optional<StoreJob> job = {}) {
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        trace << ns << '\t' << now.value << '\t' << event << '\t' << parent.value << '\t' << cmd.value
              << '\t' << key.channel << '\t' << key.dlu.value << '\t' << generation.value << '\t' << mask
              << '\t' << epoch << '\t' << op.value << '\t';
        if (extent) trace << extent.offset();
        trace << '\t';
        if (job) trace << job->generation;
        trace << '\t' << ++sequence << '\n';
        if (!trace) throw std::runtime_error("model data audit failed");
    }
    void fail(WriteTicketState reason) {
        if (stop) return;
        stop = reason;
        for (auto& entry : tickets) {
            if (!terminal(entry.second.result.state))
                entry.second.result.state = entry.second.cancelled ? WriteTicketState::Cancelled : reason;
        }
        for (auto& entry : pages) if (auto page = entry.second.lock()) {
            // abandon() keeps an issued request and its extent until the actual
            // access completes. Queued snapshots are withdrawn immediately.
            page->staging.reset();
            page->lane.reset();
            page->provisioned.clear();
            page->descriptors.clear();
            page->ticket_reserve = 0;
        }
        log(reason == WriteTicketState::Cancelled ? "abort" : "backend-error");
    }

    std::vector<GenerationStorage> provision_slots() {
        std::vector<GenerationStorage> slots;
        slots.reserve(limits.generations_per_page);
        for (std::size_t i = 0; i < limits.generations_per_page; ++i) {
            auto pending = store.allocate_writable(StoreRegion::Pending);
            if (!pending) return {};
            auto destination = store.allocate_writable(StoreRegion::Nand);
            if (!destination) return {};
            slots.push_back({std::move(*pending), std::move(*destination)});
        }
        return slots;
    }
    bool provision(InputPage& input) {
        input.lane = store.try_reserve_lane();
        if (!input.lane) return false;
        input.staging = PendingPage::try_open(store, StoreRegion::InputRetention, *input.lane);
        if (!input.staging) return false;
        input.extent = input.staging->extent();
        input.provisioned = provision_slots();
        return !input.provisioned.empty();
    }
    std::size_t rounds() const {
        // Each fragment can open at most one new assembly in a round.
        // Burst mode accepts an entire page in one model decision.
        return host.writes == WriteCommandMode::Burst4096 ? 1 :
               checked_mul(64, 1 + std::uint64_t(host.max_timeout_retries));
    }
    std::size_t remaining_descriptors() const {
        std::size_t used = attempts.size();
        for (auto& entry : pages) if (auto p = entry.second.lock()) used += p->descriptors.size();
        return limits.max_attempt_descriptors - used;
    }
    static Nodes descriptor_nodes(std::size_t n) {
        Nodes nodes;
        nodes.reserve(n);
        Attempts factory;
        for (std::size_t i = 0; i < n; ++i) {
            auto iter = factory.try_emplace(AttemptKey{}).first;
            iter->second.version = std::make_shared<Destination>();
            iter->second.pending_version = std::make_shared<PhysicalReadVersion>();
            nodes.push_back(factory.extract(iter));
        }
        return nodes;
    }
    bool fits(std::size_t inputs, std::size_t footprint, bool with_read) const {
        const auto& c = store.config();
        const auto g = limits.generations_per_page;
        const auto native = std::min(c.jobs, c.buffers);
        const auto read = std::size_t(with_read);
        return footprint <= c.region_pages[0] && footprint <= c.region_pages[1] / g &&
               footprint <= c.region_pages[2] / g && read <= native && footprint <= native - read &&
               read <= c.working_pages && inputs <= c.working_pages - read;
    }
    bool fits_idle_owners(std::size_t fresh_inputs, std::size_t generation_sets) const {
        // An earlier registered write may still evict a Host entry or erase
        // the old published block. At that boundary ordinary pressure can
        // resolve without this new request, so retain its retry semantics.
        if (!attempts.empty()) return true;
        std::size_t retained = 0;
        for (const auto& item : pages) if (auto p = item.second.lock()) {
            if (p->outstanding_globals || p->block_prepaid) return true;
            if (p->membership.use_count() > 1) ++retained;
        }
        const auto& c = store.config();
        const auto held_nand = published.size() + std::size_t(!erased_template.expired());
        // Jobs, an unconsumed ticket and borrowed extents are externally
        // releasable. Only the current Host entries, model-published NAND
        // and the installed read template contribute to this floor.
        return retained <= c.region_pages[0] && fresh_inputs <= c.region_pages[0] - retained &&
               held_nand <= c.region_pages[2] &&
               generation_sets <= (c.region_pages[2] - held_nand) / limits.generations_per_page;
    }
    void collect() {
        for (auto it = pages.begin(); it != pages.end();) {
            if (it->second.expired()) it = pages.erase(it);
            else ++it;
        }
    }
    std::size_t future_tickets() const {
        std::size_t count = 0;
        for (const auto& item : pages) if (auto input = item.second.lock()) count += input->ticket_reserve;
        return count;
    }
    InputDisposition reserve(std::vector<PreparedGlobal>& batch, bool with_read = false) {
        if (stop || store.stop_reason()) return InputDisposition::BackendError;
        collect();
        struct BatchPage {
            std::shared_ptr<InputPage> page;
            std::uint64_t prior = 0, incoming = 0;
            LogicalNandAddress logical{};
        };
        struct Bind {
            PageKey key;
            Fragment* fragment;
            const std::uint8_t* bytes;
            std::uint32_t slot;
        };
        std::map<PageKey,BatchPage> touched;
        std::map<GlobalRequestId,Ticket> new_tickets;
        std::vector<Bind> binds;
        for (auto& item : batch) {
            if (item.request.op != Op::Write) continue;
            new_tickets.try_emplace(item.request.id);
            for (auto& f : item.fragments) {
                const auto& slice = f.binding.slice;
                const auto* capture = dynamic_cast<const Capture*>(slice.source.get());
                if (!capture || capture->bytes.id().session != memory.session() || slice.length != host_unit_bytes ||
                    slice.offset > capture->size() || slice.length > capture->size() - slice.offset)
                    throw std::invalid_argument("write needs immutable input captured by this session");
                const PageKey key{{f.address.channel, LocalDlu{f.address.local.value / dlu_bytes}}, item.request.content};
                const auto slot = f.logical.byte_offset / host_unit_bytes;
                auto [it, first] = touched.try_emplace(key);
                auto& entry = it->second;
                if (first) {
                    entry.logical = f.logical;
                    auto old = pages.find(key);
                    if (old != pages.end()) entry.page = old->second.lock();
                    if (entry.page) entry.prior = entry.page->captured;
                }
                if ((entry.prior | entry.incoming) & bit(slot))
                    throw std::logic_error("physical input slot already defined");
                entry.incoming |= bit(slot);
                binds.push_back({key, &f, capture->bytes.data() + slice.offset, slot});
            }
        }
        if (new_tickets.empty()) return InputDisposition::Registered;
        auto necessary = new_tickets.size();
        auto claimed_holes = std::size_t{0};
        for (const auto& entry : touched) {
            const auto& page = entry.second;
            necessary = checked_add(necessary, holes(page.prior | page.incoming));
            if (page.page) claimed_holes += page.page->ticket_reserve;
        }
        if (!fits(touched.size(), touched.size(), with_read) || necessary > limits.max_tickets)
            return InputDisposition::TooLarge;
        if (tickets.size() + future_tickets() - claimed_holes > limits.max_tickets - necessary)
            return InputDisposition::Backpressured;
        std::map<PageKey,std::weak_ptr<InputPage>> new_index;
        for (auto& entry : touched) {
            auto& page = entry.second;
            if (!page.page) {
                page.page = std::make_shared<InputPage>();
                new_index.emplace(entry.first, page.page);
            }
        }
        // A later admitted page may cause a fresh replay of every retained
        // prefix page in its block. Provision those attempts before the later
        // page is registered. Partial supplements reuse the original budget.
        const auto ordinary = rounds();
        const auto replay = checked_mul(ordinary,host.max_replay_passes);
        std::map<std::shared_ptr<InputPage>,std::size_t> extra;
        for (const auto& entry : touched) {
            const auto& current = entry.second;
            if (current.prior || current.page->block_prepaid) continue;
            auto& own = extra[current.page];
            own = checked_add(own,checked_add(ordinary,replay));
            for (const auto& earlier : pages) {
                auto p = earlier.second.lock();
                if (!p || !p->logical || earlier.first.second != entry.first.second ||
                    !(p->logical->block == current.logical.block)) continue;
                if (p->logical->page < current.logical.page) extra[p] = checked_add(extra[p],replay);
                if (p->logical->page > current.logical.page && p->outstanding_globals)
                    own = checked_add(own,replay);
            }
            for (const auto& later : touched)
                if (later.first.second == entry.first.second && later.second.logical.block == current.logical.block &&
                    later.second.logical.page > current.logical.page && !later.second.prior)
                    own = checked_add(own,replay);
        }
        std::size_t total = 0;
        for (auto& item : extra) total = checked_add(total,item.second);
        std::set<std::shared_ptr<InputPage>> footprint;
        for (const auto& entry : touched) footprint.insert(entry.second.page);
        for (const auto& entry : extra) if (entry.second) footprint.insert(entry.first);
        if (!fits(touched.size(), footprint.size(), with_read)) return InputDisposition::TooLarge;
        if (!fits_idle_owners(new_index.size(), footprint.size())) return InputDisposition::TooLarge;
        for (const auto& item : new_index)
            if (!provision(*touched.at(item.first).page)) return InputDisposition::Backpressured;
        if (total > limits.max_attempt_descriptors) return InputDisposition::TooLarge;
        if (total > remaining_descriptors()) return InputDisposition::Backpressured;
        std::map<std::shared_ptr<InputPage>, Nodes> nodes;
        std::map<std::shared_ptr<InputPage>,std::vector<GenerationStorage>> rearmed;
        std::map<std::shared_ptr<InputPage>,StoreLane> new_lanes;
        for (auto& item : extra) {
            if (!item.second) continue;
            auto& page = *item.first;
            if (!page.outstanding_globals && page.provisioned.empty() &&
                std::none_of(attempts.begin(), attempts.end(), [&](const auto& a){return a.second.input == item.first;})) {
                if (!page.lane) {
                    auto lane = store.try_reserve_lane();
                    if (!lane) return InputDisposition::Backpressured;
                    new_lanes.emplace(item.first, std::move(*lane));
                }
                auto slots = provision_slots();
                if (slots.empty()) return InputDisposition::Backpressured;
                rearmed.emplace(item.first,std::move(slots));
            }
            page.descriptors.reserve(page.descriptors.size() + item.second);
            nodes.emplace(item.first,descriptor_nodes(item.second));
        }
        for (const auto& bind : binds) {
            auto& ticket = new_tickets.at(bind.fragment->parent);
            const auto& page = touched.at(bind.key).page;
            if (std::find(ticket.pages.begin(), ticket.pages.end(), page) == ticket.pages.end())
                ticket.pages.push_back(page);
        }
        for (auto& entry : new_tickets) entry.second.dependencies.resize(entry.second.pages.size());
        // All per-DLU physical extents, staging, lanes and tickets now exist.
        // No worker sees an input update until the next safe model batch.
        if (store.stop_reason()) return InputDisposition::BackendError;
        for (auto& item : rearmed) item.first->provisioned = std::move(item.second);
        for (auto& item : new_lanes) item.first->lane = std::move(item.second);
        for (auto& item : nodes) for (auto& node : item.second) item.first->descriptors.push_back(std::move(node));
        for (auto& bind : binds) {
            auto& page = touched.at(bind.key).page;
            page->content = bind.key.second;
            page->logical = bind.fragment->logical;
            page->staging->accept_fragment(bind.slot, bind.bytes, host_unit_bytes);
            page->captured |= bit(bind.slot);
            bind.fragment->binding.slice = {page, bind.slot * host_unit_bytes, host_unit_bytes};
        }
        for (auto& item : batch) if (item.request.op == Op::Write) item.request.bytes_source = {};
        for (auto& entry : touched) {
            entry.second.page->ticket_reserve = holes(entry.second.page->captured);
            entry.second.page->block_prepaid = false;
        }
        for (const auto& entry : new_tickets) {
            for (const auto& input : entry.second.pages) ++input->outstanding_globals;
            log("registered", entry.first);
        }
        tickets.merge(new_tickets);
        pages.merge(new_index);
        return InputDisposition::Registered;
    }

    void settle(Ticket& ticket, GlobalRequestId id) {
        if (ticket.result.state != WriteTicketState::AwaitPayload) return;
        for (const auto& dependency : ticket.dependencies)
            if (!dependency || !*dependency) return;
        if (ticket.cancelled) {
            ticket.result.state = WriteTicketState::Cancelled;
            log("cancel-settled", id);
            return;
        }
        ticket.result.state = WriteTicketState::Committed;
        ++counters.external_commits;
        log("global-commit", id);
    }
    bool check(const StoreCompletion& completion) {
        if (completion.status == StoreStatus::Ok && completion.actual_bytes == dlu_bytes) return true;
        fail(WriteTicketState::BackendError);
        return false;
    }
    void advance_input(InputPage& input, bool wait) {
        if (!input.staging) return;
        if (wait) input.staging->drain();
        else input.staging->flush();
        if (input.staging->failure()) { fail(WriteTicketState::BackendError); return; }
        input.ready = input.staging->ready_mask();
        if (input.ready == full_page || (input.captured && input.ready == input.captured &&
                                        input.outstanding_globals == 0 && input.ticket_reserve == 0))
            input.staging.reset();
    }
    bool bind_storage(Attempt& a) {
        if (a.storage.pending) return true;
        auto& pool = a.input->provisioned;
        for (auto i = pool.begin(); i != pool.end(); ++i) {
            if (i->used && !store.try_renew_pair(i->pending, i->destination)) continue;
            i->used = true;
            a.storage = std::move(*i);
            pool.erase(i);
            a.version->extent = a.storage.destination;
            a.pending_version->extent = a.storage.pending;
            return true;
        }
        return false;
    }
    bool advance(const AttemptKey& key, Attempt& a, bool wait) {
        if (!bind_storage(a)) return false;
        const auto& destination = a.version;
        const auto& lane = *a.input->lane;
        bool changed = false;
        // The immutable Input page may contain captured but not yet accepted
        // fragments. Freeze the intersection now. A single native operation
        // reads Input, masks unreceived slots, and writes this Pending extent.
        const auto visible = a.received & a.input->ready;
        if (!a.snapshot && visible != a.pending_version->ready_mask) {
            a.snapshot = store.try_pending_snapshot(lane, a.input->extent, a.storage.pending, visible);
            if (!a.snapshot) return false;
            a.snapshot_mask = visible;
            log("input-read", {}, {}, key.first, key.second, visible, 0, {}, a.input->extent, a.snapshot);
            log("pending-write", {}, {}, key.first, key.second, visible, 0, {}, a.storage.pending, a.snapshot);
        }
        if (a.snapshot) {
            auto completion = wait ? std::optional<StoreCompletion>{store.wait(*a.snapshot)} : store.try_take(*a.snapshot);
            if (!completion) return false;
            a.snapshot.reset();
            if (!check(*completion)) return false;
            a.pending_version->ready_mask = a.snapshot_mask;
            changed = true;
        }
        if (a.issued && !destination->ready && a.pending_version->ready_mask == full_page) {
            if (!a.program_copy) {
                a.program_copy = store.try_copy(lane, a.storage.pending, destination->extent, a.fault);
                if (!a.program_copy) return changed;
                log("program-copy", {}, {}, key.first, key.second, full_page, destination->epoch,
                    destination->operation, destination->extent, a.program_copy);
            }
            auto completion = wait ? std::optional<StoreCompletion>{store.wait(*a.program_copy)}
                                   : store.try_take(*a.program_copy);
            if (completion) {
                a.program_copy.reset();
                if (!check(*completion)) return false;
                destination->ready = true;
                destination->ready_mask = full_page;
                *destination->bytes_ready = true;
                changed = true;
                ++counters.program_data_ready;
                log("program-bytes-ready", {}, {}, key.first, key.second, full_page, destination->epoch,
                    destination->operation, destination->extent, completion->job);
            }
        }
        return changed;
    }
    void abandon(Attempt& a) {
        if (a.snapshot) store.abandon(*a.snapshot);
        if (a.program_copy) store.abandon(*a.program_copy);
    }
    bool progress(bool wait) {
        bool changed = false;
        if (!stop && store.failed()) fail(WriteTicketState::BackendError);
        if (!stop) {
            for (auto& p : pages) if (auto v = p.second.lock()) {
                advance_input(*v, wait);
                if (stop) break;
            }
        }
        for (auto i = attempts.begin(); i != attempts.end();) {
            auto& a = i->second;
            if (!stop) {
                try { changed |= advance(i->first, a, wait); }
                catch (const std::logic_error&) {
                    if (!store.stop_reason()) throw;
                    fail(WriteTicketState::BackendError);
                }
            }
            const bool partial_done = a.storage.pending && a.pending_version->ready_mask == a.received;
            const bool finished = a.retired && (a.issued ? a.finished && a.version->ready : partial_done);
            if (stop || finished) {
                abandon(a);
                if (!stop && a.storage.pending) a.input->provisioned.push_back(std::move(a.storage));
                i = attempts.erase(i);
                changed = true;
            } else ++i;
        }
        for (auto& ticket : tickets) settle(ticket.second, ticket.first);
        // Unrelated channels/blocks may remain active indefinitely. Keep
        // replay resources only for a block/content with active obligations.
        bool prepaid = false;
        std::set<ContentKey> live;
        for (const auto& item : pages) if (auto page = item.second.lock()) {
            prepaid |= page->block_prepaid && !page->logical;
            if ((page->block_prepaid || page->outstanding_globals) && page->logical)
                live.insert({page->logical->block,item.first.second});
        }
        for (const auto& item : attempts) {
            const auto& page = item.second.input;
            if (page->logical) live.insert({page->logical->block,page->content});
        }
        for (const auto& item : pages) if (auto page = item.second.lock()) {
            if (!stop && (prepaid || (page->logical && live.count({page->logical->block,item.first.second})))) continue;
            page->provisioned.clear();
            page->descriptors.clear();
            page->lane.reset();
        }
        collect();
        trace.flush();
        return changed;
    }

    ByteStore& store;
    WriteLimits limits;
    ResourcePool memory;
    PayloadRegistry registry;
    std::filesystem::path trace_file;
    std::ofstream trace;
    std::uint64_t sequence = 0;
    Tick now{};
    std::map<PageKey,std::weak_ptr<InputPage>> pages;
    std::map<AttemptKey,Attempt> attempts;
    std::map<GlobalRequestId,Ticket> tickets;
    std::map<Address,std::shared_ptr<Destination>> published;
    std::weak_ptr<const PhysicalReadVersion> erased_template;
    WriteStats counters;
    std::optional<WriteTicketState> stop;
    StoreFault next_fault = StoreFault::None;
    HostConfiguration host;
};

WriteLifecycle::WriteLifecycle(ByteStore& store, WriteLimits limits)
    : impl_(std::make_unique<Impl>(store, limits)) {}
WriteLifecycle::~WriteLifecycle() {
    for (auto& item : impl_->attempts) impl_->abandon(item.second);
}
void WriteLifecycle::configure_host(const HostConfiguration& host) { impl_->host = host; }

std::optional<std::vector<ByteSlice>> WriteLifecycle::capture_pages(std::size_t bytes, const PageReader& read) {
    auto& s = *impl_;
    if (s.stop || s.store.stop_reason()) throw StoreStopped();
    if (!read || !bytes || bytes % dlu_bytes) throw std::invalid_argument("whole initialization pages required");
    auto reservation = s.memory.try_reserve({bytes, 0, 0});
    if (!reservation) return {};
    std::vector<ByteSlice> snapshots;
    snapshots.reserve(bytes / dlu_bytes);
    std::array<std::uint8_t, dlu_bytes> scratch;
    for (std::size_t offset = 0; offset < bytes; offset += dlu_bytes) {
        read(offset, scratch.data());
        auto capture = std::make_shared<Capture>(s.registry.capture(*reservation, scratch.data(), scratch.size()));
        snapshots.push_back({std::move(capture), 0, dlu_bytes});
    }
    return snapshots;
}

std::optional<ByteSlice> WriteLifecycle::try_capture(const std::uint8_t* bytes, std::size_t size) {
    auto& s = *impl_;
    if (s.stop || s.store.stop_reason()) return {};
    if (!bytes || !size || size % host_unit_bytes) throw std::invalid_argument("invalid captured write range");
    auto held = s.memory.try_reserve({size, 0, 0});
    if (!held) return {};
    return ByteSlice{std::make_shared<Capture>(s.registry.capture(*held, bytes, size)), 0, size};
}
InputAdmission WriteLifecycle::try_submit_page(SimulationSession& session, GlobalRequest request,
                                               const std::uint8_t* bytes, std::size_t n) {
    if (n != dlu_bytes || request.bytes != n || request.address.value % dlu_bytes || request.op != Op::Write)
        throw std::invalid_argument("CPU page write requires an aligned 4 KiB write request");
    if (stop_reason()) return {InputDisposition::BackendError, fragments_per_dlu, session.input_capacity()};
    if (n > impl_->limits.capture_bytes) return {InputDisposition::TooLarge, fragments_per_dlu, session.input_capacity()};
    auto payload = try_capture(bytes, n);
    if (!payload) return {stop_reason() ? InputDisposition::BackendError : InputDisposition::Backpressured,
                          fragments_per_dlu, session.input_capacity()};
    request.bytes_source = std::move(*payload);
    return session.try_submit(request);
}
InputDisposition WriteLifecycle::reserve_block(const std::vector<DluKey>& dlus, std::uint64_t content,
                                               BlockReservation& out) try {
    auto& s = *impl_;
    if (s.stop || s.store.stop_reason()) return InputDisposition::BackendError;
    if (!out.pages_.empty() || dlus.empty()) throw std::invalid_argument("fresh nonempty block reservation required");
    s.collect();
    if (dlus.size() > s.limits.max_tickets || !s.fits(dlus.size(),dlus.size(),false) ||
        !s.fits_idle_owners(dlus.size(),dlus.size())) return InputDisposition::TooLarge;
    if (s.tickets.size() + s.future_tickets() > s.limits.max_tickets - dlus.size())
        return InputDisposition::Backpressured;
    const auto per_page = checked_mul(s.rounds(), checked_add(1, checked_mul(dlus.size(),s.host.max_replay_passes)));
    const auto descriptors = checked_mul(per_page,dlus.size());
    if (descriptors > s.limits.max_attempt_descriptors) return InputDisposition::TooLarge;
    if (descriptors > s.remaining_descriptors()) return InputDisposition::Backpressured;
    BlockReservation draft;
    draft.pages_.reserve(dlus.size());
    std::map<PageKey,std::weak_ptr<InputPage>> index;
    for (auto key : dlus) {
        PageKey id{key,content};
        if (index.count(id) || s.pages.count(id)) throw std::invalid_argument("duplicate physical block reservation");
        auto page = std::make_shared<InputPage>();
        if (!s.provision(*page)) return InputDisposition::Backpressured;
        page->ticket_reserve = 1;
        page->block_prepaid = true;
        page->descriptors = s.descriptor_nodes(per_page);
        index.emplace(id,page);
        draft.pages_.push_back(std::move(page));
    }
    if (s.store.stop_reason()) return InputDisposition::BackendError;
    s.pages.merge(index);
    out = std::move(draft);
    return InputDisposition::Registered;
} catch (const StoreStopped&) {
    return InputDisposition::BackendError;
}
InputDisposition WriteLifecycle::reserve_batch(std::vector<PreparedGlobal>& batch) {
    try { return impl_->reserve(batch); }
    catch (const StoreStopped&) { return InputDisposition::BackendError; }
}

InputDisposition WriteLifecycle::reserve_with_reads(std::vector<PreparedGlobal>& batch) {
    try { return impl_->reserve(batch, true); }
    catch (const StoreStopped&) { return InputDisposition::BackendError; }
}
void WriteLifecycle::register_erased_template(const std::shared_ptr<const PhysicalReadVersion>& page) {
    if (!impl_->erased_template.expired()) throw std::logic_error("read template already installed");
    impl_->erased_template = page;
}

void WriteLifecycle::accepted(const HostCommand& command, const std::vector<CommandFragment>& parts,
                              const std::vector<FragmentBinding>& bindings, Generation gen, Tick at) {
    auto& s = *impl_;
    s.now = at;
    if (s.stop) return;
    if (parts.empty() || parts.size() != bindings.size()) throw std::logic_error("incomplete physical write binding");
    const AttemptKey key{parts.front().key,gen};
    auto input = std::dynamic_pointer_cast<const InputPage>(bindings.front().slice.source);
    if (!input) throw std::logic_error("accepted fragment lacks a physical input page");
    auto found = s.attempts.find(key);
    if (found == s.attempts.end()) {
        auto owner = s.pages.at({key.first,bindings.front().content}).lock();
        if (owner != input) throw std::logic_error("model accepted foreign input");
        if (owner->descriptors.empty())
            throw std::logic_error("model exceeded reserved legal attempt bound");
        auto node = std::move(owner->descriptors.back());
        owner->descriptors.pop_back();
        node.key() = key;
        auto& next = node.mapped();
        next.input = owner;
        found = s.attempts.insert(std::move(node)).position;
        try { s.bind_storage(found->second); }
        catch (const std::logic_error&) {
            if (!s.store.stop_reason()) throw;
            s.fail(WriteTicketState::BackendError);
            return;
        }
    }
    auto& attempt = found->second;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        const auto& binding = bindings[i];
        const auto slot = parts[i].slot;
        if (binding.slice.source != attempt.input || binding.slice.offset != slot * host_unit_bytes ||
            binding.slice.length != host_unit_bytes || (attempt.received & bit(slot)))
            throw std::logic_error("accepted slot differs from reserved input");
        attempt.received |= bit(slot);
        s.log("accepted", binding.parent, command.id, key.first, gen, attempt.received,
              0, {}, attempt.storage.pending);
    }
    ++s.counters.accepted_commands;
    s.counters.accepted_fragments += parts.size();
}
void WriteLifecycle::program_issued(const ProgramOperation& op, std::uint64_t epoch, Tick at) {
    auto& s = *impl_;
    s.now = at;
    if (s.stop) return;
    auto& a = s.attempts.at({op.dlu,op.context});
    if (a.issued || a.received != full_page) throw std::logic_error("program issue without complete fixed source");
    a.issued = true;
    a.version->epoch = epoch;
    a.version->operation = op.id;
    a.fault = s.next_fault;
    s.next_fault = StoreFault::None;
    ++s.counters.program_issued;
    s.log("program-issued", {}, {}, op.dlu, op.context, a.received, epoch, op.id, a.version->extent);
}
void WriteLifecycle::program_finished(const ProgramOperation& op, ProgramOutcome outcome, Tick at) {
    auto& s = *impl_;
    s.now = at;
    if (s.stop) return;
    auto& a = s.attempts.at({op.dlu,op.context});
    auto& dest = a.version;
    if (a.finished || dest->operation != op.id) throw std::logic_error("unknown or duplicate program finish");
    a.finished = true;
    dest->model_success = outcome == ProgramOutcome::Success;
    if (dest->model_success) {
        s.published[address(op.physical)] = dest;
        for (auto& entry : s.tickets) {
            auto& ticket = entry.second;
            if (ticket.result.model_tick) continue;
            for (std::size_t i = 0; i < ticket.pages.size(); ++i)
                if (ticket.pages[i] == a.input) ticket.dependencies[i] = dest->bytes_ready;
        }
    }
    if (outcome == ProgramOutcome::FailedUnusable) {
        const auto block = block_of(op.physical);
        for (auto it = s.published.lower_bound({block,0}); it != s.published.end() && it->first.first == block;)
            it = s.published.erase(it);
    }
    ++s.counters.program_finished;
    s.log(dest->model_success ? "program-success" : "program-model-failure",
          {}, {}, op.dlu, op.context, a.received, dest->epoch, op.id, dest->extent);
}
void WriteLifecycle::retired(const DluCompletion& completion, Tick at) {
    auto& s = *impl_;
    s.now = at;
    if (s.stop) return;
    auto& a = s.attempts.at({completion.key,completion.generation});
    a.retired = true;
    s.log("pending-retired", {}, {}, completion.key, completion.generation, a.received,
          0, {}, a.storage.pending);
}
void WriteLifecycle::erased(PhysicalBlockKey block, std::uint64_t epoch, Tick at) {
    auto& s = *impl_;
    s.now = at;
    for (auto it = s.published.lower_bound({block,0}); it != s.published.end() && it->first.first == block;)
        it = s.published.erase(it);
    ++s.counters.erases;
    s.log("erase", {}, {}, {block.channel,{}}, {}, 0, epoch);
}
void WriteLifecycle::global_finished(const WorkResult& result, Tick at) {
    auto& s = *impl_;
    s.now = at;
    auto found = s.tickets.find(result.id);
    if (found == s.tickets.end()) return; // Read-only Globals have no P3 write ticket.
    auto& ticket = found->second;
    if (ticket.result.model_tick) throw std::logic_error("duplicate Global completion");
    ticket.result.model_tick = at;
    s.log("global-model-finish", result.id);
    for (const auto& page : ticket.pages) {
        if (!--page->outstanding_globals) page->ticket_reserve = 0;
    }
    if (!terminal(ticket.result.state)) {
        ticket.result.state = result.state == LogicalResult::Success ?
            WriteTicketState::AwaitPayload : (ticket.cancelled ? WriteTicketState::Cancelled : WriteTicketState::ModelError);
        s.settle(ticket, result.id);
    }
    if (ticket.taken) s.tickets.erase(found);
}
void WriteLifecycle::after_batch(Tick at) { impl_->now = at; poll(); }
void WriteLifecycle::poll() { impl_->progress(false); }
void WriteLifecycle::drain_io() {
    // A read captures one ready mask. A following pass consumes fragments
    // that became ready while that read was already queued.
    auto& s = *impl_;
    while (s.progress(true) && !s.stop) {}
}
void WriteLifecycle::abort() {
    auto& s = *impl_;
    s.fail(WriteTicketState::Cancelled);
    s.progress(false);
}
WriteTicketState WriteLifecycle::status(GlobalRequestId id) const {
    const auto& t = impl_->tickets.at(id);
    return t.cancelled ? WriteTicketState::Cancelled : t.result.state;
}
RequestCancel WriteLifecycle::cancel(GlobalRequestId id) {
    auto it = impl_->tickets.find(id);
    if (it == impl_->tickets.end() || it->second.taken) return RequestCancel::Unknown;
    auto& t = it->second;
    if (t.cancelled || t.result.state == WriteTicketState::Cancelled) {
        impl_->log("cancel-already",id);
        return RequestCancel::AlreadyCancelled;
    }
    if (terminal(t.result.state)) {
        impl_->log("cancel-too-late",id);
        return RequestCancel::TooLate;
    }
    t.cancelled = true;
    impl_->log("cancel-accepted",id);
    return RequestCancel::Accepted;
}
std::optional<WriteCompletion> WriteLifecycle::take(GlobalRequestId id) {
    auto it = impl_->tickets.find(id);
    if (it == impl_->tickets.end() || it->second.taken || !terminal(it->second.result.state)) return {};
    const auto completion = it->second.result;
    if (completion.model_tick) impl_->tickets.erase(it);
    else it->second.taken = true;
    return completion;
}
std::optional<PendingState> WriteLifecycle::pending(DluKey key) const {
    auto i = impl_->attempts.lower_bound({key,Generation{}});
    for (; i != impl_->attempts.end() && !(key < i->first.first); ++i)
        if (!i->second.retired) {
            const auto& a = i->second;
            return PendingState{i->first.second, a.received,
                                a.pending_version->ready_mask,a.storage.pending};
        }
    return {};
}
std::optional<NandPage> WriteLifecycle::nand(PhysicalNandAddress page) const {
    auto i = impl_->published.find(address(page));
    if (i == impl_->published.end()) return {};
    const auto& p = *i->second;
    return NandPage{p.epoch,p.operation,p.extent,p.ready};
}
std::optional<StoreJob> WriteLifecycle::program_io(DluKey key) const {
    auto i = impl_->attempts.lower_bound({key,Generation{}});
    for (; i != impl_->attempts.end() && !(key < i->first.first); ++i)
        if (i->second.program_copy) return i->second.program_copy;
    return {};
}
std::optional<StoreJob> WriteLifecycle::pending_io(DluKey key) const {
    auto i = impl_->attempts.lower_bound({key,Generation{}});
    for (; i != impl_->attempts.end() && !(key < i->first.first); ++i)
        if (i->second.snapshot) return i->second.snapshot;
    return {};
}
std::shared_ptr<const PhysicalReadVersion> WriteLifecycle::pin_pending(
        DluKey key, Generation generation, std::uint32_t slot) const {
    auto it = impl_->attempts.find({key,generation});
    if (slot >= fragments_per_dlu || it == impl_->attempts.end() || it->second.retired ||
        !(it->second.received & bit(slot))) throw std::logic_error("read selected an absent Pending fragment");
    return it->second.pending_version;
}
std::shared_ptr<const PhysicalReadVersion> WriteLifecycle::pin_nand(
        PhysicalNandAddress page, std::uint64_t epoch) const {
    auto it = impl_->published.find(address(page));
    if (it == impl_->published.end() || it->second->epoch != epoch)
        throw std::logic_error("issued sense has no matching published NAND version");
    return it->second;
}
void WriteLifecycle::inject_next_program(StoreFault fault) { impl_->next_fault = fault; }
WriteStats WriteLifecycle::stats() const { return impl_->counters; }
WriteLimits WriteLifecycle::limits() const noexcept { return impl_->limits; }
std::uint64_t WriteLifecycle::store_session() const noexcept { return impl_->store.session(); }
std::size_t WriteLifecycle::captured_bytes() const { return impl_->memory.used().payload_bytes; }
std::size_t WriteLifecycle::tickets() const { return impl_->tickets.size(); }
std::optional<WriteTicketState> WriteLifecycle::stop_reason() const {
    if (impl_->stop) return impl_->stop;
    if (impl_->store.stop_reason()) return WriteTicketState::BackendError;
    return {};
}
const std::filesystem::path& WriteLifecycle::trace_path() const { return impl_->trace_file; }

} // namespace hbf_eventlab::data
