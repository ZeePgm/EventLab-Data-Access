#include "hbf_eventlab/data/read_lifecycle.hpp"
#include <algorithm>
#include <chrono>
#include <fstream>
#include <map>
#include <set>

namespace hbf_eventlab::data {
namespace {
enum class Action { Read, Fill, InitializeErased };

// A model slot can change generations while its old physical copy is still
// in use. The successor can be bound immediately, and writes the slot only
// after the predecessor's last real reader has released it.
struct CacheVersion {
    CacheFill fill{};
    PhysicalNandAddress page{};
    std::uint64_t epoch = 0;
    std::optional<OperationId> program;
    std::weak_ptr<CacheVersion> previous;
    StoreExtent extent;
    bool ready = false;
};
struct CacheSlot {
    StoreExtent allocation;
    bool used = false;
    std::weak_ptr<CacheVersion> last;
    std::shared_ptr<CacheVersion> visible;
};
using CacheBank = std::array<CacheSlot,2>;
struct Child {
    BankKey bank{};
    std::shared_ptr<const PhysicalReadVersion> version;
    std::shared_ptr<CacheVersion> cache;
    std::uint32_t offset = 0;
    unsigned revision = 0;
    bool fixed = false, copied = false, delivered = false, host_finished = false, host_success = false;
    std::string reason;
};
struct Parent {
    ReadResult result;
    std::vector<Child> children;
    bool consumed = false;
    std::weak_ptr<const GlobalRequestId> claimant;
    bool published = false;
    bool cancelled = false, delivery_ready = false;
};
using Parents = std::map<GlobalRequestId,Parent>;
struct Issued {
    GlobalRequestId id;
    std::size_t index;
    unsigned revision;
    StoreJob job;
    Action action;
    StoreRange range{0, dlu_bytes};
};
bool terminal(ReadTicketState state) {
    return state != ReadTicketState::InFlight && state != ReadTicketState::AwaitPayload;
}
const char* name(ReadSource source) {
    switch (source) {
    case ReadSource::None: return "none";
    case ReadSource::Pending: return "pending";
    case ReadSource::Cache: return "cache";
    case ReadSource::Nand: return "nand";
    case ReadSource::ErasedNand: return "erased-nand";
    }
    throw std::logic_error("unknown read source");
}
} // namespace

struct ReadLifecycle::Impl {
    Impl(ByteStore& s,WriteLifecycle& w,ReadLimits l)
        : store(s), writes(w), limits(l),
          trace_file(s.trace_base().native() + std::filesystem::path(".read.tsv").native()) {
        if (!limits.max_parents || !limits.max_fragments) throw std::invalid_argument("positive read limits required");
        if (s.session() != w.store_session()) throw std::invalid_argument("read and write ports need the same store");
        if (std::filesystem::exists(trace_file)) throw std::invalid_argument("read audit already exists");
        trace.open(trace_file);
        trace << "wall_ns\ttick\tevent\tparent\trequest_offset\tcommand\tsource\tgeneration\tepoch\toperation"
                 "\tcache_slot\tcache_generation\tregion\textent\tallocation_generation\tfile_offset\tjob"
                 "\tnand_program\tchannel\tdie\tbank\tblock\tpage\tpage_offset\towner_sequence\n";
        if (!trace) throw std::runtime_error("cannot open read audit");
        auto erased = store.allocate_writable(StoreRegion::Nand);
        if (!erased) throw std::invalid_argument("read port requires a reserved erased NAND template");
        erased_page = std::make_shared<PhysicalReadVersion>();
        erased_page->extent = std::move(*erased);
        writes.register_erased_template(erased_page);
    }
    ~Impl() { if (active) store.abandon(active->job); }

    void log(const char* event, GlobalRequestId id, const ReadFragmentResult& f = {},
             const StoreExtent& extent = {}, std::optional<StoreJob> job = {}) {
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        trace << ns << '\t' << now.value << '\t' << event << '\t' << id.value << '\t' << f.request_offset
              << '\t' << f.command.value << '\t' << name(f.source) << '\t' << f.generation.value << '\t' << f.epoch
              << '\t';
        if (f.operation) trace << f.operation->value;
        trace << '\t';
        if (f.cache) trace << f.cache->slot << '\t' << f.cache->generation.value;
        else trace << '\t';
        trace << '\t';
        if (extent) trace << static_cast<unsigned>(extent.region()) << '\t' << extent.id().slot << '\t'
                          << extent.id().generation << '\t' << extent.offset();
        else trace << "\t\t\t";
        trace << '\t';
        if (job) trace << job->generation;
        trace << '\t';
        if (f.nand_program) trace << f.nand_program->value;
        trace << '\t';
        if (f.physical) {
            const auto& p = *f.physical;
            trace << p.channel << '\t' << p.die << '\t' << p.bank << '\t' << p.block << '\t' << p.page << '\t' << p.byte_offset;
        } else trace << "\t\t\t\t\t";
        trace << '\t' << ++sequence << '\n';
        if (!trace) throw std::runtime_error("read audit failed");
    }
    void release_scratch() {
        if (scratch && profile) profile("release-read-scratch",{},0,scratch->size());
        scratch.reset();
    }
    void halt(ReadTicketState reason) {
        if (stopped) return;
        stopped = reason;
        if (active) store.abandon(active->job);
        active.reset();
        lane.reset();
        release_scratch();
        for (auto& item : parents) {
            auto& p = item.second;
            if (terminal(p.result.state)) continue;
            p.result.state = p.cancelled ? ReadTicketState::Cancelled : reason;
            p.result.bytes.clear();
            for (auto& c : p.children) { c.version.reset(); c.cache.reset(); }
            log(reason == ReadTicketState::Cancelled ? "cancelled" : "backend-error",item.first);
        }
        banks.clear();
    }
    void check_stop() {
        auto reason = writes.stop_reason();
        if (reason) halt(*reason == WriteTicketState::Cancelled ? ReadTicketState::Cancelled : ReadTicketState::BackendError);
    }
    InputDisposition reserve(std::vector<PreparedGlobal>& batch) {
        check_stop();
        if (stopped) return InputDisposition::BackendError;
        std::size_t count = 0, fragments = 0;
        std::set<BankKey> touched;
        for (const auto& item : batch) if (item.request.op == Op::Read) {
            ++count;
            fragments = checked_add(fragments,item.fragments.size());
            for (const auto& f : item.fragments) {
                const auto& b = f.logical.block;
                touched.insert({b.channel,b.die,b.bank});
            }
        }
        if (!count) return writes.reserve_batch(batch);
        std::set<std::pair<DluKey,std::uint64_t>> write_pages;
        for (const auto& item : batch) if (item.request.op==Op::Write)
            for (const auto& f : item.fragments)
                write_pages.emplace(DluKey{f.address.channel, LocalDlu{f.address.local.value/dlu_bytes}},
                                    item.request.content);
        const auto& cap = store.config();
        if (write_pages.size() >= std::min({cap.jobs,cap.buffers,cap.working_pages}))
            return InputDisposition::TooLarge; // A mixed batch must also reserve the read path.
        if (count > limits.max_parents || fragments > limits.max_fragments ||
            touched.size() > store.config().region_pages[static_cast<unsigned>(StoreRegion::Cache)] / 2)
            return InputDisposition::TooLarge;
        if (parents.size() > limits.max_parents - count || admitted_fragments > limits.max_fragments - fragments)
            return InputDisposition::Backpressured;
        std::optional<StoreLane> new_lane;
        std::shared_ptr<StoreWorkingPage> new_scratch;
        if (!lane) {
            new_lane = store.try_reserve_lane();
            if (!new_lane) return InputDisposition::Backpressured;
            new_scratch = store.try_working_page();
            if (!new_scratch) return InputDisposition::Backpressured;
        }
        // Prepare nodes and both possible fill slots per addressed physical bank.
        // A zone swap preserves die/bank; block replacement is bank-local.
        std::map<BankKey,CacheBank> new_banks;
        std::map<BankKey,std::array<StoreExtent,2>> extras;
        for (auto key : touched) {
            auto b = banks.find(key);
            auto& allocated = extras[key];
            if (b == banks.end()) new_banks.try_emplace(key);
            for (std::size_t i = 0; i < allocated.size(); ++i) {
                if (b != banks.end() && b->second[i].allocation) continue;
                auto extent = store.allocate_writable(StoreRegion::Cache);
                if (!extent) return InputDisposition::Backpressured;
                allocated[i] = std::move(*extent);
            }
        }
        Parents pending;
        for (const auto& item : batch) if (item.request.op == Op::Read) {
            auto& parent = pending.try_emplace(item.request.id).first->second;
            parent.children.resize(item.fragments.size());
            parent.result.fragments.resize(item.fragments.size());
            parent.result.bytes.resize(item.request.bytes);
            for (std::size_t i = 0; i < item.fragments.size(); ++i) {
                const auto& f = item.fragments[i];
                const auto& b = f.logical.block;
                auto& c = parent.children[i];
                c.bank = {b.channel,b.die,b.bank};
                c.cache = std::make_shared<CacheVersion>();
                parent.result.fragments[i].request_offset = f.binding.request_offset;
            }
        }
        const auto result = writes.reserve_with_reads(batch);
        if (result != InputDisposition::Registered) return result;
        banks.merge(new_banks);
        for (auto& item : extras) {
            auto& bank = banks.at(item.first);
            for (std::size_t i = 0; i < bank.size(); ++i) if (item.second[i]) {
                bank[i].allocation = std::move(item.second[i]);
                bank[i].used = false;
            }
        }
        if (new_lane) {
            lane = std::move(new_lane);
            scratch = std::move(new_scratch);
            if (profile) profile("allocate-read-scratch",{},0,scratch->size());
        }
        admitted_fragments += fragments;
        if(profile)for(const auto& item:pending)profile("result-admitted",item.first,0,item.second.result.bytes.capacity());
        parents.merge(pending);
        return result;
    }

    std::pair<Child&,ReadFragmentResult&> child(const FragmentBinding& binding) {
        auto& parent = parents.at(binding.parent);
        const auto i = binding.request_offset / host_unit_bytes;
        if (binding.request_offset % host_unit_bytes || i >= parent.children.size())
            throw std::logic_error("invalid read fragment offset");
        return {parent.children[i],parent.result.fragments[i]};
    }
    void selected(Child& c,ReadFragmentResult& f,CommandId cmd,ReadSource src,std::uint32_t offset) {
        if (offset % host_unit_bytes || offset >= dlu_bytes || (c.fixed && f.source != ReadSource::Cache))
            throw std::logic_error("invalid read source selection");
        ++c.revision;
        c.fixed = true;
        c.copied = false;
        c.offset = offset;
        f.command = cmd;
        f.source = src;
        f.extent.reset();
        f.cache.reset();
        f.physical.reset();
        f.nand_program.reset();
        f.epoch = 0;
    }
    void settle(GlobalRequestId id,Parent& p) {
        if (!p.result.model_tick || terminal(p.result.state)) return;
        std::optional<std::uint64_t> first_error;
        for (std::size_t i = 0; i < p.children.size(); ++i) {
            const auto& c = p.children[i];
            const auto& f = p.result.fragments[i];
            if (!c.host_finished || (f.source != ReadSource::None && !c.copied)) return;
            if (c.host_success && (!c.delivered || !c.copied || f.status != ReadStatus::Success))
                throw std::logic_error("successful Host read lacks delivered bytes");
            if (!c.host_success && !first_error) first_error = f.request_offset;
        }
        if (p.cancelled) {
            p.result.state = ReadTicketState::Cancelled;
            p.result.bytes.clear();
            log("cancel-settled",id);
        } else if (first_error) {
            p.result.error_offset = first_error;
            p.result.reason = p.children[*first_error / host_unit_bytes].reason;
            p.result.state = ReadTicketState::ModelError;
            p.result.bytes.clear();
            log("external-model-error",id);
        } else {
            if (!p.delivery_ready) {
                p.delivery_ready = true;
                log("delivery-ready",id);
            }
            if (held_publication == id) return;
            p.result.state = ReadTicketState::Ready;
            ++counters.external_ready;
            log("external-ready",id);
        }
    }

    // Release unused admission reservations as soon as the model has made
    // its choice. Only live model tags and fixed I/O protect old generations.
    void collect() {
        bool need_lane = false;
        for (const auto& item : parents) if (!terminal(item.second.result.state))
            for (const auto& c : item.second.children)
                need_lane |= !c.host_finished || (c.fixed && !c.copied);
        if (!need_lane && !active) {
            lane.reset();
            release_scratch();
        }
        for (auto b = banks.begin(); b != banks.end();) {
            bool may_fill = false;
            for (const auto& p : parents) if (!terminal(p.second.result.state)) {
                for (const auto& c : p.second.children)
                    if (!c.fixed && !c.host_finished && !(c.bank < b->first) && !(b->first < c.bank)) may_fill = true;
                if (may_fill) break;
            }
            auto& bank = b->second;
            if (!may_fill) for (auto& slot : bank)
                if (!slot.visible && slot.last.expired()) slot.allocation = {};
            if (!bank[0].allocation && !bank[1].allocation) b = banks.erase(b);
            else ++b;
        }
    }
    bool prepare_cache(CacheVersion& v) {
        if (v.extent) return true;
        if (!v.previous.expired()) return false;
        auto& slot = banks.at(v.fill.bank).at(v.fill.slot);
        if (!slot.allocation) throw std::logic_error("unreserved Cache fill");
        if (slot.used && !store.try_renew(slot.allocation)) return false;
        v.extent = slot.allocation;
        slot.used = true;
        return true;
    }
    bool start(GlobalRequestId id,std::size_t i,Parent& p) {
        auto& c = p.children[i];
        auto& f = p.result.fragments[i];
        if (held || held_parent == id || !c.fixed || c.copied || f.source == ReadSource::None) return false;
        StoreExtent source;
        Action action = Action::Read;
        if (f.source == ReadSource::Cache) {
            if (!c.cache->ready) return false;
            source = c.cache->extent;
        } else {
            if (f.source == ReadSource::Nand && !prepare_cache(*c.cache)) return false;
            if (f.source == ReadSource::ErasedNand && !erased_page->ready_mask) {
                action = Action::InitializeErased;
            } else if (!(c.version->ready_mask & (std::uint64_t{1} << (c.offset / host_unit_bytes)))) return false;
            source = c.version->extent;
        }
        if (!source || !lane) throw std::logic_error("fixed source or progress lane missing");
        std::optional<StoreJob> job;
        StoreRange range{0, dlu_bytes};
        if (action == Action::InitializeErased) {
            scratch->fill(0xff);
            job = store.try_write(*lane,source,scratch->data());
            log("erased-template-write",id,f,source,job);
        } else {
            // A NAND sense supplies a full Cache fill. Other sources supply
            // the requested sector, widened only to the medium's native granule.
            if (f.source != ReadSource::Nand)
                range = store.read_window(c.offset, host_unit_bytes);
            if(profile)profile("source-eligible",id,f.request_offset,range.bytes);
            job = store.try_read(*lane,source,range.bytes,range.offset,next_fault);
            next_fault = StoreFault::None;
            f.extent = source.id();
            if (f.source == ReadSource::Pending) ++counters.pending_reads;
            else if (f.source == ReadSource::Cache) ++counters.cache_reads;
            else ++counters.nand_reads;
            log("source-read",id,f,source,job);
        }
        if (!job) throw std::logic_error("reserved read lane busy");
        active = Issued{id,i,c.revision,*job,action,range};
        return true;
    }
    bool complete(bool wait) {
        const auto current = *active;
        auto& p = parents.at(current.id);
        auto& c = p.children.at(current.index);
        auto& f = p.result.fragments.at(current.index);
        auto* output = current.action == Action::Read ? scratch->data() : nullptr;
        auto done = wait ? std::optional<StoreCompletion>{store.wait(current.job,output,scratch->size())}
                         : store.try_take(current.job,output,scratch->size());
        if (!done) return false;
        active.reset();
        if (done->status != StoreStatus::Ok || done->actual_bytes != current.range.bytes) {
            halt(ReadTicketState::BackendError);
            return true;
        }
        if (current.action == Action::InitializeErased) {
            erased_page->ready_mask = UINT64_MAX;
            return true;
        }
        if (current.revision != c.revision) return true;
        if (current.action == Action::Read) {
            if (f.source != ReadSource::ErasedNand) {
                std::copy_n(scratch->data()+(c.offset-current.range.offset),host_unit_bytes,p.result.bytes.data()+f.request_offset);
                if(profile)profile("result-copy",current.id,f.request_offset,host_unit_bytes);
            }
            if (f.source == ReadSource::Nand) {
                auto job = store.try_write(*lane,c.cache->extent,scratch->data());
                if (!job) throw std::logic_error("reserved Cache fill lane busy");
                active = Issued{current.id,current.index,c.revision,*job,Action::Fill};
                ++counters.cache_writes;
                log("cache-write",current.id,f,c.cache->extent,job);
                return true;
            }
        } else c.cache->ready = true;
        c.copied = true;
        c.version.reset();
        c.cache.reset();
        log("bytes-complete",current.id,f);
        return true;
    }
    bool progress(bool wait) {
        check_stop();
        if (stopped) return false;
        bool changed = false;
        try {
            if (active) changed = complete(wait);
            if (!active && !stopped) {
                for (auto& entry : parents) {
                    auto& p = entry.second;
                    if (terminal(p.result.state)) continue;
                    for (std::size_t i = 0; i < p.children.size(); ++i) {
                        if (start(entry.first,i,p)) { changed = true; break; }
                    }
                    if (active) break;
                }
            }
        } catch (const StoreStopped&) { halt(ReadTicketState::BackendError); }
        if (!stopped) {
            for (auto& item : parents) settle(item.first,item.second);
            collect();
        }
        for (auto p = parents.begin(); p != parents.end();) {
            if (p->second.consumed && (!active || active->id != p->first)) {
                admitted_fragments -= p->second.children.size();
                if(profile)profile("result-release",p->first,0,p->second.result.bytes.capacity());
                p = parents.erase(p);
            } else ++p;
        }
        trace.flush();
        return changed;
    }

    ByteStore& store;
    WriteLifecycle& writes;
    ReadLimits limits;
    ProfileObserver profile;
    std::map<BankKey,CacheBank> banks;
    Parents parents;
    std::size_t admitted_fragments = 0;
    std::optional<StoreLane> lane;
    std::optional<Issued> active;
    std::shared_ptr<PhysicalReadVersion> erased_page;
    std::shared_ptr<StoreWorkingPage> scratch;
    std::filesystem::path trace_file;
    std::ofstream trace;
    std::uint64_t sequence = 0;
    Tick now{};
    ReadStats counters;
    HostConfiguration pending_host;
    bool attached = false;
    bool held = false;
    std::optional<GlobalRequestId> held_parent;
    std::optional<GlobalRequestId> held_publication;
    std::optional<ReadTicketState> stopped;
    StoreFault next_fault = StoreFault::None;
};

ReadLifecycle::ReadLifecycle(ByteStore& store,WriteLifecycle& writes,ReadLimits limits)
    : impl_(std::make_unique<Impl>(store,writes,limits)) {}
ReadLifecycle::~ReadLifecycle() = default;
ReadTicketState ReadLifecycle::status(GlobalRequestId id) const {
    const auto& p = impl_->parents.at(id);
    return p.cancelled ? ReadTicketState::Cancelled : p.result.state;
}
RequestCancel ReadLifecycle::cancel(GlobalRequestId id) {
    auto it = impl_->parents.find(id);
    if (it == impl_->parents.end() || it->second.consumed) return RequestCancel::Unknown;
    auto& p = it->second;
    if (p.cancelled || p.result.state == ReadTicketState::Cancelled) {
        impl_->log("cancel-already",id);
        return RequestCancel::AlreadyCancelled;
    }
    if (terminal(p.result.state)) {
        impl_->log("cancel-too-late",id);
        return RequestCancel::TooLate;
    }
    p.cancelled = true;
    impl_->log("cancel-accepted",id);
    impl_->settle(id,p);
    return RequestCancel::Accepted;
}
const ReadResult* ReadLifecycle::find_result(GlobalRequestId id,
                                             const std::shared_ptr<const GlobalRequestId>& claimant) const {
    auto it = impl_->parents.find(id);
    if (it == impl_->parents.end() || it->second.consumed || !terminal(it->second.result.state) ||
        (!claimant && it->second.published) || it->second.claimant.lock() != claimant) return nullptr;
    return &it->second.result;
}
const ReadResult* ReadLifecycle::peek(GlobalRequestId id) const { return find_result(id, {}); }
std::optional<ReadResultClaim> ReadLifecycle::try_claim(GlobalRequestId id) {
    if (!peek(id)) return {};
    ReadResultClaim claim(id);
    impl_->parents.at(id).claimant = claim.key_;
    impl_->log("claimed",id);
    return claim;
}
const ReadResult* ReadLifecycle::peek(const ReadResultClaim& claim) const {
    return claim.key_ ? find_result(*claim.key_, claim.key_) : nullptr;
}
void ReadLifecycle::publish(const ReadResultClaim& claim) {
    if (!peek(claim)) throw std::invalid_argument("foreign or stale read claim");
    auto& parent = impl_->parents.at(*claim.key_);
    if (parent.published) throw std::logic_error("read claim already published");
    parent.published = true;
    impl_->log("claim-published",*claim.key_);
}
void ReadLifecycle::consume_result(GlobalRequestId id) {
    auto entry = impl_->parents.find(id);
    impl_->log("consumed",id);
    ++impl_->counters.consumed;
    if (impl_->active && impl_->active->id == id) entry->second.consumed = true;
    else {
        impl_->admitted_fragments -= entry->second.children.size();
        if(impl_->profile)impl_->profile("result-release",id,0,entry->second.result.bytes.capacity());
        impl_->parents.erase(entry);
    }
}
bool ReadLifecycle::consume(GlobalRequestId id) {
    if (!peek(id)) return false;
    consume_result(id);
    return true;
}
bool ReadLifecycle::consume(ReadResultClaim& claim) {
    if (!peek(claim)) return false;
    consume_result(*claim.key_);
    claim.key_.reset();
    return true;
}
std::size_t ReadLifecycle::outstanding_results() const { return impl_->parents.size(); }
std::size_t ReadLifecycle::result_bytes() const {
    std::size_t bytes = 0;
    for (const auto& item : impl_->parents) bytes += item.second.result.bytes.capacity();
    return bytes;
}
ReadStats ReadLifecycle::stats() const { return impl_->counters; }
std::optional<StoreJob> ReadLifecycle::try_read_cache_page(CacheFill fill) const {
    const auto bank = impl_->banks.find(fill.bank);
    if (bank == impl_->banks.end() || fill.slot >= bank->second.size()) return std::nullopt;
    const auto& version = bank->second[fill.slot].visible;
    if (!version || !version->ready || version->fill.generation != fill.generation) return std::nullopt;
    return impl_->store.try_read(version->extent);
}
ReadLimits ReadLifecycle::limits() const noexcept { return impl_->limits; }
WriteLifecycle& ReadLifecycle::write_port() const { return impl_->writes; }
const std::filesystem::path& ReadLifecycle::trace_path() const { return impl_->trace_file; }
void ReadLifecycle::hold_reads(bool held) { impl_->held = held; }
void ReadLifecycle::set_profile_observer(ProfileObserver observer) {impl_->profile=std::move(observer);}
void ReadLifecycle::hold_read(std::optional<GlobalRequestId> id) { impl_->held_parent = id; }
void ReadLifecycle::hold_publication(std::optional<GlobalRequestId> id) { impl_->held_publication = id; }
bool ReadLifecycle::delivery_ready(GlobalRequestId id) const { return impl_->parents.at(id).delivery_ready; }
std::optional<StoreJob> ReadLifecycle::read_io(GlobalRequestId id,std::uint64_t offset) const {
    const auto& active = impl_->active;
    if (!active || active->id != id || offset != active->index * host_unit_bytes) return {};
    return active->job;
}
void ReadLifecycle::inject_next_read(StoreFault fault) { impl_->next_fault = fault; }
void ReadLifecycle::poll() {
    impl_->writes.poll();
    impl_->progress(false);
}
void ReadLifecycle::drain_io() {
    // A fixed read can protect a slot a later write needs, and that write can
    // in turn materialize the next read. Alternate the independent owners.
    do { impl_->writes.drain_io(); } while (impl_->progress(true));
}
void ReadLifecycle::abort() {
    impl_->writes.abort();
    impl_->halt(ReadTicketState::Cancelled);
}
void ReadLifecycle::configure_host(const HostConfiguration& host) {
    if (!impl_->attached) impl_->pending_host = host;
}
void ReadLifecycle::configure_device(const Geometry& geometry) {
    const auto banks = checked_mul(geometry.host_channels,geometry.lanes());
    if (banks > impl_->store.config().region_pages[static_cast<unsigned>(StoreRegion::Cache)] / 2)
        throw std::invalid_argument("physical Cache geometry requires two pages per model bank");
    if (impl_->attached) throw std::logic_error("physical read port already belongs to a model session");
    impl_->writes.configure_host(impl_->pending_host);
    impl_->attached = true;
}
bool ReadLifecycle::admission_stopped() const { return impl_->stopped || impl_->writes.admission_stopped(); }
InputDisposition ReadLifecycle::reserve_batch(std::vector<PreparedGlobal>& batch) {
    try { return impl_->reserve(batch); }
    catch (const StoreStopped&) { impl_->halt(ReadTicketState::BackendError); return InputDisposition::BackendError; }
}
void ReadLifecycle::accepted(const HostCommand& cmd,const std::vector<CommandFragment>& parts,
                             const std::vector<FragmentBinding>& bindings,Generation gen,Tick at) {
    impl_->writes.accepted(cmd,parts,bindings,gen,at);
}
void ReadLifecycle::program_issued(const ProgramOperation& op,std::uint64_t epoch,Tick at) {
    impl_->writes.program_issued(op,epoch,at);
}
void ReadLifecycle::program_finished(const ProgramOperation& op,ProgramOutcome outcome,Tick at) {
    impl_->writes.program_finished(op,outcome,at);
}
void ReadLifecycle::erased(PhysicalBlockKey block,std::uint64_t epoch,Tick at) { impl_->writes.erased(block,epoch,at); }
void ReadLifecycle::retired(const DluCompletion& dlu,Tick at) { impl_->writes.retired(dlu,at); }
void ReadLifecycle::global_finished(const WorkResult& result,Tick at) {
    impl_->writes.global_finished(result,at);
    if (impl_->stopped) return;
    auto p = impl_->parents.find(result.id);
    if (p == impl_->parents.end()) return;
    auto& parent = p->second;
    if (parent.result.model_tick) throw std::logic_error("duplicate read parent completion");
    parent.result.model_tick = at;
    parent.result.state = ReadTicketState::AwaitPayload;
    impl_->now = at;
    impl_->log("model-finished",result.id);
    const bool failed = std::any_of(parent.children.begin(),parent.children.end(),
        [](const Child& c){ return c.host_finished && !c.host_success; });
    if ((result.state == LogicalResult::Success) == failed)
        throw std::logic_error("Host parent and fragment outcomes diverged");
    impl_->settle(result.id,parent);
}
void ReadLifecycle::after_batch(Tick at) {
    impl_->now = at;
    impl_->writes.after_batch(at);
    impl_->progress(false);
}
void ReadLifecycle::pending_read(const FragmentBinding& binding,CommandId cmd,DluKey key,Generation gen,
                                 std::uint32_t slot,Tick at) {
    auto& s = *impl_;
    if (s.stopped) return;
    auto [child,fragment] = s.child(binding);
    s.selected(child,fragment,cmd,ReadSource::Pending,slot*host_unit_bytes);
    child.cache.reset();
    child.version = s.writes.pin_pending(key,gen,slot);
    fragment.generation = gen;
    ++s.counters.pending_bound;
    s.now = at;
    s.log("fixed",binding.parent,fragment,child.version->extent);
}
void ReadLifecycle::cache_read(const FragmentBinding& binding,CommandId cmd,CacheFill fill,
                              std::uint32_t offset,Tick at) {
    auto& s = *impl_;
    if (s.stopped) return;
    auto [child,fragment] = s.child(binding);
    auto version = s.banks.at(fill.bank).at(fill.slot).visible;
    if (!version || version->fill.generation != fill.generation) throw std::logic_error("unowned model Cache pin");
    s.selected(child,fragment,cmd,ReadSource::Cache,offset);
    child.cache = std::move(version);
    fragment.generation = fill.generation;
    fragment.cache = fill;
    fragment.epoch = child.cache->epoch;
    fragment.physical = child.cache->page;
    fragment.physical->byte_offset = offset;
    fragment.nand_program = child.cache->program;
    ++s.counters.cache_bound;
    s.now = at;
    s.log("fixed",binding.parent,fragment,child.cache->extent);
}
void ReadLifecycle::sense_read(const FragmentBinding& binding,const ReadOperation& op,CacheFill fill,
                              std::uint64_t epoch,bool written,Tick at) {
    auto& s = *impl_;
    if (s.stopped) return;
    auto [child,fragment] = s.child(binding);
    s.selected(child,fragment,op.command,written ? ReadSource::Nand : ReadSource::ErasedNand,op.physical.byte_offset);
    if (child.bank < fill.bank || fill.bank < child.bank) throw std::logic_error("sense outside reserved bank");
    auto& slot = s.banks.at(fill.bank).at(fill.slot);
    if (slot.visible) throw std::logic_error("Cache victim still visible when binding new sense");
    auto& version = child.cache;
    version->fill = fill;
    version->page = op.physical;
    version->epoch = epoch;
    if (written) version->program = s.writes.nand(op.physical).value().operation;
    slot.visible = version;
    // An unwritten sense never writes a physical Cache slot. It must not
    // break the dependency between earlier and later materialized fills.
    if (written) {
        version->previous = slot.last;
        slot.last = version;
    }
    child.version = written ? s.writes.pin_nand(op.physical,epoch) : s.erased_page;
    fragment.generation = fill.generation;
    fragment.cache = fill;
    fragment.physical = op.physical;
    fragment.nand_program = version->program;
    fragment.epoch = epoch;
    fragment.operation = op.id;
    ++s.counters.senses;
    s.now = at;
    s.log("fixed",binding.parent,fragment,child.version->extent);
}
void ReadLifecycle::cache_retired(CacheFill fill) noexcept {
    auto b = impl_->banks.find(fill.bank);
    if (b == impl_->banks.end()) return;
    auto& version = b->second[fill.slot].visible;
    if (version && version->fill.generation == fill.generation) version.reset();
}
void ReadLifecycle::read_egress(const FragmentBinding& b,CommandId cmd,ReadStatus status,Tick at) {
    auto& s = *impl_;
    if (s.stopped) return;
    auto [child,f] = s.child(b);
    f.command = cmd;
    f.status = status;
    if (status != ReadStatus::Success && f.source != ReadSource::ErasedNand) {
        // A pinned Cache hit may be superseded by a model error during access.
        // Any physical read already issued owns its extent until OS completion.
        ++child.revision;
        child.cache.reset();
        child.version.reset();
        child.fixed = child.copied = true;
        f.source = ReadSource::None;
        f.extent.reset();
        f.cache.reset();
        f.physical.reset();
        f.nand_program.reset();
        f.epoch = 0;
        f.generation = {};
    }
    s.now = at;
    s.log("egress",b.parent,f);
}
void ReadLifecycle::read_delivered(const FragmentBinding& b,CommandId cmd,ReadStatus status,Tick at) {
    auto& s = *impl_;
    if (s.stopped) return;
    auto [child,f] = s.child(b);
    if (child.delivered) throw std::logic_error("duplicate model read delivery");
    // Error responses can be delivered without occupying an Egress data slot.
    if (!f.status) read_egress(b,cmd,status,at);
    if (f.command != cmd || f.status != status) throw std::logic_error("read delivery changed the fixed response");
    child.delivered = true;
    s.now = at;
    s.log("delivered",b.parent,f);
}
void ReadLifecycle::read_fragment_finished(const FragmentBinding& b,bool success,const std::string& reason,Tick at) {
    auto& s = *impl_;
    if (s.stopped) return;
    auto [child,f] = s.child(b);
    if (child.host_finished) throw std::logic_error("duplicate Host read fragment terminal");
    child.host_finished = true;
    child.host_success = success;
    if (!success) child.reason = reason;
    if (!child.fixed) child.cache.reset(); // dependency failed before a device command
    s.now = at;
    s.log(success ? "host-fragment-success" : "host-fragment-error",b.parent,f);
}
} // namespace hbf_eventlab::data
