#include "hbflab/ssd_transfer.hpp"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <fstream>

namespace hbflab {
using namespace hbf_eventlab;
using data::ReadTicketState;
namespace {
void check(cudaError_t status) {
    if (status != cudaSuccess) throw std::runtime_error(cudaGetErrorString(status));
}
void explicit_stream(cudaStream_t stream) {
    if (!stream || stream == cudaStreamLegacy || stream == cudaStreamPerThread)
        throw std::invalid_argument("explicit CUDA kernel-boundary stream required");
}
enum class State { Free, Capturing, Captured, Uploading, InUse, Retiring };
struct Slot {
    std::uint8_t* host = nullptr;
    std::uint8_t* device = nullptr;
    cudaEvent_t produced = nullptr, begin = nullptr, ready = nullptr, used = nullptr;
    cudaStream_t client = nullptr;
    State state = State::Free;
    std::uint64_t generation = 0;
    std::size_t bytes = 0;
    GlobalRequest request{};
    std::optional<Tick> target;
    std::optional<data::ReadResultClaim> read_claim;
    bool dma_observed = false;
};
} // namespace

struct SsdGpuTransfers::Impl {
    Impl(SimulationSession& session, data::ReadLifecycle& port, std::size_t count,
         const std::filesystem::path& path)
        : sim(session), reads(port), pool(data::allocate_session_id()) {
        if (!sim.host().uses_data_port(reads))
            throw std::invalid_argument("GPU transfer pool requires this session's attached read port");
        if (!count || std::filesystem::exists(path))
            throw std::invalid_argument("positive transfer budget and fresh GPU audit path required");
        slots.resize(count);
        check(cudaGetDevice(&device));
        audit.open(path);
        audit << "wall_ns\tmodel_tick\tmodel_target_tick\tevent\tssd_session\tpool\tslot\tgeneration"
                 "\tparent\tbytes\ttransfer_stream\tclient_stream\tdma_ms\n";
        if (!audit) throw std::runtime_error("opening GPU transfer audit");
        try {
            check(cudaStreamCreateWithFlags(&transfer, cudaStreamNonBlocking));
            for (auto& s : slots) {
                check(cudaMallocHost(reinterpret_cast<void**>(&s.host), dlu_bytes));
                check(cudaMalloc(reinterpret_cast<void**>(&s.device), dlu_bytes));
                check(cudaEventCreateWithFlags(&s.produced, cudaEventDisableTiming));
                check(cudaEventCreate(&s.begin));
                check(cudaEventCreate(&s.ready));
                check(cudaEventCreateWithFlags(&s.used, cudaEventDisableTiming));
            }
        } catch (...) { destroy(); throw; }
    }
    void destroy() noexcept {
        // A failed synchronization cannot establish that memory is reusable.
        if (transfer && cudaStreamSynchronize(transfer) != cudaSuccess) return;
        for (const auto& s : slots)
            if (s.client && s.state != State::Free && cudaStreamSynchronize(s.client) != cudaSuccess) return;
        for (auto& s : slots) {
            if (s.used) cudaEventDestroy(s.used);
            if (s.ready) cudaEventDestroy(s.ready);
            if (s.begin) cudaEventDestroy(s.begin);
            if (s.produced) cudaEventDestroy(s.produced);
            if (s.device) cudaFree(s.device);
            if (s.host) cudaFreeHost(s.host);
        }
        if (transfer) cudaStreamDestroy(transfer);
    }
    ~Impl() { destroy(); }

    SsdGpuTicket ticket(const Slot& s) const {
        return {pool, s.generation, static_cast<std::size_t>(&s - slots.data())};
    }
    Slot& lookup(SsdGpuTicket t, State expected) {
        if (t.pool != pool || t.slot >= slots.size() || t.generation != slots[t.slot].generation ||
            slots[t.slot].state != expected)
            throw std::invalid_argument("foreign, stale or out-of-order GPU transfer ticket");
        return slots[t.slot];
    }
    Slot* acquire(GlobalRequestId id) {
        for (const auto& s : slots)
            if (s.state != State::Free && s.request.id == id)
                throw std::logic_error("duplicate GPU transfer for one parent");
        for (auto& s : slots) if (s.state == State::Free) {
            s.generation = checked_add(s.generation, 1);
            s.request.id = id;
            return &s;
        }
        return nullptr;
    }
    void log(const Slot& s, const char* event, std::optional<float> dma_ms = {}) {
        const auto wall = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        audit << wall << '\t' << sim.now().value << '\t';
        if (s.target) audit << s.target->value;
        audit << '\t' << event << '\t' << reads.write_port().store_session() << '\t' << pool << '\t'
              << ticket(s).slot << '\t' << s.generation << '\t' << s.request.id.value << '\t' << s.bytes
              << '\t' << reinterpret_cast<std::uintptr_t>(transfer) << '\t'
              << reinterpret_cast<std::uintptr_t>(s.client) << '\t';
        if (dma_ms) audit << *dma_ms;
        audit << '\n';
        if (!audit) throw std::runtime_error("writing GPU transfer audit");
    }
    void copy(Slot& s, const void* from, void* to, cudaMemcpyKind kind) {
        log(s, kind == cudaMemcpyDeviceToHost ? "d2h-submit" : "h2d-submit");
        check(cudaEventRecord(s.begin, transfer));
        check(cudaMemcpyAsync(to, from, s.bytes, kind, transfer));
        check(cudaEventRecord(s.ready, transfer));
    }
    void observed(Slot& s, const char* event) {
        float ms = 0;
        check(cudaEventElapsedTime(&ms, s.begin, s.ready));
        log(s, event, ms);
        s.dma_observed = true;
    }
    void reset(Slot& s) {
        s.state = State::Free;
        s.request = {};
        s.target.reset();
        s.read_claim.reset();
        s.client = nullptr;
        s.dma_observed = false;
        s.bytes = 0;
    }
    void release(Slot& s, const char* event) {
        // Registration/consumption has already committed. Even if the audit
        // device fails, this ticket must not be usable for a second commit.
        try { log(s, event); }
        catch (...) { reset(s); throw; }
        reset(s);
    }
    void rollback_unpublished(Slot& s) noexcept {
        // No caller has received a device result. All DMA using this slot
        // belongs to transfer, including any enqueued before an event failed.
        if (cudaStreamSynchronize(transfer) == cudaSuccess) reset(s);
        else failed = true; // isolate storage whose completion is unknown
    }
    void reap(Slot& s) {
        if (!s.dma_observed) observed(s, "h2d-complete");
        log(s, "gpu-consumed");
        if (!s.read_claim || !reads.consume(*s.read_claim)) throw std::logic_error("GPU result lost its read claim");
        release(s, "reclaimed");
    }
    SimulationSession& sim;
    data::ReadLifecycle& reads;
    const std::uint64_t pool;
    std::vector<Slot> slots;
    int device = -1;
    bool failed = false;
    cudaStream_t transfer = nullptr;
    std::ofstream audit;
};

SsdGpuTransfers::SsdGpuTransfers(SimulationSession& sim, data::ReadLifecycle& reads, std::size_t count,
                                 const std::filesystem::path& audit)
    : impl_(std::make_unique<Impl>(sim, reads, count, audit)) {}
SsdGpuTransfers::~SsdGpuTransfers() {
    try { drain(); } catch (...) { /* Impl fences partial or failed operations. */ }
}

std::optional<SsdGpuTicket> SsdGpuTransfers::try_capture(GlobalRequest r, const std::uint8_t* device,
                                                      cudaStream_t producer) {
    explicit_stream(producer);
    if (!device || r.op != Op::Write || r.bytes != dlu_bytes || r.address.value % dlu_bytes || r.bytes_source.source)
        throw std::invalid_argument("one aligned GPU source page required");
    poll();
    auto& p = *impl_;
    cudaPointerAttributes attributes{};
    check(cudaPointerGetAttributes(&attributes, device));
    if (attributes.type != cudaMemoryTypeDevice || attributes.device != p.device)
        throw std::invalid_argument("GPU capture requires device memory on the transfer pool device");
    auto* s = p.acquire(r.id);
    if (!s) return {};
    if (!r.offered_at) r.offered_at = p.sim.now();
    s->request = std::move(r);
    s->state = State::Capturing;
    s->client = producer;
    s->bytes = dlu_bytes;
    try {
        p.log(*s, "capture-reserved");
        check(cudaEventRecord(s->produced, producer));
        check(cudaStreamWaitEvent(p.transfer, s->produced, 0));
        p.copy(*s, device, s->host, cudaMemcpyDeviceToHost);
        check(cudaEventSynchronize(s->ready));
        p.observed(*s, "d2h-complete");
    } catch (...) { p.rollback_unpublished(*s); throw; }
    s->state = State::Captured;
    s->client = nullptr;
    return p.ticket(*s);
}

InputAdmission SsdGpuTransfers::try_submit(SsdGpuTicket ticket) {
    auto& p = *impl_;
    auto& s = p.lookup(ticket, State::Captured);
    const auto floor = p.sim.input_floor();
    const Tick earliest{p.sim.accepts_at_floor() ? floor.value : checked_add(floor.value, 1)};
    s.request.not_before = std::max(earliest, s.request.not_before);
    auto admission = p.reads.write_port().try_submit_page(p.sim, s.request, s.host, s.bytes);
    if (admission.disposition != InputDisposition::Backpressured) {
        p.release(s, admission.disposition == InputDisposition::Registered ? "write-registered" : "write-rejected");
    }
    return admission;
}
void SsdGpuTransfers::discard_capture(SsdGpuTicket ticket) {
    auto& p = *impl_;
    auto& s = p.lookup(ticket, State::Captured);
    p.release(s, "capture-discarded");
}

SsdGpuUpload SsdGpuTransfers::try_upload(GlobalRequestId id, cudaStream_t consumer) {
    explicit_stream(consumer);
    poll();
    auto& p = *impl_;
    auto state = p.reads.status(id);
    if (state != ReadTicketState::Ready) return {state, {}, SsdGpuDelivery::ReadUnavailable};
    if (!p.reads.peek(id)) return {state, {}, SsdGpuDelivery::ResultAlreadyTaken};
    auto* s = p.acquire(id);
    if (!s) return {state, {}, SsdGpuDelivery::SlotBusy};
    auto claim = p.reads.try_claim(id);
    if (!claim) return {state, {}, SsdGpuDelivery::ResultAlreadyTaken};
    auto* result = p.reads.peek(*claim);
    if (!result->model_tick || result->bytes.empty() || result->bytes.size() > dlu_bytes)
        throw std::invalid_argument("GPU boundary result requires a ready range of at most one page");
    s->read_claim = std::move(claim);
    s->state = State::Uploading;
    s->client = consumer;
    s->bytes = result->bytes.size();
    s->target = result->model_tick;
    try {
        p.log(*s, "result-reserved");
        std::memcpy(s->host, result->bytes.data(), s->bytes);
        p.copy(*s, s->host, s->device, cudaMemcpyHostToDevice);
        check(cudaStreamWaitEvent(consumer, s->ready, 0));
        p.log(*s, "published-with-ready-event");
        p.reads.publish(*s->read_claim);
    } catch (...) { p.rollback_unpublished(*s); throw; }
    s->state = State::InUse;
    return {state, SsdGpuResult{p.ticket(*s), s->device, s->bytes}, SsdGpuDelivery::Uploaded};
}
void SsdGpuTransfers::finish(SsdGpuTicket ticket) {
    auto& p = *impl_;
    auto& s = p.lookup(ticket, State::InUse);
    check(cudaEventRecord(s.used, s.client));
    s.state = State::Retiring;
    p.log(s, "consume-event-recorded");
}
std::size_t SsdGpuTransfers::poll() {
    if (impl_->failed) throw std::runtime_error("unconfirmed CUDA transfer, pool isolated");
    std::size_t reclaimed = 0;
    for (auto& s : impl_->slots) {
        if (s.state != State::InUse && s.state != State::Retiring) continue;
        if (!s.dma_observed) {
            const auto status = cudaEventQuery(s.ready);
            if (status == cudaErrorNotReady) continue;
            check(status);
            impl_->observed(s, "h2d-complete");
        }
        if (s.state == State::Retiring) {
            const auto status = cudaEventQuery(s.used);
            if (status == cudaErrorNotReady) continue;
            check(status);
            impl_->reap(s);
            ++reclaimed;
        }
    }
    return reclaimed;
}
void SsdGpuTransfers::drain() {
    auto& p = *impl_;
    for (auto& s : p.slots) {
        if (s.state == State::Captured) discard_capture(p.ticket(s));
        if (s.state == State::InUse) finish(p.ticket(s));
        if (s.state == State::Retiring) {
            check(cudaEventSynchronize(s.used));
            p.reap(s);
        }
        if (s.state != State::Free) throw std::runtime_error("incomplete GPU transfer after CUDA failure");
    }
}
} // namespace hbflab
