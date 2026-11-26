#pragma once

#include "hbf_eventlab/data/pending_store.hpp"
#include "hbf_eventlab/interfaces/model_data.hpp"
#include "hbf_eventlab/runtime/simulation_session.hpp"
#include <functional>

namespace hbf_eventlab::data {

struct WriteLimits {
    std::size_t capture_bytes = 1024 * 1024;
    std::size_t max_tickets = 256;
    // Independently writable physical buffers per logical page. Later model
    // generations may wait for an old slot to become exclusively reusable.
    std::size_t generations_per_page = 1;
    // Upper bound for queued model generations waiting on physical slots.
    std::size_t max_attempt_descriptors = 16384;
};

enum class WriteTicketState { InFlight, AwaitPayload, Committed, ModelError, BackendError, Cancelled };
enum class RequestCancel { Accepted, AlreadyCancelled, TooLate, Unknown };

struct WriteCompletion {
    WriteTicketState state;
    std::optional<Tick> model_tick;
};

struct PendingState {
    Generation generation;
    std::uint64_t received_mask, ready_mask;
    StoreExtent extent;
};

struct NandPage {
    std::uint64_t epoch;
    OperationId operation;
    StoreExtent extent;
    bool ready;
};

// A read may bind a model version before its physical slot becomes available.
// Only the owner thread updates this state. A retained reference pins its
// exact extent once materialized, even after model retirement or erase.
struct PhysicalReadVersion {
    StoreExtent extent;
    std::uint64_t ready_mask = 0;
};

struct WriteStats {
    std::size_t accepted_commands = 0, accepted_fragments = 0;
    std::size_t program_issued = 0, program_data_ready = 0, program_finished = 0;
    std::size_t erases = 0, external_commits = 0;
};

class BlockReservation {
public:
    BlockReservation() = default;
    BlockReservation(BlockReservation&&) noexcept = default;
    BlockReservation& operator=(BlockReservation&&) noexcept = default;
    BlockReservation(const BlockReservation&) = delete;
    BlockReservation& operator=(const BlockReservation&) = delete;
private:
    friend class WriteLifecycle;
    std::vector<std::shared_ptr<ByteSource>> pages_;
};

// The session thread is the only caller. The physical store outlives this
// object and the bound Session is destroyed first. Poll never drives the model.
class WriteLifecycle final : public IModelDataPort {
public:
    explicit WriteLifecycle(ByteStore&, WriteLimits = {});
    ~WriteLifecycle();
    WriteLifecycle(const WriteLifecycle&) = delete;
    WriteLifecycle& operator=(const WriteLifecycle&) = delete;
    std::optional<ByteSlice> try_capture(const std::uint8_t*, std::size_t);
    // Reserve credit for every page before asking the producer to materialize any bytes.
    using PageReader = std::function<void(std::size_t offset, std::uint8_t* page)>;
    std::optional<std::vector<ByteSlice>> capture_pages(std::size_t bytes, const PageReader&);
    InputAdmission try_submit_page(SimulationSession&, GlobalRequest, const std::uint8_t*, std::size_t);
    InputDisposition reserve_block(const std::vector<DluKey>&, std::uint64_t content, BlockReservation&);
    void poll();
    void drain_io();
    void abort();
    WriteTicketState status(GlobalRequestId) const;
    // Owner-serialized delivery cancellation. Accepted programs still finish.
    RequestCancel cancel(GlobalRequestId);
    std::optional<WriteCompletion> take(GlobalRequestId);
    std::optional<PendingState> pending(DluKey) const;
    std::optional<StoreJob> pending_io(DluKey) const;
    std::optional<StoreJob> program_io(DluKey) const;
    std::optional<NandPage> nand(PhysicalNandAddress) const;
    std::shared_ptr<const PhysicalReadVersion> pin_pending(DluKey, Generation, std::uint32_t slot) const;
    std::shared_ptr<const PhysicalReadVersion> pin_nand(PhysicalNandAddress, std::uint64_t epoch) const;
    WriteStats stats() const;
    WriteLimits limits() const noexcept;
    std::uint64_t store_session() const noexcept;
    std::size_t tickets() const;
    std::size_t captured_bytes() const;
    std::optional<WriteTicketState> stop_reason() const;
    bool admission_stopped() const override { return stop_reason().has_value(); }
    void inject_next_program(StoreFault);
    const std::filesystem::path& trace_path() const;

    void configure_host(const HostConfiguration&) override;
    InputDisposition reserve_batch(std::vector<PreparedGlobal>&) override;
    void accepted(const HostCommand&, const std::vector<CommandFragment>&,
                  const std::vector<FragmentBinding>&, Generation, Tick) override;
    void program_issued(const ProgramOperation&, std::uint64_t, Tick) override;
    void program_finished(const ProgramOperation&, ProgramOutcome, Tick) override;
    void erased(PhysicalBlockKey, std::uint64_t, Tick) override;
    void retired(const DluCompletion&, Tick) override;
    void global_finished(const WorkResult&, Tick) override;
    void after_batch(Tick) override;

private:
    friend class ReadLifecycle;
    void register_erased_template(const std::shared_ptr<const PhysicalReadVersion>&);
    InputDisposition reserve_with_reads(std::vector<PreparedGlobal>&);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace hbf_eventlab::data
