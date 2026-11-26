#pragma once
#include <functional>

#include "hbf_eventlab/data/write_lifecycle.hpp"
#include "hbf_eventlab/runtime/bank_cache.hpp"
#include "hbf_eventlab/runtime/read_path.hpp"

namespace hbf_eventlab::data {

enum class ReadTicketState { InFlight, AwaitPayload, Ready, ModelError, BackendError, Cancelled };
enum class ReadSource { None, Pending, Cache, Nand, ErasedNand };
struct ReadLimits { std::size_t max_parents = 256, max_fragments = 4096; };
struct ReadFragmentResult {
    std::uint64_t request_offset = 0;
    CommandId command{};
    ReadSource source = ReadSource::None;
    std::optional<ReadStatus> status;
    std::optional<ExtentId> extent;
    Generation generation{};
    std::uint64_t epoch = 0;
    std::optional<ReadOperationId> operation;
    std::optional<CacheFill> cache;
    std::optional<PhysicalNandAddress> physical;
    std::optional<OperationId> nand_program;
};
struct ReadResult {
    ReadTicketState state = ReadTicketState::InFlight;
    std::optional<Tick> model_tick;
    std::optional<std::uint64_t> error_offset;
    std::string reason;
    std::vector<std::uint8_t> bytes;
    std::vector<ReadFragmentResult> fragments;
};
struct ReadStats {
    std::size_t pending_bound = 0, cache_bound = 0, senses = 0;
    std::size_t pending_reads = 0, nand_reads = 0, cache_reads = 0, cache_writes = 0;
    std::size_t external_ready = 0, consumed = 0;
};

// An exclusive delivery right. Dropping an unpublished claim returns the
// result to its port. A published claim requires explicit consumption.
class ReadResultClaim {
public:
    ReadResultClaim(ReadResultClaim&&) noexcept = default;
    ReadResultClaim& operator=(ReadResultClaim&&) noexcept = default;
    ReadResultClaim(const ReadResultClaim&) = delete;
    ReadResultClaim& operator=(const ReadResultClaim&) = delete;
private:
    friend class ReadLifecycle;
    explicit ReadResultClaim(GlobalRequestId id) : key_(std::make_shared<const GlobalRequestId>(id)) {}
    std::shared_ptr<const GlobalRequestId> key_;
};

// One session-owner thread. The model keeps its existing credits and clock.
// The store and writes must outlive this port, and the model is destroyed first.
class ReadLifecycle final : public IModelDataPort {
public:
    ReadLifecycle(ByteStore&, WriteLifecycle&, ReadLimits = {});
    ~ReadLifecycle();
    ReadLifecycle(const ReadLifecycle&) = delete;
    ReadLifecycle& operator=(const ReadLifecycle&) = delete;
    ReadTicketState status(GlobalRequestId) const;
    // CPU delivery becomes irrevocable when Ready first becomes visible to peek.
    // On Accepted, status changes immediately and the cancelled result becomes
    // consumable after model and source work settle.
    RequestCancel cancel(GlobalRequestId);
    const ReadResult* peek(GlobalRequestId) const; // unclaimed terminal result, stable until consumed
    bool consume(GlobalRequestId);
    std::optional<ReadResultClaim> try_claim(GlobalRequestId);
    const ReadResult* peek(const ReadResultClaim&) const;
    void publish(const ReadResultClaim&);
    bool consume(ReadResultClaim&);
    ReadStats stats() const;
    std::size_t outstanding_results() const;
    std::size_t result_bytes() const; // allocated capacity held by parent result vectors
    // Submit a physical read of a complete, ready and still visible Cache generation.
    // The returned job owns the exact extent until the caller takes its completion.
    std::optional<StoreJob> try_read_cache_page(CacheFill) const;
    ReadLimits limits() const noexcept;
    using ProfileObserver = std::function<void(const char*,GlobalRequestId,std::size_t,std::size_t)>;
    void set_profile_observer(ProfileObserver);
    WriteLifecycle& write_port() const;
    const std::filesystem::path& trace_path() const;
    void hold_reads(bool);
    // Pause one parent's next physical source action before it takes the lane.
    // The model and other bound parents can still progress. nullopt releases it.
    void hold_read(std::optional<GlobalRequestId>);
    void hold_publication(std::optional<GlobalRequestId>);
    bool delivery_ready(GlobalRequestId) const;
    std::optional<StoreJob> read_io(GlobalRequestId, std::uint64_t request_offset = 0) const;
    void inject_next_read(StoreFault);
    void poll();
    void drain_io();
    void abort();

    void configure_host(const HostConfiguration&) override;
    void configure_device(const Geometry&) override;
    bool admission_stopped() const override;
    InputDisposition reserve_batch(std::vector<PreparedGlobal>&) override;
    void accepted(const HostCommand&,const std::vector<CommandFragment>&,
                  const std::vector<FragmentBinding>&,Generation,Tick) override;
    void program_issued(const ProgramOperation&,std::uint64_t,Tick) override;
    void program_finished(const ProgramOperation&,ProgramOutcome,Tick) override;
    void erased(PhysicalBlockKey,std::uint64_t,Tick) override;
    void retired(const DluCompletion&,Tick) override;
    void global_finished(const WorkResult&,Tick) override;
    void after_batch(Tick) override;
    void pending_read(const FragmentBinding&,CommandId,DluKey,Generation,std::uint32_t,Tick) override;
    void cache_read(const FragmentBinding&,CommandId,CacheFill,std::uint32_t,Tick) override;
    void sense_read(const FragmentBinding&,const ReadOperation&,CacheFill,std::uint64_t,bool,Tick) override;
    void cache_retired(CacheFill) noexcept override;
    void read_egress(const FragmentBinding&,CommandId,ReadStatus,Tick) override;
    void read_delivered(const FragmentBinding&,CommandId,ReadStatus,Tick) override;
    void read_fragment_finished(const FragmentBinding&,bool,const std::string&,Tick) override;
private:
    const ReadResult* find_result(GlobalRequestId, const std::shared_ptr<const GlobalRequestId>& claimant) const;
    void consume_result(GlobalRequestId);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace hbf_eventlab::data
