#pragma once
#include "hbf_eventlab/host/workload.hpp"
#include "hbf_eventlab/runtime/bank_cache.hpp"
#include "hbf_eventlab/runtime/write_path.hpp"

namespace hbf_eventlab {
struct ReadOperation;
// Business handoffs on the model owner thread. None of these calls may
// schedule model work or change the scheduling, received bitmap or outcome.
// The port outlives the Host and Device on which it is installed.
class IModelDataPort {
public:
    virtual ~IModelDataPort()=default;
    virtual void configure_host(const HostConfiguration&) {}
    virtual void configure_device(const Geometry&) {}
    virtual bool admission_stopped() const { return false; }
    // Reserve the entire normalized input before model registration. Rejection
    // has no side effects. Success may bind provisioned slices to the fragments.
    virtual InputDisposition reserve_batch(std::vector<PreparedGlobal>&)=0;
    virtual void accepted(const HostCommand&,const std::vector<CommandFragment>&,
                          const std::vector<FragmentBinding>&,Generation,Tick)=0;
    virtual void program_issued(const ProgramOperation&,std::uint64_t erase_epoch,Tick)=0;
    virtual void program_finished(const ProgramOperation&,ProgramOutcome,Tick)=0;
    virtual void erased(PhysicalBlockKey,std::uint64_t new_epoch,Tick)=0;
    virtual void retired(const DluCompletion&,Tick)=0;
    // Pending identifies a 64-byte slot. Cache hits carry the byte offset of
    // the pin. Each issued sense carries its erase epoch and written status.
    virtual void pending_read(const FragmentBinding&,CommandId,DluKey,Generation,std::uint32_t,Tick) {}
    virtual void cache_read(const FragmentBinding&,CommandId,CacheFill,std::uint32_t,Tick) {}
    virtual void sense_read(const FragmentBinding&,const ReadOperation&,CacheFill,std::uint64_t,bool,Tick) {}
    virtual void cache_retired(CacheFill) noexcept {}
    virtual void read_egress(const FragmentBinding&,CommandId,ReadStatus,Tick) {}
    virtual void read_delivered(const FragmentBinding&,CommandId,ReadStatus,Tick) {}
    virtual void read_fragment_finished(const FragmentBinding&,bool,const std::string&,Tick) {}
    virtual void global_finished(const WorkResult&,Tick)=0;
    virtual void after_batch(Tick)=0;
};
}
