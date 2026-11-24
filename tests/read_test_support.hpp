#pragma once
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include "ssd_test_support.hpp"

#include <algorithm>
#include <map>

namespace ssd_read_test {
using namespace hbf_eventlab;
using namespace hbf_eventlab::data;
using ssd_test::require;
using ssd_test::Page;
namespace fs = std::filesystem;

inline SsdConfig storage() {
    SsdConfig config;
    config.region_pages.fill(20);
    config.jobs = config.buffers = 32;
    return config;
}

inline ResolvedSimulationConfiguration config(ChannelId channels = 1, unsigned timeout_retries = 0) {
    SimulationConfiguration model;
    model.device.geometry.host_channels = channels;
    model.host.max_timeout_retries = timeout_retries;
    model.host.hints = ReadHintMode::AllRegular;
    return resolve_configuration(model);
}

struct Session {
    SsdStore store;
    WriteLifecycle writes;
    ReadLifecycle reads;
    SimulationSession sim;
    std::map<GlobalRequestId, unsigned> callbacks;

    explicit Session(const fs::path& file, ChannelId channels = 1, ReadLimits limits = {},
                     SsdConfig ssd = storage(), unsigned timeout_retries = 0, bool attach = true)
        : store(file,ssd), writes(store,WriteLimits{1024*1024,256,3}), reads(store,writes,limits),
          sim(config(channels,timeout_retries)) {
        ssd_test::record(store.info(),file);
        if (attach) sim.set_data_port(reads);
        sim.set_completion_handler([this](const GlobalCompletion& done){ ++callbacks[done.result.id]; });
    }

    Tick next_input() const {
        return Tick{checked_add(sim.now().value,1)};
    }
    GlobalRequest read(std::uint64_t id, std::uint64_t at, std::size_t bytes = 64) const {
        GlobalRequest r{GlobalRequestId{id},Op::Read,GlobalByteAddress{at},bytes};
        r.not_before=next_input();
        return r;
    }
    void submit(const GlobalRequest& r) {
        require(sim.try_submit(r).disposition==InputDisposition::Registered,"expected registered request");
    }
    void write(std::uint64_t id, std::uint64_t at, const std::uint8_t* input,
               std::size_t size, std::uint64_t content=17) {
        GlobalRequest r{GlobalRequestId{id},Op::Write,GlobalByteAddress{at},size,content};
        r.bytes_source=writes.try_capture(input,size).value();
        r.not_before=next_input();
        submit(r);
    }
    template<class Predicate> void until(Predicate done) {
        for (unsigned i=0; !done(); ++i) {
            const auto next=sim.next_event_time();
            require(next.has_value() && i<100000,"model did not reach the requested event");
            sim.advance_before(Tick{checked_add(next->value,1)});
        }
    }
    void model_done(std::uint64_t id) {
        until([&]{return callbacks.find(GlobalRequestId{id})!=callbacks.end();});
    }
    void committed(std::uint64_t id) {
        model_done(id);
        reads.drain_io();
        auto result=writes.take(GlobalRequestId{id});
        require(result && result->state==WriteTicketState::Committed,"write did not physically commit");
    }
    const ReadResult& result(std::uint64_t id) {
        model_done(id);
        reads.drain_io();
        auto result=reads.peek(GlobalRequestId{id});
        require(result!=nullptr,"read result missing after drain");
        return *result;
    }
    void consume(std::uint64_t id) {
        require(callbacks[GlobalRequestId{id}]==1 && reads.consume(GlobalRequestId{id}) &&
                !reads.consume(GlobalRequestId{id}),"external delivery or consume was not once-only");
    }
};

inline void check_bytes(const ReadResult& result, const std::uint8_t* expected, std::size_t size) {
    require(result.state==ReadTicketState::Ready && result.bytes.size()==size &&
            std::equal(result.bytes.begin(),result.bytes.end(),expected),
            "returned bytes differed from the independent range");
}

void after_timeout(const fs::path&,const fs::path&);
void after_invalidation(const fs::path&,const fs::path&);
void egress_handoff(const fs::path&,const fs::path&);
} // namespace ssd_read_test
