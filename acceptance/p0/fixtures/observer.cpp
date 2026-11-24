#include "hbf_eventlab/adapters/workload_reader.hpp"
#include "hbf_eventlab/configuration/simulation_configuration.hpp"
#include "hbf_eventlab/policies/round_robin_interleaver.hpp"
#include "hbf_eventlab/statistics/event_stream.hpp"
#include <fstream>
#include <iostream>
#include <map>
#include <string>

using namespace hbf_eventlab;
namespace {
// Preserve the actual callback order. The built-in stream numbers its own records;
// the enclosing JSONL file orders those records together with the extra probes.
class Trace : public IStatisticsSink {
public:
    Trace(std::ostream& output, const DeviceDriver& device)
        : out(output), events(output), device(device) {}

    void observe(const StatisticsEvent& e) override {
        events.observe(e);
        if (const auto* start = std::get_if<StatAttemptStarted>(&e))
            commands.emplace(start->id.value, start->command);
    }

    void on_device(const DeviceTrace& e) {
        events.flush();
        out << "{\"type\":\"DeviceTrace\",\"action\":\"" << e.action
            << "\",\"at\":" << e.at.value << ",\"channel\":" << e.channel
            << ",\"identity\":" << e.identity;
        if (e.target) {
            const auto& a = *e.target;
            out << ",\"physical\":[" << a.channel << ',' << a.die << ',' << a.bank
                << ',' << a.block << ',' << a.page << ',' << a.byte_offset
                << "],\"erase_epoch\":" << device.media().erase_count(block_of(a));
        }
        const std::string action(e.action);
        if (action == "accepted" || action == "egress-ready") {
            const auto& cmd = commands.at(e.identity);
            const auto logical = device.layout().logical_view(cmd.address);
            out << ",\"command\":" << cmd.id.value << ",\"logical\":[" << logical.block.channel
                << ',' << logical.block.die << ',' << logical.block.bank << ',' << logical.block.block
                << ',' << logical.page << ',' << logical.byte_offset << ']';
            if (action == "accepted") {
                const DluKey dlu{cmd.address.channel, LocalDlu{cmd.address.local.value / dlu_bytes}};
                const auto* page = device.writes().find(dlu);
                if (page) {
                    out << ",\"pending_generation\":" << page->generation.value
                        << ",\"received_mask\":\"" << page->received.to_string() << '"';
                    if (cmd.op == Op::Read) {
                        const auto r = device.reads().response(e.channel, cmd.id);
                        if (r && (r->status == ReadStatus::Success || r->status == ReadStatus::PendingWriteMissing))
                            out << ",\"immediate_source\":\"pending\"";
                    }
                }
            } else if (cmd.op == Op::Read) {
                const auto response = device.reads().response(e.channel,cmd.id).value();
                out << ",\"read_status\":" << unsigned(response.status)
                    << ",\"restriction\":" << unsigned(response.restriction) << ",\"token\":";
                if (response.data) out << response.data->value; else out << "null";
            } else {
                const auto response = device.writes().response(e.channel,cmd.id).value();
                out << ",\"write_status\":" << unsigned(response.status)
                    << ",\"additional_info\":" << unsigned(response.additional_info);
            }
        }
        out << "}\n";
    }

    void on_program(const ProgramOperation& op, ProgramOutcome outcome, Tick at) {
        events.flush();
        const auto& a = op.physical;
        out << "{\"type\":\"ProgramOutcome\",\"at\":" << at.value
            << ",\"operation\":" << op.id.value << ",\"outcome\":" << unsigned(outcome)
            << ",\"channel\":" << op.dlu.channel << ",\"dlu\":" << op.dlu.dlu.value
            << ",\"generation\":" << op.context.value << ",\"physical\":[" << a.channel
            << ',' << a.die << ',' << a.bank << ',' << a.block << ',' << a.page << ',' << a.byte_offset
            << "],\"erase_epoch\":" << device.media().erase_count(block_of(a)) << "}\n";
    }

    void finish(const RunReport& report, const HostStatistics& s) {
        events.flush();
        out << "{\"type\":\"Result\",\"at\":" << report.at.value
            << ",\"events\":" << report.events << ",\"success\":" << (report.workload_success ? "true" : "false")
            << ",\"host_drained\":" << (report.host.drained() ? "true" : "false")
            << ",\"device_drained\":" << (report.device.drained() ? "true" : "false")
            << ",\"recovery_tasks\":" << s.recovery_tasks << ",\"replay_passes\":" << s.replay_passes
            << ",\"replay_commands\":" << s.replay_commands << "}\n";
        events.finish(report.at, to_string(report.status));
    }
private:
    std::ostream& out;
    StatisticsEventStream events;
    const DeviceDriver& device;
    std::map<std::uint64_t,HostCommand> commands;
};
}

int main(int argc, char** argv) {
    try {
        if (argc < 5) throw std::invalid_argument("usage: observer config workload trace effective-config [key=value ...]");
        std::ifstream config(argv[1]), input(argv[2]);
        if (!config || !input) throw std::runtime_error("cannot open fixture inputs");
        auto raw = read_configuration(config, argv[1]);
        for (int i = 5; i < argc; ++i) {
            const std::string option(argv[i]);
            const auto separator = option.find('=');
            if (separator == std::string::npos) throw std::invalid_argument("expected key=value");
            apply_configuration_override(raw, option.substr(0,separator), option.substr(separator+1));
        }
        const auto resolved = resolve_configuration(raw);
        const auto& cfg = resolved.values();
        std::ofstream output(argv[3], std::ios::binary), effective(argv[4], std::ios::binary);
        output.exceptions(std::ios::badbit | std::ios::failbit);
        effective.exceptions(std::ios::badbit | std::ios::failbit);
        write_effective_configuration(effective, resolved);
        effective.close();
        EventQueue queue;
        // Observers are detached by Device destruction; their referents outlive the run.
        std::optional<Trace> trace;
        DeviceDriver device(resolved.description(), cfg.execution, queue);
        trace.emplace(output,device);
        RoundRobinInterleaver inter(cfg.address.global_base, cfg.device.geometry.host_channels,
            cfg.device.geometry.channel_bytes(), cfg.address.interleave_bytes);
        HostDriver host(device,queue,inter,cfg.host);
        device.set_statistics_sink(*trace);
        host.set_statistics_sink(*trace);
        device.set_trace([&](const auto& e){ trace->on_device(e); });
        auto fault = make_program_outcome(cfg.faults);
        device.set_program_outcome([&](const auto& op){
            const auto outcome = fault(op);
            trace->on_program(op, outcome, queue.now());
            return outcome;
        });
        host.load(read_workload(input));
        host.start();
        const auto report = SimulationRunner(queue,host,device).run(cfg.run);
        trace->finish(report,host.statistics());
        std::cout << to_string(report.status) << " tick=" << report.at.value
                  << " workload_success=" << report.workload_success << '\n';
        if (report.status != RunStatus::Completed) return 4;
        return report.workload_success ? 0 : 2;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 5;
    }
}
