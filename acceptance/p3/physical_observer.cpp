// Compile the sealed G0 measurement code into this fixture. Its Trace records
// both the public statistics stream and when the model fixes identities.
#define main frozen_g0_observer_entry
#include "../p0/fixtures/observer.cpp"
#undef main
#include "hbf_eventlab/data/write_lifecycle.hpp"
#ifdef HBF_ACCEPT_READ_PATH
#include "hbf_eventlab/data/read_lifecycle.hpp"
#endif
#include "ssd_test_support.hpp"

int main(int argc, char** argv) {
    try {
        if (argc < 5) throw std::invalid_argument("expected config, workload, trace and effective paths");
        std::ifstream config(argv[1]), input(argv[2]);
        auto raw = read_configuration(config, argv[1]);
        for (int i = 5; i < argc; ++i) {
            const std::string option(argv[i]);
            const auto pos = option.find('=');
            if (pos == std::string::npos) throw std::invalid_argument("expected key=value");
            apply_configuration_override(raw, option.substr(0,pos), option.substr(pos+1));
        }
        const auto resolved = resolve_configuration(raw);
        const auto& cfg = resolved.values();
        const std::filesystem::path file = std::filesystem::path(argv[3]).parent_path() / "backing.bin";
        data::SsdConfig storage;
        storage.region_pages = {16,16,16,16,16};
        storage.jobs = storage.buffers = 48;
        data::SsdStore store(file, storage);
        ssd_test::record(store.info(), file);
        data::WriteLifecycle bytes(store, data::WriteLimits{32768,256,3});
#ifdef HBF_ACCEPT_READ_PATH
        data::ReadLifecycle reads(store,bytes);
#endif
        std::ofstream output(argv[3], std::ios::binary), effective(argv[4], std::ios::binary);
        output.exceptions(std::ios::badbit | std::ios::failbit);
        effective.exceptions(std::ios::badbit | std::ios::failbit);
        write_effective_configuration(effective, resolved);
        EventQueue queue;
        std::optional<Trace> trace;
        DeviceDriver device(resolved.description(), cfg.execution, queue);
        trace.emplace(output, device);
        RoundRobinInterleaver inter(cfg.address.global_base, cfg.device.geometry.host_channels,
            cfg.device.geometry.channel_bytes(), cfg.address.interleave_bytes);
        HostDriver host(device,queue,inter,cfg.host);
#ifdef HBF_ACCEPT_READ_PATH
        host.set_data_port(reads);
#else
        host.set_data_port(bytes);
#endif
        device.set_statistics_sink(*trace);
        host.set_statistics_sink(*trace);
        device.set_trace([&](const auto& e){ trace->on_device(e); });
        auto fault = make_program_outcome(cfg.faults);
        device.set_program_outcome([&](const auto& op){
            const auto outcome = fault(op);
            trace->on_program(op, outcome, queue.now());
            return outcome;
        });

        const auto oracle_dir = std::filesystem::path(argv[2]).parent_path() / "oracle";
        const auto a = ssd_test::oracle(oracle_dir,"page-0-v17.bin");
        const auto b = ssd_test::oracle(oracle_dir,"page-1-v17.bin");
        std::vector<std::uint8_t> input_bytes(a.begin(),a.end());
        input_bytes.insert(input_bytes.end(), b.begin(), b.end());
        auto workload = read_workload(input);
#ifdef HBF_ACCEPT_READ_PATH
        std::vector<GlobalRequest> requests;
        for (const auto& request:workload)
            if (request.op==Op::Read) requests.push_back(request);
#endif
        for (auto& r : workload) {
            if (r.op != Op::Write) continue;
            ssd_test::require(r.content == 17 && r.address.value <= input_bytes.size() &&
                r.bytes <= input_bytes.size() - r.address.value, "write outside frozen application input");
            r.bytes_source = bytes.try_capture(input_bytes.data() + r.address.value, r.bytes).value();
        }
        host.load(workload);
        workload.clear();
        std::fill(input_bytes.begin(),input_bytes.end(),0xdd);
        host.start();
        const auto report = SimulationRunner(queue,host,device).run(cfg.run);
        trace->finish(report,host.statistics());
#ifdef HBF_ACCEPT_READ_PATH
        reads.drain_io();
        for (const auto& request:requests) {
            const auto* result=reads.peek(request.id);
            ssd_test::require(result!=nullptr,"physical fixture lacked a terminal read");
            // The frozen missing scenario reads slot 1 before it has arrived.
            const bool missing=std::filesystem::path(argv[2]).stem()=="missing" && request.id.value==3;
            if (missing) {
                ssd_test::require(result->state==data::ReadTicketState::ModelError && result->bytes.empty() &&
                    result->fragments.at(0).status==ReadStatus::PendingWriteMissing,"frozen missing read status");
            } else {
                const auto& page=request.address.value/dlu_bytes==0?a:b;
                const auto offset=request.address.value%dlu_bytes;
                ssd_test::require(result->state==data::ReadTicketState::Ready &&
                    result->bytes.size()==request.bytes && offset+request.bytes<=page.size() &&
                    std::equal(result->bytes.begin(),result->bytes.end(),page.begin()+offset),
                    "frozen model read did not deliver the independently specified physical bytes");
            }
            ssd_test::require(reads.consume(request.id),"physical read could not be consumed");
        }
#else
        bytes.drain_io();
#endif
        ssd_test::require(!store.failed(), "physical data error during trace comparison");
        std::cout << to_string(report.status) << " tick=" << report.at.value
                  << " workload_success=" << report.workload_success << '\n';
        if (report.status != RunStatus::Completed) return 4;
        return report.workload_success ? 0 : 2;
    } catch(const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 5;
    }
}
