// Model projection uses exactly the observer compiled by the model-only target.
#define main archived_model_observer_main
#include "acceptance/p0/fixtures/observer.cpp"
#undef main
#include "hbf_eventlab/data/ram_store.hpp"
#include "hbf_eventlab/data/ssd_store.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include "ssd_test_support.hpp"
#include <chrono>

namespace fs = std::filesystem;
namespace d = hbf_eventlab::data;
namespace {

auto wall_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

void output_bytes(const fs::path& path, const std::vector<std::uint8_t>& bytes) {
    std::ofstream out(path,std::ios::binary);
    out.write(reinterpret_cast<const char*>(bytes.data()),bytes.size());
    out.close();
    if (!out) throw std::runtime_error("writing observed bytes");
}

int observe(int argc, char** argv) {
    if (argc < 6) throw std::invalid_argument("expected backend, fixture root, scenario, new output, and config");
    const std::string backend=argv[1], scenario=argv[3];
    const fs::path fixture=argv[2], dir=argv[4];
    if (!fs::is_directory(dir) || fs::exists(dir/"model.jsonl")) throw std::invalid_argument("new run directory required");
    std::ifstream config(argv[5]), workload(fixture/"F-MODEL"/(scenario+".txt"));
    if (!config || !workload) throw std::runtime_error("missing frozen input");
    auto settings=read_configuration(config);
    for (int i=6;i<argc;++i) {
        const std::string item=argv[i]; const auto sep=item.find('=');
        if (sep==std::string::npos) throw std::invalid_argument("invalid model override");
        apply_configuration_override(settings,item.substr(0,sep),item.substr(sep+1));
    }
    auto resolved=resolve_configuration(settings);
    const auto& cfg=resolved.values();
    std::ofstream projection(dir/"model.jsonl",std::ios::binary), effective(dir/"effective.ini",std::ios::binary);
    std::ofstream lifecycle(dir/"observer.tsv",std::ios::binary);
    projection.exceptions(std::ios::badbit|std::ios::failbit);
    lifecycle.exceptions(std::ios::badbit|std::ios::failbit);
    lifecycle<<"host_ns\tevent\tparent\tbytes\tstate\tmodel_tick\n";
    write_effective_configuration(effective,resolved);
    effective.close();
    d::StoreConfig limits;
    limits.region_pages={8,8,16,2,2}; limits.jobs=limits.buffers=limits.working_pages=8;
    const auto prefix=dir/"backing.bin";
    auto store=d::open_byte_store(backend,"Host",prefix,limits,147456);
    if (backend=="physical-ssd") ssd_test::record(static_cast<const d::SsdStore&>(*store).info(),prefix);
    bool success=false;
    std::ofstream resources(dir/"resources.tsv");
    resources<<"event\tparent\textents\tjobs\tbuffers\tworking\toutstanding\tparents\tresult_bytes\ttickets\tcaptured_bytes\n";
    std::ofstream caches(dir/"cache-pages.tsv");
    caches<<"parent\tslot\tgeneration\tprogram\tjob\tfile\n";
    {
        d::WriteLifecycle bytes(*store,d::WriteLimits{32768,16,2,256});
        d::ReadLifecycle reads(*store,bytes,d::ReadLimits{16,128});
        auto snapshot=[&](const char* event,std::uint64_t parent) {
            const auto u=store->usage();
            resources<<event<<'\t'<<parent<<'\t'<<u.extents<<'\t'<<u.jobs<<'\t'<<u.buffers<<'\t'
                     <<u.working_pages<<'\t'<<u.outstanding_jobs<<'\t'<<reads.outstanding_results()<<'\t'
                     <<reads.result_bytes()<<'\t'<<bytes.tickets()<<'\t'<<bytes.captured_bytes()<<'\n';
        };
        EventQueue queue;
        std::optional<Trace> trace;
        DeviceDriver device(resolved.description(),cfg.execution,queue);
        trace.emplace(projection,device);
        RoundRobinInterleaver inter(cfg.address.global_base,cfg.device.geometry.host_channels,
            cfg.device.geometry.channel_bytes(),cfg.address.interleave_bytes);
        HostDriver host(device,queue,inter,cfg.host);
        host.set_data_port(reads);
        device.set_statistics_sink(*trace);
        host.set_statistics_sink(*trace);
        device.set_trace([&](const auto& e){trace->on_device(e);});
        auto fault=make_program_outcome(cfg.faults);
        device.set_program_outcome([&](const auto& op){
            const auto result=fault(op); trace->on_program(op,result,queue.now()); return result;
        });
        auto requests=read_workload(workload);
        struct Request { GlobalRequestId id; Op op; };
        std::vector<Request> registered;
        for (auto& req:requests) {
            registered.push_back({req.id,req.op});
            if (req.op!=Op::Write) continue;
            std::ifstream input(fixture/"F-BYTES"/("object-1-v"+std::to_string(req.content)+".bin"),std::ios::binary);
            std::vector<std::uint8_t> src(req.bytes);
            input.seekg(req.address.value);
            if (!input.read(reinterpret_cast<char*>(src.data()),src.size())) throw std::runtime_error("short independent input");
            req.bytes_source=bytes.try_capture(src.data(),src.size()).value();
            std::fill(src.begin(),src.end(),0xdd);
            lifecycle<<wall_ns()<<"\tcaptured-and-overwritten\t"<<req.id.value<<'\t'<<req.bytes<<"\t-\t-\n";
        }
        if (scenario=="late-retire") reads.hold_read(GlobalRequestId{2});
        host.load(requests);
        requests.clear();
        host.start();
        const auto report=SimulationRunner(queue,host,device).run(cfg.run);
        trace->finish(report,host.statistics());
        if (report.status!=RunStatus::Completed) throw std::runtime_error("model did not reach terminal");
        success=report.workload_success;
        if (scenario=="late-retire") {
            lifecycle<<wall_ns()<<"\trelease-old-source\t2\t0\t-\t"<<queue.now().value<<'\n';
            reads.hold_read(std::nullopt);
        }
        reads.drain_io();
        for (auto req:registered) {
            if (req.op==Op::Read) {
                auto* result=reads.peek(req.id);
                if (!result || !result->model_tick) throw std::runtime_error("logical result missing");
                snapshot("before-consume",req.id.value);
                // The finite model run is already closed. This readback adds a
                // physical observation without inserting another logical request.
                for (const auto& f:result->fragments) if (f.cache) {
                    auto job=reads.try_read_cache_page(*f.cache);
                    caches<<req.id.value<<'\t'<<f.cache->slot<<'\t'<<f.cache->generation.value<<'\t'
                          <<f.nand_program.value().value<<'\t';
                    if (!job) {
                        caches<<"-\t-\n";
                        continue;
                    }
                    std::vector<std::uint8_t> page(dlu_bytes);
                    const auto done=store->wait(*job,page.data(),page.size());
                    if (done.status!=d::StoreStatus::Ok || done.actual_bytes!=dlu_bytes)
                        throw std::runtime_error("Cache inspection short");
                    const auto name="cache-"+std::to_string(req.id.value)+".bin";
                    output_bytes(dir/name,page);
                    caches<<job->generation<<'\t'<<name<<'\n';
                }
                output_bytes(dir/("result-"+std::to_string(req.id.value)+".bin"),result->bytes);
                lifecycle<<wall_ns()<<"\tpeek\t"<<req.id.value<<'\t'<<result->bytes.size()<<'\t'
                         <<int(result->state)<<'\t'<<result->model_tick->value<<'\n';
                if (!reads.consume(req.id) || reads.consume(req.id)) throw std::runtime_error("consumption not once-only");
                snapshot("after-consume",req.id.value);
                lifecycle<<wall_ns()<<"\tconsumed\t"<<req.id.value<<"\t0\t-\t-\n";
            } else {
                auto result=bytes.take(req.id);
                if (!result || !result->model_tick) throw std::runtime_error("write lacks model terminal");
                lifecycle<<wall_ns()<<"\twrite-terminal\t"<<req.id.value<<"\t0\t"<<int(result->state)
                         <<'\t'<<result->model_tick->value<<'\n';
            }
        }
        // Enumerate physical page versions still published by this model candidate.
        const auto& g=cfg.device.geometry;
        std::ofstream pages(dir/"pages.tsv");
        pages<<"block\tpage\tepoch\tprogram\tfile\n";
        for (std::uint32_t block=0;block<g.physical_blocks_per_bank();++block)
            for (std::uint32_t page=0;page<g.pages_per_block;++page) {
                const auto nand=bytes.nand({0,0,0,block,page,0});
                if (!nand || !nand->ready) continue;
                std::vector<std::uint8_t> data(dlu_bytes);
                auto job=store->try_read(nand->extent).value();
                auto done=store->wait(job,data.data(),data.size());
                if (done.status!=d::StoreStatus::Ok || done.actual_bytes!=dlu_bytes) throw std::runtime_error("short complete-page read");
                const auto name="nand-"+std::to_string(block)+"-"+std::to_string(page)+".bin";
                output_bytes(dir/name,data);
                pages<<block<<'\t'<<page<<'\t'<<nand->epoch<<'\t'<<nand->operation.value<<'\t'<<name<<'\n';
            }
        snapshot("request-drain",0);
        if (store->usage().outstanding_jobs || bytes.tickets() || reads.outstanding_results() || reads.result_bytes())
            throw std::runtime_error("request drain incomplete");
    }
    store->close();
    auto u=store->usage();
    resources<<"close\t0\t"<<u.extents<<'\t'<<u.jobs<<'\t'<<u.buffers<<'\t'<<u.working_pages<<'\t'
             <<u.outstanding_jobs<<"\t0\t0\t0\t0\n";
    if (u.extents||u.jobs||u.buffers||u.working_pages||u.outstanding_jobs) throw std::runtime_error("session drain incomplete");
    lifecycle<<wall_ns()<<"\tclosed\t0\t0\t-\t-\n";
    return success?0:2;
}
}

int main(int argc,char** argv) {
    try { return observe(argc,argv); }
    catch (const std::exception& e) { std::cerr<<e.what()<<'\n';return 5; }
}
