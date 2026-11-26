#pragma once
#include "gpu_ssd_live_fixture.hpp"
#include "hbf_eventlab/statistics/event_stream.hpp"

namespace gpu_store_test {
using namespace gpu_ssd_test;
struct Admission {
    AsyncPayloadKey key;
    std::uint64_t dispatch, arrival, admitted, address, bytes;
};

struct RunTrace {
    std::vector<Admission> admissions;
    std::vector<ModelReadBinding> globals;
    struct Finished {std::uint64_t global, tick;bool success;};
    std::vector<Finished> finished;
    std::ofstream model_output;
    std::optional<hbf_eventlab::StatisticsEventStream> model;
    void attach(AsyncRuntimeOptions& options, const fs::path& full_projection = {}) {
        if (!full_projection.empty()) {
            model_output.exceptions(std::ios::failbit|std::ios::badbit);
            model_output.open(full_projection,std::ios::binary);
            model.emplace(model_output);
            options.backend.model_statistics=&*model;
        }
        admissions.reserve(128);
        globals.reserve(1024);
        finished.reserve(1024);
        options.backend.on_model_read_finished=[this](std::uint64_t global,std::uint64_t tick,bool success){
            require(finished.size()<1024,"model finish trace bound");
            finished.push_back({global,tick,success});
        };
        options.on_read_admitted=[this](const AsyncPayloadKey& key,std::uint64_t dispatch,
                std::uint64_t arrival,const TimedRead& r) {
            require(admissions.size()<128 && r.spans.size()==1,"admission trace bound/shape");
            admissions.push_back({key,dispatch,arrival,r.arrival_ps,r.spans[0].logical,r.spans[0].bytes});
        };
        options.backend.on_read_registered=[this](const ModelReadBinding& binding) {
            require(globals.size()<1024,"model registration trace bound");
            globals.push_back(binding);
        };
    }
    void write(const fs::path& dir) {
        if (model) model->flush();
        std::ofstream requests(dir/"admitted.tsv"),bindings(dir/"model-bindings.tsv");
        requests.exceptions(std::ios::failbit|std::ios::badbit);
        bindings.exceptions(std::ios::failbit|std::ios::badbit);
        requests<<"session\tlaunch\tproducer\tticket\tdispatch\tslot\tgeneration\tarrival_ps\tadmitted_ps\tlogical\tbytes\n";
        for(const auto& a:admissions)
            requests<<a.key.session<<'\t'<<a.key.launch<<'\t'<<a.key.producer<<'\t'<<a.key.ticket<<'\t'<<a.dispatch
                <<'\t'<<a.key.slot<<'\t'<<a.key.generation<<'\t'<<a.arrival<<'\t'<<a.admitted<<'\t'<<a.address<<'\t'<<a.bytes<<'\n';
        bindings<<"stream_id\tadmitted_ps\tglobal_id\tlogical\tbytes\n";
        for(const auto& b:globals)
            bindings<<b.stream_id<<'\t'<<b.admitted_ps<<'\t'<<b.global_id<<'\t'<<b.logical<<'\t'<<b.bytes<<'\n';
        std::ofstream ends(dir/"model-finished.tsv");
        ends.exceptions(std::ios::failbit|std::ios::badbit);
        ends<<"global_id\tend_ps\tsuccess\n";
        for(const auto& f:finished)ends<<f.global<<'\t'<<f.tick<<'\t'<<f.success<<'\n';
    }
};
}
