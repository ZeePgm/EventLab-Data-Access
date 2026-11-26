#include "hbflab/backend.hpp"
#include "hbf_eventlab/statistics/event_stream.hpp"

#include <algorithm>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
namespace fs = std::filesystem;
using Row = std::map<std::string,std::string>;

std::vector<std::string> columns(const std::string& line) {
    std::vector<std::string> values;
    for (std::size_t pos = 0;;) {
        const auto tab = line.find('\t',pos);
        values.push_back(line.substr(pos,tab-pos));
        if (tab == std::string::npos) return values;
        pos = tab+1;
    }
}

std::vector<Row> read_table(const fs::path& path) {
    std::ifstream in(path);
    std::string line;
    if (!std::getline(in,line)) throw std::runtime_error("missing header: "+path.string());
    const auto names = columns(line);
    std::vector<Row> rows;
    while (std::getline(in,line)) {
        const auto values = columns(line);
        if (values.size() != names.size()) throw std::runtime_error("incomplete row: "+path.string());
        auto& row = rows.emplace_back();
        for (std::size_t i = 0; i < names.size(); ++i) row.emplace(names[i],values[i]);
    }
    if (!in.eof() || rows.empty()) throw std::runtime_error("invalid table: "+path.string());
    return rows;
}

std::uint64_t number(const Row& row,const char* name) {
    const auto& text = row.at(name);
    std::uint64_t value = 0;
    auto parsed = std::from_chars(text.data(),text.data()+text.size(),value);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data()+text.size())
        throw std::runtime_error(std::string("invalid integer column ")+name);
    return value;
}

std::vector<hbflab::ReadResult> replay_stream(hbflab::TimingBackend& backend,
                                              const std::vector<Row>& accesses,
                                              const std::vector<hbflab::TimedRead>& inputs,
                                              std::size_t slots) {
    backend.begin_stream(slots);
    std::vector<hbflab::ReadResult> results(inputs.size());
    std::map<std::uint64_t,std::size_t> active;
    std::size_t completed = 0;
    auto collect = [&] {
        for (auto& completion : backend.take_completed()) {
            results.at(active.at(completion.id)) = std::move(completion.result);
            active.erase(completion.id);
            ++completed;
        }
    };
    for (std::size_t first = 0; first < inputs.size();) {
        const auto tick = inputs[first].arrival_ps;
        auto next = first + 1;
        while (next < inputs.size() && inputs[next].arrival_ps == tick) ++next;
        for (auto i = first; i < next; ++i) {
            const auto producer = number(accesses[i],"producer");
            const auto id = producer + 1;  // Same key as AsyncRuntime::Impl::poll.
            if (producer >= slots) throw std::runtime_error("invalid live producer ID");
            // If the previous ticket ends exactly one tick before this offer,
            // process that last event and reclaim its actual producer slot.
            while (active.count(id)) {
                const bool progressed = backend.advance_before(tick);
                collect();
                if (!progressed && active.count(id))
                    throw std::runtime_error("recorded same-producer offers overlap");
            }
            backend.submit_read(id,inputs[i]);
            active.emplace(id,i);
        }
        // Advance known work without crossing the next external offer. The
        // stream API requires submit_read's tick to be strictly in the future.
        const auto bound = next == inputs.size() ? UINT64_MAX : inputs[next].arrival_ps-1;
        while (backend.advance_before(bound)) collect();
        collect();
        first = next;
    }
    if (completed != results.size() || !active.empty()) throw std::runtime_error("stream replay did not drain");
    backend.end_stream();
    return results;
}

int replay_registered(const fs::path& sample,const fs::path& output) {
    const bool chain=fs::exists(sample/"metrics.tsv");
    const auto meta=read_table(sample/(chain?"metrics.tsv":"identity.tsv")).at(0);
    const auto requests=read_table(sample/"admitted.tsv");
    if(fs::exists(output) || !fs::create_directory(output))throw std::runtime_error("fresh replay directory required");
    std::ofstream stream(output/"model-events.jsonl",std::ios::binary);
    hbf_eventlab::StatisticsEventStream statistics(stream);
    hbflab::BackendOptions options;
    options.model_statistics=&statistics;
    options.geometry={1,1,2,4,4,1};
    std::vector<hbflab::ModelReadBinding> bindings;
    struct Terminal {std::uint64_t id,tick;bool ok;};
    std::vector<Terminal> terminal;
    options.on_read_registered=[&](const auto& r){bindings.push_back(r);};
    options.on_model_read_finished=[&](auto id,auto tick,bool ok){terminal.push_back({id,tick,ok});};
    hbflab::TimingBackend model(options);
    const auto bytes=chain?32768:number(meta,"registration_bytes");
    const auto base=model.reserve(bytes);
    if(base || model.now_ps()!=number(meta,"model_epoch_ps"))throw std::runtime_error("initial model mismatch");
    std::vector<hbflab::TimedRead> inputs;
    for(const auto& r:requests) {
        const auto at=number(r,"logical"),size=number(r,"bytes");
        if(at>=bytes || !size || size>bytes-at || number(r,"dispatch")!=inputs.size()+1)
            throw std::runtime_error("invalid recorded admitted request");
        inputs.push_back({number(r,"admitted_ps"),{{at,static_cast<std::uint32_t>(size)}}});
    }
    const auto results=replay_stream(model,requests,inputs,number(meta,"producer_slots"));model.finish();
    statistics.flush();
    std::ofstream parents(output/"parents.tsv"),globals(output/"model-bindings.tsv"),done(output/"model-finished.tsv");
    parents.exceptions(std::ios::failbit|std::ios::badbit);globals.exceptions(std::ios::failbit|std::ios::badbit);
    done.exceptions(std::ios::failbit|std::ios::badbit);
    parents<<"dispatch\tproducer\tticket\tbegin_ps\tend_ps\tsectors\tstatus\n";
    for(std::size_t i=0;i<results.size();++i) {
        const auto& r=results[i];const auto& q=requests[i];
        parents<<q.at("dispatch")<<'\t'<<q.at("producer")<<'\t'<<q.at("ticket")<<'\t'<<r.begin_ps<<'\t'<<r.end_ps<<'\t'<<r.sectors<<'\t'<<unsigned(r.status)<<'\n';
    }
    globals<<"stream_id\tadmitted_ps\tglobal_id\tlogical\tbytes\n";
    for(const auto& r:bindings) globals<<r.stream_id<<'\t'<<r.admitted_ps<<'\t'<<r.global_id<<'\t'<<r.logical<<'\t'<<r.bytes<<'\n';
    done<<"global_id\tend_ps\tsuccess\n";
    for(const auto& t:terminal)done<<t.id<<'\t'<<t.tick<<'\t'<<t.ok<<'\n';
    return 0;
}

int replay(const fs::path& sample,const fs::path& output) {
    const auto metrics = read_table(sample / "metrics.tsv");
    auto accesses = read_table(sample / "accesses.tsv");
    if (metrics.size() != 1 || accesses.size() != number(metrics[0],"completed"))
        throw std::runtime_error("replay input size mismatch");
    std::sort(accesses.begin(),accesses.end(),[](const Row& a,const Row& b) {
        return number(a,"dispatch") < number(b,"dispatch");
    });

    // The measured GPU fixture uses this geometry, Burst4096 initialization
    // and the backend's default timing. Check its exported constants and epoch.
    hbflab::BackendOptions options;
    options.geometry = {1,1,2,4,4,1};
    const auto& timing = options.timing;
    const auto& m = metrics.front();
    if (number(m,"sense_ps") != timing.media_timing.sense.value ||
        number(m,"program_ps") != timing.media_timing.program.value ||
        number(m,"erase_ps") != timing.media_timing.erase.value ||
        number(m,"cache_access_ps") != timing.media_timing.cache_access.value ||
        number(m,"read_window_ps") != timing.read_dispatch.wait.value)
        throw std::runtime_error("replay timing differs from measured configuration");
    hbflab::TimingBackend backend(options);
    const auto base = backend.reserve(8*4096);
    if (backend.now_ps() != number(m,"model_epoch_ps") ||
        backend.statistics().device.programs != number(m,"init_programs"))
        throw std::runtime_error("replay initialization differs from measured model");

    std::vector<hbflab::TimedRead> inputs;
    for (const auto& row : accesses) {
        const auto index = number(row,"host_record");
        if (index >= 512 || number(row,"record_bytes") != 8 || number(row,"dispatch") != inputs.size()+1)
            throw std::runtime_error("unexpected model request geometry or dispatch sequence");
        if (!inputs.empty() && number(row,"admitted_ps") < inputs.back().arrival_ps)
            throw std::runtime_error("input admission ticks regress");
        inputs.push_back({number(row,"admitted_ps"),{{base+index*64,8}}});
    }
    const auto modeled = replay_stream(backend,accesses,inputs,number(m,"producer_slots"));
    backend.finish();
    if (modeled.size() != accesses.size()) throw std::runtime_error("missing replay results");
    if (fs::exists(output)) throw std::runtime_error("replay output already exists");
    std::ofstream out(output);
    out.exceptions(std::ios::failbit | std::ios::badbit);
    out << "chain\tstep\tproducer\tticket\tdispatch\thost_record\tarrival_ps\tadmitted_ps\tend_ps"
           "\treplay_begin_ps\treplay_end_ps\tend_delta_ps\treplay_sectors\tstatus\tmatch\n";
    unsigned mismatches = 0, shifts = 0, ties = 0;
    for (std::size_t i = 0; i < accesses.size(); ++i) {
        const auto& row = accesses[i];
        const auto arrival = number(row,"arrival_ps"), admitted = inputs[i].arrival_ps, end = number(row,"end_ps");
        const auto& actual = modeled[i];
        const bool match = actual.status == hbflab::Status::Ok && actual.begin_ps == admitted &&
                           actual.end_ps == end && actual.sectors == 1;
        mismatches += !match;
        shifts += arrival != admitted;
        ties += i && inputs[i-1].arrival_ps == admitted;
        out << row.at("chain") << '\t' << row.at("step") << '\t' << row.at("producer") << '\t'
            << row.at("ticket") << '\t' << row.at("dispatch") << '\t' << row.at("host_record") << '\t'
            << arrival << '\t' << admitted << '\t' << end << '\t' << actual.begin_ps << '\t' << actual.end_ps << '\t';
        if (actual.end_ps < end) out << '-' << end-actual.end_ps;
        else out << actual.end_ps-end;
        out << '\t' << actual.sectors << '\t' << unsigned(actual.status) << '\t' << match << '\n';
    }
    out.close();
    std::cout << "recorded=" << accesses.size() << " matches=" << accesses.size()-mismatches
              << " mismatches=" << mismatches << " adjusted_arrivals=" << shifts
              << " tied_admissions=" << ties << '\n';
    return mismatches ? 2 : 0;
}
}

int main(int argc,char** argv) try {
    if(argc==4 && std::string(argv[1])=="--registered")return replay_registered(argv[2],argv[3]);
    if (argc != 3) throw std::invalid_argument("usage: hbflab_dependent_replay SAMPLE_DIR OUTPUT.tsv");
    return replay(argv[1],argv[2]);
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
