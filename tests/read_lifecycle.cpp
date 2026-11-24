#include "read_test_support.hpp"
#include "read_cache_turnover.hpp"
#include <sstream>

namespace ssd_read_test {
namespace {
// Count native submissions from the DirectFile worker. Match full allocation
// identity so a correct value fetched from a different region fails the test.
std::size_t native_actions(const fs::path& audit, const std::string& action,
                           const std::string& region, std::optional<ExtentId> owner = {}) {
    std::ifstream input(audit);
    std::string line;
    require(bool(std::getline(input,line)), "missing native SSD audit");
    std::size_t count=0;
    while (std::getline(input,line)) {
        std::istringstream stream(line);
        std::vector<std::string> fields;
        std::string value;
        while (std::getline(stream,value,'\t')) fields.push_back(value);
        require(fields.size()>=13,"incomplete native record");
        if (fields[4]!="submit" || fields[5]!=action || fields[6]!=region) continue;
        if (owner && (std::stoull(fields[1])!=owner->session || std::stoull(fields[7])!=owner->slot ||
                      std::stoull(fields[8])!=owner->generation)) continue;
        require(std::stoull(fields[10])==4096,"source must be a full physical page read");
        ++count;
    }
    return count;
}

void missing(const fs::path& file,const fs::path& oracle) {
    Session s(file);
    const auto a=ssd_test::oracle(oracle,"page-0-v17.bin");
    const auto b=ssd_test::oracle(oracle,"page-0-v18.bin");
    s.write(1,0,a.data(),a.size());
    s.committed(1);
    s.submit(s.read(2,0));
    std::optional<ReadCandidate> candidate;
    s.until([&]{
        // Host-assigned command IDs are independent of the external parent.
        for (std::uint64_t id=1; id<=70 && !candidate; ++id)
            candidate=s.sim.device().reads().candidate(0,CommandId{id});
        return candidate.has_value();
    });
    const auto usage=s.store.usage();
    const auto senses=s.sim.device().statistics().senses;
    const auto records=fs::file_size(s.store.audit_path());
    for (unsigned i=0;i<128;++i)
        require(s.sim.device().reads().probe(*candidate).state!=ProbeState::Stale,"invalid probe fixture");
    require(s.store.usage().extents==usage.extents && s.store.usage().jobs==usage.jobs &&
            s.store.usage().buffers==usage.buffers && s.sim.device().statistics().senses==senses &&
            fs::file_size(s.store.audit_path())==records,"probe allocated or issued data work");
    check_bytes(s.result(2),a.data(),64);
    s.consume(2);
    s.store.pause();
    s.write(3,0,b.data(),64,18);
    const DluKey page{0,LocalDlu{0}};
    s.until([&]{auto p=s.writes.pending(page);return p && p->received_mask==1;});
    require(s.writes.pending(page)->ready_mask==0,"Pending was already materialized");
    const auto pending_actions=fs::file_size(s.store.audit_path());
    const auto pending_usage=s.store.usage();
    for (unsigned i=0;i<128;++i)
        require(s.sim.device().writes().forward(page,0).kind==ForwardKind::Available &&
                s.sim.device().writes().forward(page,1).kind==ForwardKind::MissingFragment,
                "inspection changed the received or missing fragment");
    require(s.store.usage().extents==pending_usage.extents && s.store.usage().jobs==pending_usage.jobs &&
            s.store.usage().buffers==pending_usage.buffers && fs::file_size(s.store.audit_path())==pending_actions,
            "repeated Pending inspection retained resources or issued byte actions");
    s.submit(s.read(4,0));
    s.submit(s.read(5,64));
    s.model_done(4);
    s.model_done(5);
    require(!s.reads.peek(GlobalRequestId{4}),"read returned before its received bytes were ready");
    auto failed=s.reads.peek(GlobalRequestId{5});
    require(failed && failed->state==ReadTicketState::ModelError && failed->bytes.empty() &&
            failed->fragments.at(0).status==ReadStatus::PendingWriteMissing,
            "missing fragment returned the preceding NAND version or fabricated bytes");
    const auto before=s.sim.device().statistics().senses;
    s.store.resume();
    const auto& result=s.result(4);
    check_bytes(result,b.data(),64);
    const auto& fragment=result.fragments.at(0);
    require(fragment.source==ReadSource::Pending && fragment.extent &&
            native_actions(s.store.audit_path(),"read","Pending",fragment.extent)==1 &&
            before==1 && s.sim.device().statistics().senses==before,"source was not the fixed Pending generation");
    s.consume(4);
    s.consume(5);
    s.write(6,64,b.data()+64,b.size()-64,18);
    s.committed(6);
    s.committed(3);
    std::cout<<"128 probes, old NAND A, Pending B and missing status 0xA verified\n";
}

void cache_origin(const fs::path& file,const fs::path& oracle) {
    Session s(file);
    const auto page=ssd_test::oracle(oracle,"page-0-v17.bin");
    s.write(1,0,page.data(),page.size());
    s.committed(1);
    const auto audit=s.store.audit_path();
    const auto nand_start=native_actions(audit,"read","Nand");
    const auto fills=native_actions(audit,"write","Cache");
    s.submit(s.read(2,0));
    const auto& first=s.result(2);
    check_bytes(first,page.data(),64);
    auto nand=first.fragments.at(0);
    require(nand.source==ReadSource::Nand && nand.extent &&
            s.sim.device().statistics().senses==1 && native_actions(audit,"read","Nand")==nand_start+1 &&
            native_actions(audit,"read","Nand",nand.extent)==1 && native_actions(audit,"write","Cache")==fills+1,
            "one issued sense must read its NAND allocation and fill the Cache exactly once");
    s.consume(2);
    const auto hits=native_actions(audit,"read","Cache");
    s.submit(s.read(3,64));
    const auto& second=s.result(3);
    check_bytes(second,page.data()+64,64);
    auto cached=second.fragments.at(0);
    require(cached.source==ReadSource::Cache && cached.extent && cached.extent!=nand.extent &&
            s.sim.device().statistics().cache_hits==1 && s.sim.device().statistics().senses==1 &&
            native_actions(audit,"read","Cache")==hits+1 && native_actions(audit,"read","Cache",cached.extent)>=1 &&
            native_actions(audit,"read","Nand")==nand_start+1 && native_actions(audit,"write","Cache")==fills+1,
            "cache hit must read the named Cache extent without another sense or NAND read");
    s.consume(3);
    // A different page of a live block really issues a sense and finds erased contents.
    s.submit(s.read(4,4096));
    const auto& erased=s.result(4);
    require(erased.state==ReadTicketState::ModelError && erased.bytes.empty() &&
            erased.fragments.at(0).status==ReadStatus::UnwrittenPage &&
            erased.fragments.at(0).source==ReadSource::ErasedNand &&
            s.sim.device().statistics().senses==2 && native_actions(audit,"read","Nand")==nand_start+2,
            "issued sense of an unwritten page must read once and deliver its model error");
    s.consume(4);
    read_cache_turnover(file.parent_path().parent_path(),oracle,s.writes);
    std::cout<<"native NAND sense, Cache fill, Cache hit and unwritten sense verified\n";
}

void aggregate(const fs::path& file,const fs::path& oracle) {
    Session s(file,2);
    const Page a=ssd_test::oracle(oracle,"page-0-v17.bin");
    const Page b=ssd_test::oracle(oracle,"page-0-v18.bin");
    const Page c=ssd_test::oracle(oracle,"page-1-v17.bin");
    const Page* local[2][2]={{&a,&b},{&c,&a}};
    std::vector<std::uint8_t> striped;
    for (unsigned page=0;page<2;++page)
        for (unsigned slot=0;slot<64;++slot)
            for (unsigned channel=0;channel<2;++channel) {
                const auto begin=local[channel][page]->begin()+slot*64;
                striped.insert(striped.end(),begin,begin+64);
            }
    s.write(1,0,striped.data(),striped.size());
    s.committed(1);
    constexpr unsigned at=8192-192, size=384;
    s.submit(s.read(2,at,size));
    const auto& good=s.result(2);
    check_bytes(good,striped.data()+at,size);
    require(good.fragments.size()==size/64 && !good.error_offset,"incorrect parent shape");
    for (unsigned i=0;i<good.fragments.size();++i)
        require(good.fragments[i].request_offset==i*64 && good.fragments[i].status==ReadStatus::Success,
                "fragments of the two channels were not restored to request order");
    s.consume(2);
    s.write(3,0,b.data(),64,18);
    s.until([&]{auto p=s.writes.pending({0,LocalDlu{0}});return p && p->received_mask==1;});
    s.submit(s.read(4,0,384));
    const auto& mixed=s.result(4);
    require(mixed.state==ReadTicketState::ModelError && mixed.bytes.empty() &&
            mixed.error_offset==128 && mixed.fragments.size()==6,"wrong error attribution for mixed parent");
    for (unsigned i=0;i<6;++i) {
        const auto& f=mixed.fragments[i];
        const bool absent=(i==2 || i==4);
        require(f.request_offset==i*64 && f.status==(absent?ReadStatus::PendingWriteMissing:ReadStatus::Success),
                "mixed per-fragment status or byte ordering lost");
    }
    s.consume(4);
    auto mismatch=s.read(5,0,384);
    mismatch.expected_content=17;
    s.submit(mismatch);
    const auto& rejected=s.result(5);
    require(rejected.state==ReadTicketState::ModelError && rejected.bytes.empty() &&
            rejected.error_offset==0 && rejected.reason=="DataMismatch" &&
            rejected.fragments[0].status==ReadStatus::Success &&
            rejected.fragments[2].status==ReadStatus::PendingWriteMissing,
            "a later missing fragment displaced the first Host verification error");
    s.consume(5);
    auto dependent=s.read(6,0);
    dependent.after={GlobalRequestId{5}};
    const auto commands=s.sim.device().statistics().handoffs;
    s.submit(dependent);
    const auto& cancelled=s.result(6);
    require(cancelled.state==ReadTicketState::ModelError && cancelled.reason=="DependencyFailed" &&
            cancelled.error_offset==0 && cancelled.bytes.empty() &&
            cancelled.fragments.at(0).source==ReadSource::None &&
            s.sim.device().statistics().handoffs==commands,
            "Host-only dependency failure issued or delivered device bytes");
    s.consume(6);
    std::cout<<"six-fragment cross-page two-channel parent and lowest-error offset 128 verified\n";
}
} // namespace
} // namespace ssd_read_test

int main(int argc,char** argv) {
    using namespace ssd_read_test;
    try {
        if(argc!=4) throw std::invalid_argument("scenario, dedicated SSD root and oracle directory required");
        const std::string name=argv[1];
        const auto file=ssd_test::fresh_file(argv[2],name);
        if(name=="pending_missing_read") missing(file,argv[3]);
        else if(name=="pending_forward_after_timeout") after_timeout(file,argv[3]);
        else if(name=="sense_cache_origin") cache_origin(file,argv[3]);
        else if(name=="read_version_invalidation") after_invalidation(file,argv[3]);
        else if(name=="egress_handoff") egress_handoff(file,argv[3]);
        else if(name=="parent_read_aggregate") aggregate(file,argv[3]);
        else throw std::invalid_argument("unknown read scenario");
        return 0;
    } catch(const std::exception& error) {
        std::cerr<<error.what()<<'\n';
        return 1;
    }
}
