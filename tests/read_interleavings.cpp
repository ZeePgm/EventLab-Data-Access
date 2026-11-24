#include "read_test_support.hpp"

#include <sstream>

namespace ssd_read_test {
namespace {
const DluKey first_dlu{0,LocalDlu{0}};
const PhysicalNandAddress first_page{0,0,0,0,0,0};

// The native descriptor stream is independent of the model's source selection.
// Compare the full allocation identity. One physical slot can serve many epochs.
struct NativeTransfer {
    ExtentId extent;
    std::string action, region;
};

std::vector<NativeTransfer> completed(const SsdStore& store) {
    std::ifstream stream(store.audit_path());
    std::string line;
    require(bool(std::getline(stream,line)), "missing native audit header");
    std::vector<NativeTransfer> transfers;
    while (std::getline(stream,line)) {
        std::istringstream row(line);
        std::uint64_t ns, session, job, generation, offset, expected, actual;
        std::size_t lane, slot;
        std::string event, action, region, status;
        int system_error;
        require(bool(row >> ns >> session >> job >> lane >> event >> action >> region >> slot
                         >> generation >> offset >> expected >> actual >> status >> system_error),
                "incomplete physical descriptor");
        if (event != "complete") continue;
        require(session==store.session() && offset==slot*std::uint64_t{4096} && expected==4096 &&
                actual==4096 && status=="Ok" && system_error==0, "invalid native completion");
        transfers.push_back({{session,slot,generation},action,region});
    }
    return transfers;
}

std::size_t count_io(const std::vector<NativeTransfer>& log, const char* action, const char* region,
                     const ExtentId& id) {
    return std::count_if(log.begin(),log.end(),[&](const NativeTransfer& transfer) {
        return transfer.action==action && transfer.region==region && transfer.extent==id;
    });
}

void check_one_fragment(const ReadResult& result, ReadSource source, const std::uint8_t* expected) {
    check_bytes(result,expected,64);
    require(result.fragments.size()==1 && result.fragments.front().source==source &&
            result.fragments.front().status==ReadStatus::Success && result.fragments.front().extent &&
            result.fragments.front().request_offset==0, "incorrect source or status in fixed result");
}

void reject_without_effect(Session& session, const GlobalRequest& request) {
    const auto before=session.store.usage();
    const auto native=completed(session.store).size();
    const auto globals=session.sim.host().results().size();
    const auto commands=session.sim.device().statistics().handoffs;
    const auto tick=session.sim.now();
    const auto next=session.sim.next_event_time();
    require(session.sim.try_submit(request).disposition==InputDisposition::Backpressured,
            "result credit exhaustion did not backpressure the read");
    const auto after=session.store.usage();
    require(after.extents==before.extents && after.jobs==before.jobs && after.buffers==before.buffers &&
            session.sim.now()==tick && session.sim.next_event_time()==next &&
            session.sim.host().results().size()==globals && !session.sim.host().results().count(request.id) &&
            session.sim.device().statistics().handoffs==commands && completed(session.store).size()==native,
            "rejected read changed model registration, physical allocations or physical work");
}

void require_closed(Session& session) {
    session.sim.close_input();
    const auto final=session.sim.run_to_completion();
    require(final.run.status==RunStatus::Completed && final.run.device.drained() && final.run.host.drained(),
            "model did not drain at close");
    session.reads.drain_io();
    require(!session.store.failed() && !session.store.usage().jobs && !session.store.usage().buffers,
            "closed model left transient physical jobs or buffers");
}

void invalidation_case(const fs::path& file, const Page& a, const Page& b, bool cache_hit) {
    Session session(file);
    session.write(1,0,a.data(),a.size(),17);
    session.committed(1);
    const auto old_nand=session.writes.nand(first_page)->extent.id();

    // Populate the real cache before asking for a hit. The miss branch starts
    // with an empty tag and fixes the old NAND directly at sense issue.
    if (cache_hit) {
        session.submit(session.read(2,0));
        check_one_fragment(session.result(2),ReadSource::Nand,a.data());
        session.consume(2);
    }
    const auto before=completed(session.store);
    const auto senses=session.sim.device().statistics().senses;
    const auto hits=session.sim.device().statistics().cache_hits;
    session.reads.hold_reads(true);
    session.submit(session.read(3,64));
    session.model_done(3);
    require(!session.reads.peek(GlobalRequestId{3}) &&
            session.sim.device().statistics().senses==senses+(cache_hit?0:1) &&
            session.sim.device().statistics().cache_hits==hits+(cache_hit?1:0),
            "old read did not take the requested model path while physical I/O was paused");
    session.write(4,0,b.data(),b.size(),18);
    session.model_done(4);
    session.writes.drain_io();
    const auto commit=session.writes.take(GlobalRequestId{4});
    require(commit && commit->state==WriteTicketState::Committed,
            "replacement write did not physically commit while the old read was held");
    require(!session.sim.device().cache().contains(first_page),
            "old cache tag survived the legal rewrite");
    session.submit(session.read(5,64));
    session.model_done(5);
    const auto rewritten=completed(session.store);
    require(!session.reads.peek(GlobalRequestId{3}) && !session.reads.peek(GlobalRequestId{5}) &&
            count_io(rewritten,"read","Nand",old_nand)==count_io(before,"read","Nand",old_nand) &&
            session.sim.device().statistics().senses==senses+(cache_hit?1:2),
            "old sense executed under hold or new read used the invalidated tag");

    session.reads.hold_reads(false);
    const auto& old=session.result(3);
    const auto& latest=session.result(5);
    check_one_fragment(old,cache_hit ? ReadSource::Cache : ReadSource::Nand,a.data()+64);
    check_one_fragment(latest,ReadSource::Nand,b.data()+64);
    const auto old_source=*old.fragments.front().extent;
    const auto new_source=*latest.fragments.front().extent;
    const auto after=completed(session.store);
    require(new_source==session.writes.nand(first_page)->extent.id() && new_source!=old_nand &&
            count_io(after,"read","Nand",new_source)==1, "replacement read accessed the wrong NAND version");
    if (cache_hit) {
        require(count_io(before,"write","Cache",old_source)==1 &&
                count_io(rewritten,"read","Cache",old_source)==0 &&
                count_io(after,"read","Cache",old_source)==1 &&
                count_io(after,"read","Nand",old_nand)==count_io(before,"read","Nand",old_nand),
                "old cache result did not read its retired SSD allocation");
    } else {
        require(old_source==old_nand && old_source.slot!=new_source.slot &&
                old.fragments.front().epoch!=latest.fragments.front().epoch &&
                count_io(before,"read","Nand",old_source)==0 && count_io(after,"read","Nand",old_source)==1,
                "issued sense lost its original NAND identity or issued more than one native read");
    }
    session.consume(3);
    session.consume(5);
    require_closed(session);
}

void late_terminal(const fs::path& file,const Page& written,bool cancel) {
    Session session(file);
    session.write(1,0,written.data(),written.size());
    session.committed(1);
    const auto source=session.writes.nand(first_page)->extent.id();
    if (!cancel) session.reads.inject_next_read(SsdFault::ShortRead);
    session.store.pause_after_issue(true);
    session.submit(session.read(2,0));
    session.until([&]{return session.reads.read_io(GlobalRequestId{2}).has_value();});
    const auto job=*session.reads.read_io(GlobalRequestId{2});
    require(session.store.wait_issued(job) && count_io(completed(session.store),"read","Nand",source)==0,
            "expected a genuinely issued read before its native action");
    if (cancel) {
        session.reads.abort();
        const auto* cancelled=session.reads.peek(GlobalRequestId{2});
        require(cancelled && cancelled->state==ReadTicketState::Cancelled && cancelled->bytes.empty() &&
                session.reads.consume(GlobalRequestId{2}) && !session.reads.consume(GlobalRequestId{2}),
                "issued cancellation was not available for one immediate consumption");
    }
    session.model_done(2);
    require(!session.sim.device().egress(0).entries() && !session.sim.device().reads().parent_count() &&
            session.sim.host().results().at(GlobalRequestId{2}).state==LogicalResult::Success,
            "physical error or cancellation changed the model read outcome");
    session.store.pause_after_issue(false);
    session.store.wait_dispatch_idle();
    session.reads.poll();
    require(count_io(completed(session.store),"read","Nand",source)==1,
            "the issued native read failed to access its original extent");
    if (!cancel) {
        const auto stop=session.store.stop_reason();
        const auto* error=session.reads.peek(GlobalRequestId{2});
        require(error && error->state==ReadTicketState::BackendError && error->bytes.empty() &&
                stop && stop->status==SsdStatus::ShortIo && stop->actual_bytes==2048,
                "short physical read was published as bytes or confused with model failure");
        session.consume(2);
    }
    require(session.callbacks[GlobalRequestId{2}]==1 && !session.reads.peek(GlobalRequestId{2}) &&
            !session.store.usage().jobs && !session.store.usage().buffers,
            "late completion resurrected the read or leaked a transient resource");
}
} // namespace

void after_timeout(const fs::path& file,const fs::path& oracle) {
    const auto a=ssd_test::oracle(oracle,"page-0-v17.bin");
    const auto b=ssd_test::oracle(oracle,"page-0-v18.bin");
    Session session(file,1,ReadLimits{1,4},storage(),1);
    session.write(1,0,a.data(),64,17);
    session.until([&]{return session.writes.pending(first_dlu).has_value();});
    session.reads.drain_io();
    require(session.writes.pending(first_dlu)->ready_mask==1,"old Pending fragment was not materialized");
    // Keep just the identity. Only production code may extend the extent lifetime.
    const auto old=session.writes.pending(first_dlu)->extent.id();
    const auto generation=session.writes.pending(first_dlu)->generation;
    const auto deadline=session.sim.device().writes().find(first_dlu)->deadline;
    // The Host requires complete registered coverage for a legal timeout retry.
    // The not_before field keeps 63 fragments out of the first generation.
    GlobalRequest suffix{GlobalRequestId{6},Op::Write,GlobalByteAddress{64},4032,17};
    suffix.bytes_source=session.writes.try_capture(a.data()+64,4032).value();
    suffix.not_before=Tick{checked_add(deadline.value,100000)};
    session.submit(suffix);
    session.reads.hold_reads(true);
    session.submit(session.read(2,0));
    session.model_done(2);
    require(session.sim.device().writes().find(first_dlu) &&
            session.sim.device().writes().find(first_dlu)->generation==generation &&
            !session.reads.peek(GlobalRequestId{2}), "old read was not fixed before timeout");
    reject_without_effect(session,session.read(4,0));
    session.until([&]{return session.sim.host().statistics().assembly_timeout_errors==1;});
    require(!session.sim.device().writes().find(first_dlu) && !session.reads.peek(GlobalRequestId{2}),
            "old Pending was not retired before its frozen SSD read");
    session.model_done(1);
    session.model_done(6);
    session.writes.drain_io();
    for (auto id : {1u,6u}) {
        auto receipt=session.writes.take(GlobalRequestId{id});
        require(receipt && receipt->state==WriteTicketState::Committed,
                "the original page failed to commit after the legal timeout retry");
    }
    require(session.sim.host().statistics().timeout_retry_rounds==1,
            "the original page did not complete via its model timeout retry");
    session.write(3,0,b.data(),b.size(),18);
    session.until([&]{return session.sim.device().writes().find(first_dlu)!=nullptr;});
    {
        const auto current=session.writes.pending(first_dlu);
        require(current && current->generation!=generation && current->extent.id().slot!=old.slot,
                "old Pending extent was reused while the fixed read could still access it");
    }
    session.model_done(3);
    session.writes.drain_io();
    const auto replacement=session.writes.take(GlobalRequestId{3});
    require(replacement && replacement->state==WriteTicketState::Committed,
            "replacement failed to commit with the old physical reader held");
    require(count_io(completed(session.store),"read","Pending",old)==0 && !session.reads.peek(GlobalRequestId{2}),
            "old read physically completed before its action was released");
    session.reads.hold_reads(false);
    const auto& fixed=session.result(2);
    check_one_fragment(fixed,ReadSource::Pending,a.data());
    require(*fixed.fragments.front().extent==old && fixed.fragments.front().generation==generation &&
            count_io(completed(session.store),"read","Pending",old)==1,
            "fixed read lost its old generation or its native read descriptor");
    session.consume(2);
    session.submit(session.read(4,0));
    check_one_fragment(session.result(4),ReadSource::Nand,b.data());
    session.consume(4);
    require_closed(session);
    std::vector<SsdExtent> allocations;
    bool old_slot_reclaimed=false;
    while (auto extent=session.store.allocate(SsdRegion::Pending)) {
        if (extent->id().slot==old.slot) {
            require(extent->id().generation>old.generation,"Pending allocation generation did not advance");
            old_slot_reclaimed=true;
        }
        allocations.push_back(std::move(*extent));
    }
    require(old_slot_reclaimed && allocations.size()==session.store.config().region_pages[1],
            "read or retired Pending owner leaked a physical allocation");
    std::cout << "old Pending generation " << generation.value << " slot " << old.slot
              << " survived timeout and the replacement write until its actual read\n";
}

void after_invalidation(const fs::path& file,const fs::path& oracle) {
    const auto a=ssd_test::oracle(oracle,"page-0-v17.bin");
    const auto b=ssd_test::oracle(oracle,"page-0-v18.bin");
    invalidation_case(file,a,b,false);
    invalidation_case(ssd_test::fresh_file(file.parent_path().parent_path(),"p4-retired-cache"),a,b,true);
    std::cout << "both old sense and old cache hit returned the original 64 bytes after legal rewrite\n";
}

void egress_handoff(const fs::path& file,const fs::path& oracle) {
    const auto a=ssd_test::oracle(oracle,"page-0-v17.bin");
    Session session(file,1,ReadLimits{1,4});
    session.write(1,0,a.data(),a.size(),17);
    session.committed(1);
    session.store.pause_after_issue(true);
    const auto prior=completed(session.store).size();
    session.submit(session.read(2,128));
    session.until([&]{return session.sim.device().egress(0).bytes()==64;});
    const auto job=session.reads.read_io(GlobalRequestId{2});
    require(job && session.store.wait_issued(*job), "native read never reached the issued-before-action gate");
    require(session.sim.device().reads().parent_count()==1 && session.sim.device().egress(0).entries()==1,
            "model Parent and Egress never held the chosen fragment");
    session.model_done(2);
    require(!session.sim.device().reads().parent_count() && !session.sim.device().egress(0).entries() &&
            !session.sim.device().reads().outstanding(0) && !session.reads.peek(GlobalRequestId{2}) &&
            completed(session.store).size()==prior, "model credit or external result crossed a wrong boundary");
    reject_without_effect(session,session.read(3,192));
    session.store.pause_after_issue(false);
    const auto& external=session.result(2);
    check_one_fragment(external,ReadSource::Nand,a.data()+128);
    reject_without_effect(session,session.read(3,192));
    require(session.reads.peek(GlobalRequestId{2})==&external &&
            std::equal(external.bytes.begin(),external.bytes.end(),a.begin()+128),
            "published CPU envelope did not survive until consumer acknowledgement");
    session.consume(2);
    session.submit(session.read(3,192));
    check_one_fragment(session.result(3),ReadSource::Cache,a.data()+192);
    session.consume(3);
    require_closed(session);
    auto root=file.parent_path().parent_path();
    late_terminal(ssd_test::fresh_file(root,"p4-cancel-issued-read"),a,true);
    late_terminal(ssd_test::fresh_file(root,"p4-short-issued-read"),a,false);
    std::cout << "one external result survived Parent and Egress release, then its acknowledgement admitted the next read\n";
}
} // namespace ssd_read_test
