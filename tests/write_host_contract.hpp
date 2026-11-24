#pragma once
#include "ssd_test_support.hpp"
#include "hbf_eventlab/data/write_lifecycle.hpp"
#include <algorithm>

namespace ssd_test {
inline void host_contract(const fs::path& directory, const fs::path& fixtures) {
    using namespace hbf_eventlab;
    using namespace hbf_eventlab::data;
    auto dir=directory/"host-contract";
    require(fs::create_directory(dir),"fresh host contract directory required");
    auto file=dir/"backing.bin";
    const auto expected=oracle(fixtures,"page-0-v17.bin");
    {
        SsdStore store(file,SsdConfig{});
        record(store.info(),file);
        WriteLifecycle lifecycle(store);
        SimulationConfiguration raw;
        raw.device.geometry.host_channels=1;
        raw.address.interleave_bytes=dlu_bytes;
        raw.host.writes=WriteCommandMode::Burst4096;
        raw.host.retained_fragments=0;
        const auto config=resolve_configuration(raw);
        EventQueue queue;
        DeviceDriver device(config.description(),config.values().execution,queue);
        RoundRobinInterleaver inter(raw.address.global_base,1,raw.device.geometry.channel_bytes(),dlu_bytes);
        HostDriver host(device,queue,inter,raw.host);
        host.set_data_port(lifecycle);

        // Bypass the Host with an otherwise well-sized local command. Handing
        // it off would modify ingress, acquire credit or schedule model work.
        LocalTransaction unreserved{{CommandId{91},Op::Write,{0,LocalByteAddress{}},64,0},{DataToken{0}}};
        unreserved.bindings.resize(1);
        auto before=queue.next_time();
        bool refused=false;
        try { device.try_submit(unreserved,[](const DeliveredResponse&){}); }
        catch(const std::invalid_argument&) { refused=true; }
        require(refused && !device.statistics().handoffs && !device.statistics().accepted &&
                !device.statistics().programs && queue.next_time()==before && device.activity().drained() &&
                store.usage().jobs==0 && store.usage().extents==0,"unreserved device handoff changed state");

        GlobalRequest request{GlobalRequestId{1},Op::Write,GlobalByteAddress{},4096,17};
        request.bytes_source=lifecycle.try_capture(expected.data(),expected.size()).value();
        host.load({request});
        request.bytes_source={};
        host.start();
        const auto report=SimulationRunner(queue,host,device).run(config.values().run);
        require(report.status==RunStatus::Completed && report.workload_success &&
                report.host.drained() && report.device.drained(),"finite Host did not drain");
        lifecycle.drain_io();
        auto done=lifecycle.take(request.id);
        require(done && done->state==WriteTicketState::Committed && !lifecycle.take(request.id),
                "finite Host ticket delivery");
        require(host.retained().size()==0 && host.storage().work==64,"finite model history changed");
        const auto used=store.usage();
        require(used.extents==1 && used.buffers==0 && used.jobs==0,"finite history retained transient byte owners");
        store.close();
    }
    DirectFile independent(file,DirectFileMode::OpenReadOnly);
    AlignedPage actual(independent.info().alignment_bytes);
    // The fixture config reserves one page in each ordered component region.
    require(independent.read(2*4096,actual.data(),4096)==4096 &&
            std::equal(expected.begin(),expected.end(),actual.data()),"finite Host NAND bytes mismatch");
    std::cout << "unreserved direct device rejected; finite Host retained 64 model records, "
                 "zero transient byte owners, and one correct NAND page\n";
}
}
