#include "hbflab/ssd_transfer.hpp"
#include "read_test_support.hpp"
#include <cuda_runtime.h>
#include <iomanip>

namespace {
using namespace ssd_read_test;
using hbflab::SsdGpuTransfers;

void check(cudaError_t status) {
    if (status != cudaSuccess) throw std::runtime_error(cudaGetErrorString(status));
}
template<class T> struct Device {
    T* ptr = nullptr;
    explicit Device(std::size_t count) { check(cudaMalloc(reinterpret_cast<void**>(&ptr), count * sizeof(T))); }
    void release() { check(cudaFree(ptr)); ptr = nullptr; }
    ~Device() { if (ptr) cudaFree(ptr); }
    Device(const Device&) = delete;
    Device& operator=(const Device&) = delete;
};
struct Stream {
    cudaStream_t handle = nullptr;
    Stream() { check(cudaStreamCreateWithFlags(&handle, cudaStreamNonBlocking)); }
    ~Stream() { cudaStreamDestroy(handle); }
};

__global__ void produce_page(const std::uint8_t* encoded, std::uint8_t* output) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    // Frozen input is encoded by the fixture. Only this kernel materializes
    // the source page consumed by the D2H capture.
    output[i] = static_cast<std::uint8_t>(encoded[i] - ((i % 127) + 1));
}
__global__ void compute(const std::uint8_t* returned, unsigned* output, unsigned size) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < size) output[i] = returned[i] * 257u + (i ^ 0x5a5au);
}

struct Fixture {
    Session s;
    Stream producer, consumer;
    Device<std::uint8_t> seed{4096}, source{4096};
    Device<unsigned> output{4096};
    SsdGpuTransfers transfers, other_transfers;
    explicit Fixture(const fs::path& file)
        : s(file), transfers(s.sim, s.reads, 1, fs::path(file).concat(".gpu.tsv")),
          other_transfers(s.sim, s.reads, 1, fs::path(file).concat(".second-pool.tsv")) {}

    void produce(const Page& page) {
        Page encoded{};
        for (unsigned i = 0; i < encoded.size(); ++i)
            encoded[i] = static_cast<std::uint8_t>(page[i] + (1 + i % 127));
        check(cudaMemcpyAsync(seed.ptr, encoded.data(), encoded.size(), cudaMemcpyHostToDevice, producer.handle));
        // Keep the pageable fixture input alive through its upload, then leave
        // the actual producing kernel unsynchronized for the capture call.
        check(cudaStreamSynchronize(producer.handle));
        produce_page<<<16, 256, 0, producer.handle>>>(seed.ptr, source.ptr);
        check(cudaGetLastError());
    }
    void confirm_source(const Page& expected) {
        Page witness{};
        check(cudaMemcpyAsync(witness.data(), source.ptr, witness.size(), cudaMemcpyDeviceToHost, producer.handle));
        check(cudaStreamSynchronize(producer.handle));
        require(witness == expected, "GPU producer did not generate the independent expected bytes");
    }
    GlobalRequest page_write(std::uint64_t id) const {
        GlobalRequest request{GlobalRequestId{id}, Op::Write, GlobalByteAddress{0}, 4096, 17};
        request.not_before = s.next_input();
        return request;
    }
    void verify_read(std::uint64_t id, unsigned offset, unsigned size, const std::uint8_t* expected,
                     ReadSource first_source, const char* origin) {
        auto read = s.read(id, offset, size);
        s.submit(read);
        const auto& result = s.result(id);
        require(result.state == ReadTicketState::Ready && result.model_tick &&
                result.fragments.at(0).source == first_source && result.fragments.at(0).extent,
                "model did not select the requested physical source");
        const auto& fragment = result.fragments.front();
        {
            auto cpu = s.reads.try_claim(read.id);
            require(cpu && s.reads.peek(*cpu) && !s.reads.peek(read.id) && !s.reads.consume(read.id),
                    "CPU result claim was not exclusive");
            require(transfers.try_upload(read.id, consumer.handle).delivery == hbflab::SsdGpuDelivery::ResultAlreadyTaken,
                    "GPU bypassed an outstanding CPU claim");
        } // unsubmitted CPU claim releases this same result
        auto lease = transfers.try_upload(read.id, consumer.handle).lease;
        require(lease && lease->device_bytes != source.ptr && lease->size == size,
                "result GPU allocation, address or range is wrong");
        check(cudaStreamSynchronize(consumer.handle)); // returned data ready, no consumer queued yet
        const auto conflict = other_transfers.try_upload(read.id, producer.handle);
        require(!conflict.lease && conflict.delivery == hbflab::SsdGpuDelivery::ResultAlreadyTaken &&
                !s.reads.try_claim(read.id) && !s.reads.consume(read.id) && !s.reads.peek(read.id),
                "second GPU pool or CPU acquired an already published result");
        require(transfers.poll() == 0 &&
                !transfers.try_capture(page_write(99), seed.ptr, producer.handle),
                "one-slot budget recycled the result before the consumer");
        if (size == 4096) {
            auto second = s.read(3, 64);
            s.submit(second);
            s.result(3);
            require(transfers.try_upload(second.id, consumer.handle).delivery == hbflab::SsdGpuDelivery::SlotBusy,
                    "GPU result ownership is indistinguishable from local slot pressure");
            auto another = other_transfers.try_upload(second.id, producer.handle).lease;
            require(another && another->device_bytes != lease->device_bytes && another->size == 64,
                    "independent ready parent did not use the other GPU pool");
            compute<<<1, 64, 0, producer.handle>>>(another->device_bytes, output.ptr, 64);
            check(cudaGetLastError());
            other_transfers.finish(another->ticket);
            std::array<unsigned,64> second_output{};
            check(cudaMemcpyAsync(second_output.data(),output.ptr,sizeof(second_output),cudaMemcpyDeviceToHost,producer.handle));
            check(cudaStreamSynchronize(producer.handle));
            for (unsigned i=0; i<64; ++i)
                require(second_output[i] == expected[64+i]*257u + (i ^ 0x5a5au), "second GPU pool returned wrong bytes");
            require(other_transfers.poll()==1 && !s.reads.consume(second.id) && !s.reads.consume(read.id),
                    "retiring one GPU pool released another parent's claim");
            std::cout << "two_pool_conflict=rejected cpu_consume=rejected independent_parent_bytes=64\n";
        }
        compute<<<(size + 127) / 128, 128, 0, consumer.handle>>>(lease->device_bytes, output.ptr, size);
        check(cudaGetLastError());
        transfers.finish(lease->ticket);
        std::vector<unsigned> actual(size);
        check(cudaMemcpyAsync(actual.data(), output.ptr, size * sizeof(unsigned),
                              cudaMemcpyDeviceToHost, consumer.handle));
        check(cudaStreamSynchronize(consumer.handle));
        for (unsigned i = 0; i < size; ++i) {
            const unsigned decoded = actual[i] - (i ^ 0x5a5au);
            require(decoded == ((static_cast<unsigned>(expected[i]) << 8u) | expected[i]),
                    "GPU calculation did not consume returned oracle bytes");
        }
        std::cout << "parent=" << id << " origin=" << origin << " first_extent=" << fragment.extent->slot
                  << " extent_generation=" << fragment.extent->generation << " model_tick=" << result.model_tick->value
                  << " gpu_checked_bytes=" << size << " slot=" << lease->ticket.slot
                  << " generation=" << lease->ticket.generation << '\n';
        require(transfers.poll() == 1 && !s.reads.peek(read.id) && !s.reads.consume(read.id),
                "GPU consumer did not retire exactly one result");
    }
};

void capture(const fs::path& file, const fs::path& oracle) {
    const Page a = ssd_test::oracle(oracle, "page-0-v17.bin"), b = ssd_test::oracle(oracle, "page-0-v18.bin");
    require(a != b, "capture and replacement fixture must differ");
    Fixture f(file);
    f.produce(a);
    const auto ticket = f.transfers.try_capture(f.page_write(1), f.source.ptr, f.producer.handle);
    require(ticket.has_value(), "GPU input capture failed");
    require(!f.transfers.try_capture(f.page_write(98), f.source.ptr, f.producer.handle),
            "unsubmitted capture did not reserve its slot");
    f.produce(b);
    f.confirm_source(b);
    f.source.release(); // no device source or caller allocation survives model submission
    require(f.transfers.try_submit(*ticket).disposition == InputDisposition::Registered,
            "captured page did not enter the normal model");
    {
        SimulationSession foreign(config());
        auto same_id = f.s.read(1, 0);
        foreign.submit(same_id);
        bool rejected = false;
        try {
            SsdGpuTransfers wrong(foreign, f.s.reads, 1, fs::path(file).concat(".foreign.gpu.tsv"));
        } catch (const std::invalid_argument&) { rejected = true; }
        require(rejected, "two sessions with the same parent ID accepted a crossed data port");
    }
    f.s.model_done(1);
    f.s.reads.drain_io();
    const auto commit = f.s.writes.take(GlobalRequestId{1});
    require(commit && commit->state == WriteTicketState::Committed && commit->model_tick &&
            f.s.writes.stats().accepted_fragments == 64 && f.s.writes.stats().program_issued == 1,
            "GPU input did not commit through the regular Fragment64 model path");
    std::cout << "parent=1 write_model_tick=" << commit->model_tick->value
              << " d2h_bytes=4096 source_overwritten_and_freed=1 model_programs=1\n";
    f.verify_read(2, 0, 4096, a.data(), ReadSource::Nand, "Nand-first-fragment");
    require(f.s.callbacks.size() == 3 && f.s.callbacks.at(GlobalRequestId{1}) == 1 &&
            f.s.callbacks.at(GlobalRequestId{2}) == 1 && f.s.callbacks.at(GlobalRequestId{3}) == 1 &&
            f.s.reads.stats().nand_reads >= 1,
            "physical input or return issued unexpected model transactions");
    bool rejected = false;
    try { f.transfers.try_capture(f.page_write(80), a.data(), f.producer.handle); }
    catch (const std::invalid_argument&) { rejected = true; }
    require(rejected, "a host pointer was admitted as a GPU device page");
    const auto cancelled = f.transfers.try_capture(f.page_write(81), f.seed.ptr, f.producer.handle);
    require(cancelled.has_value(), "invalid source consumed the final GPU slot");
    f.transfers.discard_capture(*cancelled);
    rejected = false;
    try { f.transfers.try_submit(*cancelled); }
    catch (const std::invalid_argument&) { rejected = true; }
    require(rejected && f.s.writes.stats().accepted_fragments == 64 && f.s.writes.tickets() == 0,
            "discarded capture remained submittable or touched the model");
}

void returned(const fs::path& file, const fs::path& oracle) {
    const Page a = ssd_test::oracle(oracle, "page-0-v17.bin"), b = ssd_test::oracle(oracle, "page-0-v18.bin");
    require(!std::equal(a.begin(), a.begin()+64, b.begin()) &&
            !std::equal(a.begin()+64, a.begin()+128, b.begin()+64), "A/B read ranges must differ");
    Fixture f(file);
    f.produce(a);
    f.confirm_source(a);
    f.s.write(1, 0, b.data(), 64, 18);
    f.s.until([&] {
        const auto pending = f.s.writes.pending({0, LocalDlu{0}});
        return pending && pending->received_mask == 1;
    });
    f.verify_read(2, 0, 64, b.data(), ReadSource::Pending, "Pending");
    f.s.submit(f.s.read(6, 64));
    const auto& missing = f.s.result(6);
    const auto failed = f.transfers.try_upload(GlobalRequestId{6}, f.consumer.handle);
    require(missing.fragments.at(0).status == ReadStatus::PendingWriteMissing &&
            failed.state == ReadTicketState::ModelError && !failed.lease,
            "GPU published bytes for a missing model fragment");
    f.s.consume(6);
    f.s.write(3, 64, b.data()+64, b.size()-64, 18);
    f.s.committed(3);
    f.s.committed(1);
    f.verify_read(4, 0, 64, b.data(), ReadSource::Nand, "Nand");
    f.verify_read(5, 64, 64, b.data()+64, ReadSource::Cache, "Cache");
    f.confirm_source(a);
    const auto stats = f.s.reads.stats();
    require(stats.pending_reads == 1 && stats.nand_reads == 1 && stats.cache_reads == 1 &&
            stats.consumed == 4 && f.s.sim.device().statistics().senses == 1,
            "SSD actions, consumers or model senses differed from the three fixed sources");
    require(f.s.callbacks.size()==6 && std::all_of(f.s.callbacks.begin(), f.s.callbacks.end(),
            [](const auto& entry){ return entry.second == 1; }), "unexpected model transaction count");
}
} // namespace

int main(int argc, char** argv) {
    try {
        if (argc != 4) throw std::invalid_argument("scenario, dedicated SSD root and oracle directory required");
        const std::string name = argv[1];
        if (name != "gpu_input_capture" && name != "gpu_returned_payload")
            throw std::invalid_argument("unknown GPU SSD boundary scenario");
        int device;
        cudaDeviceProp prop{};
        check(cudaGetDevice(&device));
        check(cudaGetDeviceProperties(&prop, device));
        std::cout << "gpu_uuid=" << std::hex << std::setfill('0');
        for (unsigned char byte : prop.uuid.bytes) std::cout << std::setw(2) << static_cast<unsigned>(byte);
        std::cout << std::dec << "\ngpu_name=" << prop.name << '\n';
        const auto file = ssd_test::fresh_file(argv[2], name);
        if (name == "gpu_input_capture") capture(file, argv[3]);
        else returned(file, argv[3]);
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
