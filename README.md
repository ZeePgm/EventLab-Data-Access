# EventLab-Data-Access

EventLab-Data-Access lets CPU code and CUDA kernels read the bytes selected by a high-bandwidth flash (HBF) timing model. Consider a GPU following a chain of records. The model determines which page version a read sees and the simulation tick at which the read completes. To issue its next request, the GPU needs the `next` index stored in that version.

The project extends HBF-EventLab with two interchangeable byte stores, bounded host RAM and a dedicated file on an SSD. Both follow the same rules for selecting a source, pinning a version, and delivering a result. Researchers can run the same workload without HBF hardware, check the values the GPU consumes, and measure how long it waits with each backend. [Model and CUDA frontend provenance](THIRD_PARTY_NOTICES.md)

## How a read returns data

![The HBF model selects a source and version. The caller receives the bytes from host RAM or an SSD file once the model reports success and the bytes are ready. A CUDA kernel can use the returned next field to compute its next read address.](docs/figures/read-path.svg)

1. **The model selects the data source and schedules the read.** The modeled host splits a request across channels by address. The modeled device processes the read and write events. A read can draw from a page still being assembled (`Pending`), a cached page (`Cache`), or a NAND page. The model identifies the version when it selects the source. [Model architecture](docs/architecture.md)
2. **The data layer delivers the selected version.** For a write, it captures the input, assembles the page, and reports a commit once the model and backend both succeed. For a read, it holds the selected version even if another write changes the same page. It places each fragment at its offset in the original request and delivers the result once the modeled read succeeds and the bytes are ready. If a request is cancelled, in-flight jobs keep their buffers until they finish. [Data lifecycle](docs/data-lifecycle.md) · [Byte store interface](include/hbf_eventlab/data/byte_store.hpp)
3. **The GPU computes with the returned bytes.** The CUDA interface operates on explicitly registered address ranges. It can upload a read result between kernels or serve a running kernel that issues a read, consumes the result, and acknowledges it. The dependent-read workload reads `next` and `value`, updates an accumulator, and requests `base + next * 64`. In a single-chain experiment, changing only the first record's `next` from 80 to 160 moved the GPU's second request from byte offset 5,120 to 10,240. [CUDA interface](docs/gpu-and-experiment.md) · [Input and independent reference values](validation/ram-r0/fixtures/README.md) · [GPU observations](validation/ram/r7/release.md)

The RAM backend allocates 4 KiB pages on demand. The SSD backend uses a worker thread to access its file through unbuffered, overlapped I/O on Windows and through `O_DIRECT` with `pread` and `pwrite` on Linux. [RAM implementation](src/data/ram_store.cpp) · [Windows file I/O](src/data/direct_file.cpp) · [Linux file I/O](src/data/direct_file_linux.cpp)

## Build and reproduce the experiments

Each platform runs on a single machine. Clone the repository and run the commands from its root.

```text
git clone https://github.com/ZeePgm/EventLab-Data-Access.git
cd EventLab-Data-Access
```

### 1. Run the model and check RAM readback on a CPU

Install Git, a C++17 compiler, CMake with CTest, and Python 3. The examples use Python 3.12 and CMake 3.24 or later.

**Windows x64.** Install Visual Studio 2022 or its Build Tools with the **Desktop development with C++** workload and the CMake tools. Configure the build in a Developer PowerShell where `cmake`, `ctest`, and `python` are on the path.

```powershell
$pythonExe = (Get-Command python).Source
cmake -S . -B build/quick -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON "-DPython3_EXECUTABLE=$pythonExe"
```

**Ubuntu.** Use G++, GNU Make, and Bash.

```bash
cmake -S . -B build/quick -G "Unix Makefiles" -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON "-DPython3_EXECUTABLE=$(command -v python3)"
```

On either platform, build the two targets and run their tests.

```text
cmake --build build/quick --config Release --parallel 4 --target hbf_eventlab_cli hbf_ram_r2_resources
ctest --test-dir build/quick -C Release -R '^(host_cli_normal|ram_store_bytes)$' --no-tests=error -V
```

| Test | What it runs | Expected result |
|---|---|---|
| `host_cli_normal` | Two 4 KiB model writes followed by an 8 KiB read that depends on both | All three `GLOBAL` entries report `Success`. The completion line contains `tick=1753065 events=11790`. [Workload](examples/workloads/normal.txt) |
| `ram_store_bytes` | Writes, reads, and copies known bytes in RAM, then compares the readback with the frozen fixture | The test prints `verified 36961 bytes and 567 ledger events`. The `evidence=` path contains the inputs, observed bytes, and `verification.json`. [RAM test driver](validation/ram/resource_case.py) |

### 2. Run the 36 cross-platform checks on the target drive

These tests exercise the CPU model, RAM, the SSD file backend, and their shared lifecycle. They need only a CPU and the storage under test. To reproduce the November 28, 2026 baseline at its exact revision, run `git worktree add --detach ../eventlab-port-a94cee3 a94cee3` and enter that worktree before continuing.

Give the runner an **existing, writable directory dedicated to testing**. It creates a new subdirectory and regular files for each run. On Windows it also checks that the directory maps to a physical disk reported as an SSD.

**Windows PowerShell.** Select a directory on the local SSD.

```powershell
$ssd = (Resolve-Path -LiteralPath (Read-Host 'Enter an existing test directory on the SSD')).Path
python -B validation/port_cpu.py --ssd-root "$ssd" --jobs 4
```

**Linux Bash.** This example uses `eventlab-ssd` under the home directory. Check the device and filesystem with `findmnt` and `lsblk`. The validated Linux runs used ext4, and the file backend opens its file with `O_DIRECT`.

```bash
ssd="$HOME/eventlab-ssd"
mkdir -p "$ssd"
findmnt -T "$ssd"
lsblk -o NAME,TYPE,ROTA,MOUNTPOINTS
python3 -B validation/port_cpu.py --ssd-root "$ssd" --jobs 4
```

A successful run prints `36 tests passed`. The initial `evidence=` line points to the run directory under `out/port/`. Open `run.json` for the commit, commands, and final status, `junit.xml` for individual results, or `ctest.log` for the full test output. For example, `data_lifecycle_sense_cache_origin` checks that the first read fetches from NAND and fills the cache, that the next read hits the cache, and that reading an unwritten page returns an error. [Acceptance runner](validation/port_cpu.py) · [SSD read tests](tests/read_lifecycle.cpp)

### 3. Run dependent reads on a GPU

| Tested platform | How to reproduce and check the result |
|---|---|
| Windows 11, RTX 5070, CUDA 13.0.2, local NVMe SSD with NTFS | Use PowerShell 7, Visual Studio 2022, Ninja, and the CUDA Toolkit to build the GPU workload and CPU model replay tool. Run 1, 4, and 16 chains in a fresh SSD directory. `summary.tsv` reports completion times by group. `replay/summary.json` reports how many requests matched the model replay. [Windows build, sampling, and replay commands (Chinese)](docs/gpu-and-experiment.md#%E8%BF%90%E8%A1%8C) |
| Ubuntu 24.04.5, RTX 6000 Ada, CUDA 13.2, local NVMe SSD with ext4 | Apply the supplied patch to a separate worktree at `82643e9`. Run the backend tests, CUDA frontend tests, and the four-chain workload with each byte store. Each backend should complete and acknowledge 32 reads, with all 32 requests matching its model replay. The guide includes the patch, commands, and per-test reference results. [Linux CUDA 13.2 reproduction guide (Chinese)](docs/validation/linux-cuda-13.2.md) |

## Validation and results

**Cross-platform baseline.** Commit `a94cee3` passed all 36 tests with zero skips on both Windows 11 (local NVMe SSD, NTFS) and Ubuntu 26.04.1 (cloud system disk, ext4). The 36,961 bytes read back from RAM had the same SHA-256 on both platforms. The SSD test wrote five regions, closed the file, reopened it read-only, and verified each region. The final 20,480-byte files also had identical SHA-256 hashes. [Per-test results and hashes](docs/validation/linux-windows-a94cee3.md)

**GPU validation.** The earlier Windows migration to a standalone repository passed 769 tests covering the CPU model, SSD, CUDA, and PTX. The later Linux hardware run used `82643e9` with the CUDA 13.2 patch. It passed 546 backend tests and 230 frontend tests, for 776 distinct passes and zero skips. The 546 backend tests include all 36 cross-platform checks. [Windows migration record](validation/migration.json) · [Linux revision and validation record](docs/validation/linux-cuda-13.2.md)

**How long does the GPU take with each backend?** On a Windows RTX 5070 system, both backends served the same input. Each chain took eight dependent steps, and each condition ran in three independent processes. The table gives the median elapsed time on the GPU from the start of the first chain to the end of the last, including time spent waiting for the host to deliver bytes. Compare backends within a row to hold the read count fixed. Model service time is recorded in simulation ticks, and file I/O is timed separately on the host. [Experiment protocol](experiments/ram_ssd_dependent_waits/protocol.json) · [Per-process results and timing definitions](evidence/ram-ssd-dependent-waits-001/REPORT.md)

| Independent chains | Reads per process | Host RAM | Physical SSD |
|---:|---:|---:|---:|
| 1 | 8 | 1.107 ms | 3.091 ms |
| 16 | 128 | 10.200 ms | 12.121 ms |

**Recompute the published results on a CPU.** The first command checks the earlier SSD reference tables included in Git. To reproduce the timings above and the wait statistics, download `waits-science.zip` to the repository root and run the second command. To verify the independent RAM backend experiments, download `ram-science.zip` and run the third. The archive verifier requires Python 3.11 or later and a new output directory for each invocation. Use `python3` on Linux. [Download the release assets](https://github.com/ZeePgm/EventLab-Data-Access/releases/tag/eventlab-stage-20261127) · [Archive contents and SHA-256 hashes](docs/experiments.md#%E7%A7%91%E5%AD%A6%E9%99%84%E4%BB%B6%E4%B8%8E%E7%A6%BB%E7%BA%BF%E5%A4%8D%E7%AE%97)

```text
python -B evidence/verify.py
python -B validation/verify_science_archive.py waits-science.zip out/waits-check
python -B validation/verify_science_archive.py ram-science.zip out/ram-check
```

The wait archive should report `VERIFIED` after rebuilding 10 tables from 816 requests and 912 data operations across 12 processes. The RAM archive checks 576 GPU read steps and their model replays, along with 768 cost observations. [Experiment and source index](docs/experiments.md) · [License](LICENSE)
