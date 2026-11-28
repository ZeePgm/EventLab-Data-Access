# EventLab-Data-Access

EventLab-Data-Access 将高带宽闪存（HBF）离散事件模型与 Host RAM、物理 SSD 两种数据后端连接起来。模型决定请求的 Tick、数据来源和版本，后端负责读写实际字节。两个后端共享数据生命周期层，由它在模型完成且所需字节就绪后交付读结果。运行中的 CUDA kernel 可以消费返回值，并用它决定下一次访问的地址。

[双平台逐项结果](docs/validation/linux-windows-a94cee3.md) · [实验与证据索引](docs/experiments.md) · [下载科学附件](https://github.com/ZeePgm/EventLab-Data-Access/releases/tag/eventlab-stage-20261127) · [离线核验命令](docs/experiments.md#科学附件与离线复算)

## Windows 与 Linux 的 CPU、RAM 和 SSD 验收

2026 年 11 月 28 日，两端从同一个干净提交 `a94cee3` 构建 Release，运行同一组 36 个 CTest 用例。Windows 和 Linux **各通过 36/36 项，零失败、零跳过**。本轮执行范围是 CPU 模型、RAM、SSD 文件后端及其共享生命周期。GPU 未参与本轮验收。

| 验证对象 | Windows 11 x64 | Ubuntu 26.04.1 LTS |
|---|---|---|
| 环境 | MSVC 19.44，CMake 3.31.6，本机 NVMe SSD，NTFS | G++ 15.2，CMake 4.2.3，云服务器系统盘，ext4 |
| CPU 模型 | 3 个请求均成功，处理 11,790 个事件，在 Tick 1,753,065 完成 | 同一负载的请求结果、事件数、完成 Tick 与 Windows 一致 |
| RAM 后端 | 稀疏分配、字节读回、配额、循环回收及取消通过。字节用例读回 36,961 B，匹配冻结夹具；采集工作集和私有提交量 | 同组用例通过，读回字节的 SHA-256 与 Windows 一致，567 个资源台账事件相符；从 `/proc/self/smaps_rollup` 采集 RSS |
| SSD 文件后端 | 在 NTFS 文件中写入五个区域，关闭、只读重开后逐区核对。检查对齐、短 I/O 和文件契约，并观察 Windows 重叠 I/O 的完成状态 | 在 ext4 系统云盘上以 `O_DIRECT` 完成相同的五区读写和重开校验。另核对稀疏文件、原生短读和 EOF，以及同步 `pread` 返回后、工作线程发布前的取消状态 |
| 共享生命周期 | 读聚合和写接纳各校验四组冻结输入，并覆盖错误传播、取消及资源释放 | 同组断言通过，两端对应的规范化模型轨迹及五区 SSD 文件的 SHA-256 一致 |

逐项报告列出 36 个用例在两端的状态和耗时，并提供 RAM 读回、20,480 B SSD 文件和两份 JUnit 的校验值。[逐项报告](docs/validation/linux-windows-a94cee3.md)

**Windows 历史验收。** 2026 年 11 月 24 日的独立仓库迁移还在 Windows x64、NVMe SSD 和真实 CUDA GPU 上通过了 769 项。六组分别为 CPU/SSD 539、GPU 130、GPU/SSD 6、PTX 17、前端 CPU 75、前端实盘 2。Linux 的实测范围见上表，目前没有 Linux GPU 验收结果。[历史统计](validation/migration.json) · [769 项用例明细](validation/cases.tsv)

### 复跑 36 项

在仓库根目录执行对应平台的命令。Windows 需要 Visual Studio 2022 C++ 桌面开发工具、CMake 组件和 Python。选择 NVMe 或其他待测 SSD 上已有的专用目录。

```powershell
$ssd = (Resolve-Path -LiteralPath (Read-Host '输入物理 SSD 上已有的测试目录')).Path
python -B validation/port_cpu.py --ssd-root "$ssd" --jobs 4
```

Ubuntu 需要 G++、GNU Make、CMake/CTest 和 Python 3.10 或更高版本。示例在用户目录建立测试目录，用 `findmnt` 确认它所在的挂载点。复现云服务器结果时选择 ext4 系统云盘。

```bash
mkdir -p "$HOME/eventlab-ssd"
findmnt -T "$HOME/eventlab-ssd"
python3 -B validation/port_cpu.py --ssd-root "$HOME/eventlab-ssd" --jobs 4
```

脚本在所选目录下新建子目录存放 SSD 测试文件，在本地 `out/port/` 保存运行记录、CTest 注册清单、原始日志及 JUnit。[验收脚本](validation/port_cpu.py) · [Linux 文件层](src/data/direct_file_linux.cpp)

## Windows 快速示例

### 从模型输入到 RAM 字节

首次使用时，克隆仓库并进入项目目录。

```powershell
git clone https://github.com/ZeePgm/EventLab-Data-Access.git
cd EventLab-Data-Access
```

在 Windows x64 上安装 Visual Studio 2022 的 C++ 桌面开发工具及 CMake 组件。本例使用 PowerShell、CMake/CTest 和 Python 3.12。从仓库根目录执行，确保 `cmake`、`ctest`、`python` 都在命令搜索路径中。

```powershell
$pythonExe = (Get-Command python).Source
cmake -S . -B build-quick -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON "-DPython3_EXECUTABLE=$pythonExe"
cmake --build build-quick --config Release --target hbf_eventlab_cli hbf_ram_r2_resources --parallel 1
./build-quick/Release/hbf_eventlab_cli.exe examples/workloads/normal.txt
ctest --test-dir build-quick -C Release -R '^ram_store_bytes$' --no-tests=error --output-on-failure -V
```

CLI 示例提交两个 4096 B 模型写请求，再提交一个依赖两次写完成的 8192 B 模型读请求。默认配置下三个 `GLOBAL` 均为 `Success`，整份负载在 Tick 1753065 完成。随后 `ram_store_bytes` 单独生成冻结夹具，使用 RAM 后端执行实际读写与复制。测试输出的 `evidence=` 指向本次运行的输入和观测字节，位于 `build-quick/ram-tests/`。这两步只需 CPU。[模型输入](examples/workloads/normal.txt) · [RAM 用例](validation/ram/r2/resources.cpp) · [夹具与验收](validation/ram-r0/fixtures/README.md)

### 在物理 SSD 上验证一写两读

选择物理 SSD 上已有的专用目录。下面的 CTest 用例初始化已知字节，第一次读从 Nand 区读取一页并填充 Cache，第二次读从 Cache 区取得另一段数据。用例还读取尚未编程的页，核对错误与空结果。测试建立独立文件，并打印文件位置。

```powershell
$ssd = (Resolve-Path -LiteralPath (Read-Host '输入物理 SSD 上已有的测试目录')).Path
cmake -S . -B build-ssd -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON "-DHBF_EVENTLAB_SSD_ACCEPTANCE_ROOT=$ssd"
cmake --build build-ssd --config Release --target hbf_eventlab_read_data_tests
ctest --test-dir build-ssd -C Release -R '^data_lifecycle_sense_cache_origin$' --no-tests=error --output-on-failure -V
```

成功输出含 `native NAND sense, Cache fill, Cache hit and unwritten sense verified`。[实盘用例](tests/read_lifecycle.cpp) · [独立期望字节](acceptance/p0/fixtures/oracle)

## 从哪里读代码

| 层次 | 实现与文档 |
|---|---|
| Host 和 Device 模型 | Host 拆分 Global 请求，Device 推进事件、Bank、Cache 和 NAND 状态。参见[模型会话](src/runtime/simulation_session.cpp)和[架构](docs/architecture.md)。 |
| 字节后端与生命周期 | 共享接口管理区域、作业和版本；读写生命周期将模型结果与实际字节关联。参见[ByteStore](include/hbf_eventlab/data/byte_store.hpp)、[RAM](src/data/ram_store.cpp)、[物理 SSD](src/data/ssd_store.cpp) 和[选源与回收](docs/data-lifecycle.md)。 |
| GPU 客户端 | 受控 CUDA 前端让 kernel 提交请求、消费返回字节并确认最后一次使用。参见[GPU 构建入口](integrations/real_gpu/CMakeLists.txt)、[依赖读取 kernel](experiments/gpu_dependent_access/workload.cu) 和[接口与时钟](docs/gpu-and-experiment.md)。 |
| 测试与实验 | [tests](tests) 与 [acceptance](acceptance) 是契约和夹具入口。按实验查找协议、运行器、逐项验收和已归档报告，请见[集中索引](docs/experiments.md)。 |

使用 CPU 可直接运行 `python -B evidence/verify.py` 核对 2026 年 11 月 22–23 日的历史参考表。RAM 后端阶段验收及后续 RAM/SSD 等待实验的运行身份、原始数据和复算入口列在集中索引中。

[许可证](LICENSE) · [第三方来源与许可](THIRD_PARTY_NOTICES.md)
