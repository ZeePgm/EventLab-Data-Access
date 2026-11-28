# EventLab-Data-Access

EventLab-Data-Access 将高带宽闪存（HBF）离散事件模型与 Host RAM、物理 SSD 两种数据后端连接起来。模型决定请求的 Tick、数据来源和版本，后端负责读写实际字节。两个后端共享数据生命周期层，由它在模型完成且所需字节就绪后交付读结果。运行中的 CUDA kernel 可以消费返回值，并用它决定下一次访问的地址。

[实验与证据索引](docs/experiments.md) · [下载科学附件](https://github.com/ZeePgm/EventLab-Data-Access/releases/tag/eventlab-stage-20261127) · [离线核验命令](docs/experiments.md#科学附件与离线复算) · [归档记录](docs/release-closeout.md)

## 从模型输入到 RAM 字节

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

## 在物理 SSD 上验证一写两读

选择物理 SSD 上已有的专用目录。下面的 CTest 用例初始化已知字节，第一次读从 Nand 区读取一页并填充 Cache，第二次读从 Cache 区取得另一段数据。用例还读取尚未编程的页，核对错误与空结果。测试建立独立文件，并打印文件位置。

```powershell
$ssd = (Resolve-Path -LiteralPath (Read-Host '输入物理 SSD 上已有的测试目录')).Path
cmake -S . -B build-ssd -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON "-DHBF_EVENTLAB_SSD_ACCEPTANCE_ROOT=$ssd"
cmake --build build-ssd --config Release --target hbf_eventlab_read_data_tests
ctest --test-dir build-ssd -C Release -R '^data_lifecycle_sense_cache_origin$' --no-tests=error --output-on-failure -V
```

成功输出含 `native NAND sense, Cache fill, Cache hit and unwritten sense verified`。[实盘用例](tests/read_lifecycle.cpp) · [独立期望字节](acceptance/p0/fixtures/oracle)

## Windows 与 Linux 的 CPU、RAM 和 SSD 验收

2026 年 11 月 28 日，提交 `a94cee3` 在 Windows 11 的本机 NVMe SSD（NTFS）和 Ubuntu 26.04.1 LTS 的系统云盘（ext4）上各通过 36/36 项，均为零失败、零跳过。两端的 CPU 完成 Tick、RAM 读回字节和 SSD 重新打开后的文件内容一致。[36 项逐项结果与字节校验](docs/validation/linux-windows-a94cee3.md)

在仓库根目录执行对应命令。Ubuntu 使用 G++、CMake/CTest、GNU Make 和 Python 3.10 或更高版本。将测试目录建在待验证的文件系统上，用 `findmnt` 确认挂载点。

```bash
mkdir -p "$HOME/eventlab-ssd"
findmnt -T "$HOME/eventlab-ssd"
python3 -B validation/port_cpu.py --ssd-root "$HOME/eventlab-ssd" --jobs 4
```

在装有 Visual Studio 2022 C++ 工具链和 CMake 组件的 Windows x64 上，使用 PowerShell 选择 SSD 上已有的专用目录。

```powershell
$ssd = (Resolve-Path -LiteralPath (Read-Host '输入物理 SSD 上已有的测试目录')).Path
python -B validation/port_cpu.py --ssd-root "$ssd" --jobs 4
```

两端使用同一脚本配置 Release，构建 CPU CLI、两种后端及生命周期测试。SSD 测试文件写入所选目录下的独立子目录。Git 提交、工作区状态、存储设备、CTest 注册清单、运行日志和 JUnit 结果保存在本地 `out/port/`。[验收入口](validation/port_cpu.py)

RAM 的四个资源场景会逐字节比对冻结夹具，并从原始台账复核配额与释放。Linux 的 `linux_rss_bytes` 来自 `/proc/self/smaps_rollup`。SSD 文件层按目标文件报告的 `STATX_DIOALIGN` 校验缓冲区、偏移和长度，要求文件系统支持 `O_DIRECT`、`O_TMPFILE`、预分配和 FIEMAP；可在目标服务器的 ext4 普通目录中验证。取消用例比较两个后端的可见结果，同时记录 Linux 同步读返回后、worker 发布前的状态。[Linux 文件层](src/data/direct_file_linux.cpp) · [RAM 资源校验](validation/ram/r2/check_resources.py) · [取消与结果对照](validation/ram/r3/cancel_case.py)

## 从哪里读代码

| 层次 | 实现与文档 |
|---|---|
| Host 和 Device 模型 | Host 拆分 Global 请求，Device 推进事件、Bank、Cache 和 NAND 状态。参见[模型会话](src/runtime/simulation_session.cpp)和[架构](docs/architecture.md)。 |
| 字节后端与生命周期 | 共享接口管理区域、作业和版本；读写生命周期将模型结果与实际字节关联。参见[ByteStore](include/hbf_eventlab/data/byte_store.hpp)、[RAM](src/data/ram_store.cpp)、[物理 SSD](src/data/ssd_store.cpp) 和[选源与回收](docs/data-lifecycle.md)。 |
| GPU 客户端 | 受控 CUDA 前端让 kernel 提交请求、消费返回字节并确认最后一次使用。参见[GPU 构建入口](integrations/real_gpu/CMakeLists.txt)、[依赖读取 kernel](experiments/gpu_dependent_access/workload.cu) 和[接口与时钟](docs/gpu-and-experiment.md)。 |
| 测试与实验 | [tests](tests) 与 [acceptance](acceptance) 是契约和夹具入口。按实验查找协议、运行器、逐项验收和已归档报告，请见[集中索引](docs/experiments.md)。 |

使用 CPU 可直接运行 `python -B evidence/verify.py` 核对 2026 年 11 月 22–23 日的历史参考表。RAM 后端阶段验收及后续 RAM/SSD 等待实验的运行身份、原始数据和复算入口列在集中索引中。

[许可证](LICENSE) · [第三方来源与许可](THIRD_PARTY_NOTICES.md)
