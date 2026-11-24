# EventLab SSD Access

EventLab SSD Access 把高带宽闪存（HBF）离散事件模型、物理 SSD 文件和 CUDA 程序接在同一条读写路径上。模型决定一个请求在哪个 Tick 使用哪个 Bank、读到哪个版本。数据后端把该版本的真实字节写入或读出 SSD。GPU 可以消费返回的内容，再由内容决定下一次访问地址。

例如，向模型提交一页 4 KiB 数据，随后读这页的两个 64 B 片段。第一次读可触发 NAND sense，在 SSD 文件的 Nand 区读整页并填入 Cache 区。第二次命中模型 Cache，只读 Cache 区。两次调用分别拿到原输入的不同片段。这个例子同时检验模型选源、实际文件动作和最终字节。[可运行用例](tests/read_lifecycle.cpp)

## 先跑通一写两读

物理数据后端使用 Windows x64 的无缓冲文件 I/O。准备 Visual Studio 2022 的 C++ 桌面开发工具、CMake、CTest 和 Python 3.10 或更高版本。在能调用这些工具的 Developer PowerShell 中执行。选择物理 SSD 上已有的本地目录作为输出位置，测试会在其中新建专用文件。这个示例只需要 CPU 和 SSD。

```powershell
git clone --branch main https://github.com/ZeePgm/EventLab-SSD-Access.git
cd EventLab-SSD-Access
$ssd = (Resolve-Path -LiteralPath (Read-Host '输入物理 SSD 上已有的测试目录')).Path
cmake -S . -B build-ssd -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON "-DHBF_EVENTLAB_SSD_ACCEPTANCE_ROOT=$ssd"
cmake --build build-ssd --config Release --target hbf_eventlab_read_data_tests
ctest --test-dir build-ssd -C Release -R '^data_lifecycle_sense_cache_origin$' --no-tests=error --output-on-failure -V
```

成功时会看到 `native NAND sense, Cache fill, Cache hit and unwritten sense verified`。用例还读取有效块中尚未编程的另一页，验证模型报告 `UnwrittenPage`，调用方收到错误和空结果。预期字节来自独立的输入夹具。日志给出本次专用文件的位置。[测试输入](acceptance/p0/fixtures/oracle) · [会话装配](tests/read_test_support.hpp)

如果只想看事件模型，可在工程根目录单独构建 CLI。这个入口从文本工作负载读取模型请求，输出各请求的完成状态和设备统计，可用来熟悉地址、命令和 Tick。

```powershell
cmake -S . -B build-model -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=OFF
cmake --build build-model --config Release --target hbf_eventlab_cli
./build-model/Release/hbf_eventlab_cli.exe examples/workloads/normal.txt
```

## 从哪里读代码

| 你要追踪的问题 | 入口 |
|---|---|
| 一个 Global 请求怎样拆成片段？模型事件和 SSD 作业分别由谁推进？ | [模型、数据端口和执行线程](docs/architecture.md) |
| 模型已收片、写票据仍在等待时该看哪个状态？Cache 换代或擦除后，迟到的读怎样取得原字节？ | [写入、选源、恢复与回收](docs/data-lifecycle.md) |
| 运行中的 kernel 如何取得返回值？怎样验证数据依赖，区分模型、主机和 GPU 的时间？ | [CUDA 接口、实验与重放](docs/gpu-and-experiment.md) |
| 公开结果包含哪些测量和验证？ | [证据索引](evidence/README.md) |
| 从独立仓库重新构建后跑过哪些用例？ | [迁移验收与复现命令](validation/README.md) · [逐项执行结果](validation/cases.tsv) |

CPU 核心从仓库根目录配置。GPU 前端有独立的 CMake 入口，会引入同一份核心，需要 CUDA 工具链和可运行对应架构的 NVIDIA GPU。开发时可先用 CPU 示例定位读写语义，再用 GPU 实验追踪从发布到消费的等待。[核心构建](CMakeLists.txt) · [GPU 构建](integrations/real_gpu/CMakeLists.txt)

若要在没有 SSD/GPU 实验环境的机器上核对已发表的测量，可从仓库根目录执行 `python -B evidence/verify.py`。它检查公开参考数据和汇总之间的一致性。重新测量本机的文件 I/O 与 GPU 消费需要运行上面的实盘路径和 CUDA 实验。[公开数据与核验范围](evidence/README.md)

本项目保留 EventLab 核心、GPU 前端和 CUDA 测试夹具的原始许可与来源。[许可证](LICENSE) · [第三方来源与许可](THIRD_PARTY_NOTICES.md)
