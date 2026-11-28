# 迁移验收

## Windows 与 Linux 的 CPU、RAM 和 SSD 验收

提交 `a94cee3` 的 Release 验收覆盖 CPU 模型、RAM 字节后端和 SSD 文件后端。Windows 11 与 Ubuntu 26.04.1 LTS 各执行相同的 36 项，全部通过。逐项报告列出两端每项状态和耗时，并附 RAM 读回、SSD 文件和两份 JUnit 的 SHA-256。[双平台逐项报告](../docs/validation/linux-windows-a94cee3.md) · [复跑命令](../README.md#windows-与-linux-的-cpuram-和-ssd-验收) · [验收脚本](port_cpu.py)

## 独立仓库迁移验收

本轮从独立 Git 仓库的干净检出重新构建 CPU 和 CUDA 程序。公开的逐项结果取自本轮 CTest JUnit，列出套件、用例名和执行状态。模型推进修复与七次重复实验的历史结果另有单独入口。[逐项结果](cases.tsv) · [本轮统计与原件指纹](migration.json) · [历史证据](../evidence/README.md)

### 重建验证环境

在 Windows x64 上准备 Visual Studio 2022 C++ 工具链、CMake、CTest、Ninja 和 Python 3.10 或更高版本。CUDA 部分需要可用的 NVIDIA GPU 和匹配的 CUDA Toolkit。以下命令从项目根目录运行，使用物理 SSD 上专门为本轮创建的目录。请按本机 GPU 选择原生架构和对应 PTX 架构。

```powershell
$ssd = (Resolve-Path -LiteralPath (Read-Host '输入本轮物理 SSD 测试目录')).Path
cmake -S . -B build-ssd -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON "-DHBF_EVENTLAB_SSD_ACCEPTANCE_ROOT=$ssd"
cmake --build build-ssd --config Release
ctest --test-dir build-ssd -C Release --no-tests=error --output-on-failure --output-junit cpu.xml

$gpuOpts = @{
    Target = 'cuda'
    CudaRoot = $env:CUDA_PATH
    CudaArchitectures = '120-real'
    PtxArchitecture = 'compute_120'
    BuildDir = 'build-gpu'
    SsdAcceptanceRoot = $ssd
}
& ./integrations/real_gpu/build.ps1 @gpuOpts
ctest --test-dir build-gpu -C Release -L '^gpu$' -LE '^p6$' --no-tests=error --output-on-failure --output-junit gpu.xml
ctest --test-dir build-gpu -C Release -L '^p6$' --no-tests=error --output-on-failure --output-junit ssd-gpu.xml
ctest --test-dir build-gpu -C Release -R '^lab_(async_)?ptx_' -LE '^gpu$' --no-tests=error --output-on-failure --output-junit ptx.xml
ctest --test-dir build-gpu -C Release -R '^data_lifecycle_(block_snapshot_epoch|frontend_read_spans)$' --no-tests=error --output-on-failure --output-junit frontend-ssd.xml
$frontCpu = (Import-Csv -Delimiter "`t" validation/cases.tsv | Where-Object suite -eq 'frontend-cpu').case
$frontCpu | Set-Content -Encoding ascii build-gpu/frontend-cpu-cases.txt
ctest --test-dir build-gpu -C Release --tests-from-file "$PWD/build-gpu/frontend-cpu-cases.txt" --no-tests=error --output-on-failure --output-junit frontend-cpu.xml
```

CPU 配置包含 539 个注册用例。与原工程核心注册清单逐名比对，退出的唯一用例是旧 Qwen 应用的专用审计 `experiment_qwen_audit_unit`。张量桥仍使用的范围检查头文件随工程提供，对应的八个 `tensor_compute_*` 用例均纳入本轮。GPU、SSD＋GPU 和 PTX 的发现名单分别与此前的 130、6 和 17 项清单逐名核对。另有 75 项前端 CPU 契约和 2 项前端实盘用例，六组共执行 769 项，零失败、零跳过。按文件选取前端 CPU 套件的命令需要 CTest 3.29 或以上。

短实验采用 1、4、16 链 × 两档发布 × 三次重复，再加一轮单链反事实。先生成负载并核验真实字节、CPU 参考和实际 I/O，再把这些运行的准入事件交给模型重放。运行器、分析器和原生可执行文件的身份列在本轮记录中。[GPU 构建、负载与重放命令](../docs/gpu-and-experiment.md)
