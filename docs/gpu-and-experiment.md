# CUDA 接口与数据依赖实验

GPU 访问的数据可以由 EventLab 选源，再从物理 SSD 读回。程序显式注册地址范围、使用受控接口并消费结果。这一过程有两种接入方式。

| 使用时刻 | 生产、交付与回收 |
|---|---|
| kernel 边界 | `SsdGpuTransfers::try_capture` 等待生产流并取得整页 D2H 快照，成功返回票据后可复用原设备输入。`try_submit` 将同一份捕获数据登记到 Host。读完成时，`try_upload` 将结果复制到持有租约的设备槽。调用方把最后一次使用排入消费流后调用 `finish`，服务侧根据 CUDA 事件回收。[边界接口](../integrations/real_gpu/include/hbflab/ssd_transfer.hpp) · [实现](../integrations/real_gpu/src/ssd_transfer.cu) |
| kernel 运行期间 | 主机将 `AsyncRuntime` 接到读写端口并持续服务。设备端 `AsyncDeviceClient::begin_read` 请求一个范围，`consume_read` 把已发布槽中的真实字节复制到调用方并确认消费。主机用票据与槽代次区分旧结果和新结果。[设备 helper](../integrations/real_gpu/include/hbflab/async_device.cuh) · [主机发布](../integrations/real_gpu/src/async_runtime.cu) · [模型与字节汇合](../integrations/real_gpu/src/backend.cpp) |

## 让返回的数据决定下一次访问

输入是八页共 32 KiB 的记录。每条记录占 64 B，前 8 B 是小端的 `next` 和 `value`。初始化走正常写入、program 和提交路径。GPU 逻辑地址范围的原设备内存填为 `0xff`，有效输入从已注册的 SSD 后端返回。每条独立链占一个单线程 CTA，执行八步。[输入生成](../experiments/gpu_dependent_access/run.py) · [CUDA 工作负载](../experiments/gpu_dependent_access/workload.cu)

每一步取出当前记录的 8 B，做一次 32 位无符号运算 `acc = (acc ^ value) * 16777619 + next`，然后请求 `base + next * 64`。因此，核对结果要同时看**下一次实际请求的地址**和最终累积值。独立 CPU 参考从输入镜像解码记录，并逐步比对地址、返回字段、累积值和最终位置。[CPU 参考与逐步核对](../experiments/gpu_dependent_access/analyze.py)

## 运行

在仓库根目录打开 PowerShell 7，准备 Visual Studio 2022 C++ 工具、Ninja、Python、NVIDIA 驱动及匹配的 CUDA Toolkit。`CUDA_PATH` 指向 Toolkit 安装目录。以下示例的 `120-real` 和 `compute_120` 对应计算能力 12.0，其他 GPU 请按设备和 Toolkit 支持的架构替换。输出目录建在本地 **NTFS 物理 SSD** 上，脚本会记录卷、扇区和文件信息，将各样本与同一设备关联。

```powershell
$build = 'build-ssd-gpu'
$ssd = (Resolve-Path -LiteralPath (Read-Host '输入物理 SSD 上已有的输出目录')).Path
$sample = (New-Item -ItemType Directory -Path (Join-Path $ssd ("dependent-" + [guid]::NewGuid()))).FullName
$opts = @{
    Target = 'cuda'
    CudaRoot = $env:CUDA_PATH
    CudaArchitectures = '120-real'
    PtxArchitecture = 'compute_120'
    BuildDir = $build
    SsdAcceptanceRoot = $ssd
}
& ./integrations/real_gpu/build.ps1 @opts -BuildTarget hbflab_gpu_dependent_access
& ./integrations/real_gpu/build.ps1 @opts -BuildTarget hbflab_dependent_replay
& ./acceptance/ssd_volume.ps1 -Directory $sample | Set-Content -Encoding utf8 "$sample/volume.json"
python -B experiments/gpu_dependent_access/run.py --exe "$build/hbflab_gpu_dependent_access.exe" --root $sample --first-repeat 1 --last-repeat 3
python -B experiments/gpu_dependent_access/analyze.py summarize --root $sample
```

矩阵有 1、4、16 条链和两档发布条件。三轮重复会生成 18 个正式样本和一个额外单链反事实样本。第一次汇总会校验输入、真实字节、请求身份和结果消费。若要复现历史重复规则，任意一组完工时间相对极差超过 20% 时补至七轮，再在最终样本上运行模型重放。

```powershell
$groups = Import-Csv -Delimiter "`t" -LiteralPath "$sample/summary.tsv"
$extend = @($groups | Where-Object { [double]$_.wall_range_pct -gt 20 }).Count -gt 0
if ($extend) {
    @{ extend_to = 7; criterion = 'pilot group wall_range_pct > 20' } |
        ConvertTo-Json | Set-Content -Encoding utf8NoBOM "$sample/pilot-decision.json"
    python -B experiments/gpu_dependent_access/run.py --exe "$build/hbflab_gpu_dependent_access.exe" --root $sample --first-repeat 4 --last-repeat 7
    python -B experiments/gpu_dependent_access/analyze.py summarize --root $sample
}
python -B experiments/gpu_dependent_access/run.py --replay --exe "$build/hbflab_dependent_replay.exe" --root $sample
```

新一次实验选用新样本目录。三轮和七轮的 `runs.tsv`、`paired.tsv` 分别给出逐轮指标和同链数配对差，`summary.tsv` 给出组内中位数。`replay/summary.json` 给出重放请求数和匹配数。重放按实测提交顺序、生产者、地址和准入 Tick 输入 CPU 模型，逐条比较开始 Tick 与原准入 Tick、结束 Tick 与原结束 Tick，并检查成功状态及一个模型扇区。它与 CPU 对 GPU 实际返回字节的核对是两个独立检查。[重放实现](../experiments/gpu_dependent_access/replay.cpp)

## 怎样解释测量结果

对照条件只改变实际发布。正常条件在模型结果与真实字节汇合后发布，延迟条件在同一时点起至少等待 2 ms。等待期间主机仍可处理其他请求。设备发出的下一次请求要等同链上一步消费完成，因此额外的发布等待可以反馈到后续模型到达时间。

历史测量在 RTX 5070 和 NVMe SSD 上完成。42 轮正式运行的 2,352 次访问逐步匹配 CPU 参考。额外反事实只改首条记录的 `next`，GPU 第二次实际访问从记录 224 变为 128。共计 2,360 次模型重放符合预期。下表为每组七轮的中位数，配对增量先按同轮相减再取中位数。[分组结果](../evidence/groups.tsv) · [反事实路径](../evidence/counterfactual.tsv)

| 链数 | 每轮访问次数 | 正常完工 ms | 延迟发布完工 ms | 配对增量 ms |
|---:|---:|---:|---:|---:|
| 1 | 8 | 3.52 | 20.08 | +16.54 |
| 4 | 32 | 10.61 | 21.98 | +11.97 |
| 16 | 128 | 33.74 | 37.39 | +3.23 |

**到达与完工**　每种链数的七个配对都观察到延迟组更晚完工。16 链时，同链相邻两步的平均到达间隔从 3.79 增至 4.29 ms，各链合并排序后的相邻到达间隔从 226 增至 256 µs。完工用主机从 kernel 启动至会话空闲的区间，包含运行时服务，排除初始化和最终拷回。只有同链数的两档具有相同访问总量。

**等待发生在哪里**　正常 16 链的每请求平均首笔前等待，七轮中位数为 3.286 ms。它从主机记录的模型完成一直量到本请求的首笔原生文件 I/O 提交。将其他请求的在途文件动作裁剪到这个窗口，覆盖比例的中位数为 84.87%。其中一轮恰为 3.286 ms，可拆成 2.789 ms 有其他文件 I/O 在途和 0.497 ms 无文件 I/O 审计覆盖。多数时间位于本请求记录 `source-read` 之前。`source-read` 在 `try_read` 返回后记录。现有时序未标记请求何时满足全部发读条件，无法把等待细分为硬件、调度或版本依赖的开销。

**并行读的证据边界**　16 链 GPU 请求在途峰值为 16，包含等待数据与发布的请求。按全部 42 轮文件动作的 `submit→complete` 重建，应用记录的文件 I/O 峰值每轮均为 1。GPU 在途数不能推出 SSD 设备内部并发度。下一步值得查清同时有多少请求已具备安全发读条件，再比较有界并行是否同时降低首笔前等待和程序完工时间。[读路径发起条件](../src/data/read_lifecycle.cpp)
