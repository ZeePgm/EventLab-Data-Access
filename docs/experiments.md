# 实验与证据索引

想看 RAM 和 SSD 在 GPU 等待上相差多少，先读 11 月 27 日的等待实验。想确认两种后端在取消、恢复、资源回收和返回字节上如何保持同一契约，读 R0–R7 阶段验收。实验提交固定了当时的源码和夹具，后续的文档整理沿用原测量身份。[发布附件、保留范围与归档位置](release-closeout.md)

## 科学附件与离线复算

下表给出固定标签 `eventlab-stage-20261127` 的两个附件地址。附件收录复算所需的原始科学记录，完整本地封存还保留了机器进程、工具链与运行回执。发布和实际下载验证见[处置记录](release-closeout.md)。

| 附件 | 内容与可核对结果 | SHA-256 |
|---|---|---|
| [waits-science.zip](https://github.com/ZeePgm/EventLab-Data-Access/releases/download/eventlab-stage-20261127/waits-science.zip) | 351 个原始文件。复算 12 个进程的 816 个请求、912 个动作，逐一核对 10 张结果表。 | `4e6f2b9eabbce33f390d1bfb7fe1aa1f814aa5beba5af3b9984037dc270c31d3` |
| [ram-science.zip](https://github.com/ZeePgm/EventLab-Data-Access/releases/download/eventlab-stage-20261127/ram-science.zip) | 332 个原始文件。核验 R0 夹具、R5/R7 共 576 步的设备实际值与模型重放，以及 R6 的 768 次成本观测请求。 | `b81b5bccbfb57697487bbbc58efcca45ef009e51ddfcd8bb6eeb6b39d3e1200f` |

将附件保存到仓库根目录，在 Python 3.12 环境中执行。每条命令使用一个新目录，先核对整包哈希，再解包并逐文件核对长度与 SHA-256，最后从观测数据复算。[附件验证器](../validation/verify_science_archive.py)

```powershell
python -B validation/verify_science_archive.py waits-science.zip out/waits-check
python -B validation/verify_science_archive.py ram-science.zip out/ram-check
```

## GPU 依赖访问的等待时间

在 RTX 5070 上，GPU 从同一冻结对象逐步读取 `next` 和 `value`，实际返回的 `next` 决定下一次访问地址。Host RAM 和物理 SSD 各测 1 链、16 链，每条链 8 步，每格 3 个独立进程。表内为 3 个进程的 GPU 完工时间中位数，区间从设备上最早一条链开始到最后一条链结束。

| 同时运行的链 | Host RAM | 物理 SSD |
|---|---:|---:|
| 1 链 × 8 步 | 1.107 ms | 3.091 ms |
| 16 链 × 8 步 | 10.200 ms | 12.121 ms |

12 个 GPU 进程及各自的 12 次模型重放覆盖 816 个请求、912 个原生动作。RAM 与 SSD 组按非配对样本比较。实际采样源码为 `cfee59e8`，独立分析与验收源码为 `9a154626`，报告提交为 `32930eec`。首份 GPU 运行正常退出，外层解析器因重复表头失败。修复后的验收沿用该进程的原始观测，其余 11 份继续按原顺序采集。[完整报告](../evidence/ram-ssd-dependent-waits-001/REPORT.md) · [实验协议](../experiments/ram_ssd_dependent_waits/protocol.json) · [验收和关键文件哈希](../experiments/ram_ssd_dependent_waits/acceptance.json)

完全封存的本地包 `ram-ssd-dependent-waits-001.zip` 内含 `source/` 和 `raw/`。在它的解压根目录，用 Python 3.12 和一个尚未创建的输出目录执行以下命令，可重建 10 张表并逐表比较哈希。此步骤读取已有结果，只需要 CPU。[复算入口](../experiments/ram_ssd_dependent_waits/recompute.py) · [独立验收器](../experiments/ram_ssd_dependent_waits/review.py)

```powershell
python -B source/experiments/ram_ssd_dependent_waits/recompute.py raw recomputed-local
```

## 独立 RAM 后端计划

| 阶段 | 验收范围与入口 |
|---|---|
| R0 | CPU、物理 SSD、GPU 分项准入，冻结来源、基线、时钟与独立夹具。[冻结记录](../validation/ram-r0/README.md) · [证据哈希索引](../validation/ram-r0/evidence-index.json) |
| R1–R3 | [R1 共用数据接口与 SSD 基线](../validation/ram/r1/acceptance.json)、[R2 RAM 字节与资源预算](../validation/ram/r2/acceptance.json)、[R3 两后端的版本、迟到与取消](../validation/ram/r3/acceptance.json)。 |
| R4–R6 | [R4 同模型三路差分](../validation/ram/r4/acceptance.json)、[R5 真实 GPU 消费与自身输入重放](../validation/ram/r5/acceptance.json)、[R6 资源与成本诊断](../validation/ram/r6/acceptance.json)。 |
| R7 | 最终实盘、RAM、GPU、PTX 和源码包复建；773 个指名 CTest 完成。[阶段报告](../validation/ram/r7/release.md) · [独立发布复核器](../validation/ram/r7/review_release.py) |

最终源码 A 为 `c7bcceab`，报告 B 为 `01381941`。B 保留审查前的 `READY_FOR_REVIEW`，独立复核人在 B 提交后重读八阶段证据并签发 `GR7_ACCEPTED`。47 个必需项通过，条件实施项 RAM40 决策为 `NONE`。本地完整包 `ram-plan-release-001.tar.gz` 保存阶段载荷、清单、源码 bundle 和提交后的复核收据；其中 `experiments/ram-plan/release-review-001/result.json` 记录 A、B 和逐阶段终态。[R7 冻结提交内的验收记录](../validation/ram/r7/acceptance.json)

## 较早的 SSD 测量与迁移验收

| 材料 | 对应的问题 |
|---|---|
| [2026 年 11 月 22–23 日 SSD、GPU 和 PTX 的历史测量](../evidence/README.md) | 旧夹具、1/4/16 链、两档发布延迟、每格 7 轮。正常 16 链的 3.539 ms 和 3.286 ms 分别为主机观测到的模型完成至就绪窗口，及其中至自身首笔文件 I/O 提交的窗口。[七轮端点分解](../evidence/wait-window.tsv) |
| [11 月 24 日迁移验收](../validation/README.md) | 独立仓重建时的六组 769 项用例。原生源码为 `b07b3926`，分析源码为 `544b5549`。[迁移机器记录](../validation/migration.json) · [逐名清单](../validation/cases.tsv) |

11 月 27 日的基础夹具将首条记录的下一索引设为 80，较早 SSD 实验为 224。新实验在每步记录实际 GPU 值和累积值，也单独分解受理、介质执行、模型许可、发布与 ACK。旧 3.286 ms 的起止事件、负载、分组和单位层次均与新表的 GPU 完工时间不同。[历史夹具和时序](../evidence/design.json) · [新协议](../experiments/ram_ssd_dependent_waits/protocol.json)

## 其他实验代码

- CPU 模型实验分别提供[容量扫描](../experiments/capacity/run.py)、[到达与策略](../experiments/arrival_policy/run.py)、[交错与到达间隔](../experiments/interleave_arrival/run.py)、[读调度](../experiments/read_scheduling/run.py)。各入口的 `--help` 列出输入与输出参数。
- GPU 链路可从[依赖读取工作负载](../experiments/gpu_dependent_access/workload.cu)、[同核重放](../experiments/gpu_dependent_access/replay.cpp)和[R5/R7 双后端客户端](../experiments/ram_gpu/client.cu)追踪。等待实验的[采集器](../experiments/ram_ssd_dependent_waits/runner.py)记录冻结设备、原始命令和每份进程的终态。
