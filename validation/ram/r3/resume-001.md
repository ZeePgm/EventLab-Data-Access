# R3 中断续接记录

2026-11-26。GR0、GR1、GR2 已接受。上一阶段的提交报告为 `e93b6e7`。本记录冻结恢复工作前的状态，后续判定使用新的运行编号和报告。

| 范围 | 原始证据 | 恢复时的判定 |
|---|---|---|
| 构建与进程 | `r3/runs/build-002`、`r3/resume-001/identity.json` | 核对候选 `7f1aac2b2805e563f999c3ff90e93a1546dd56a5`、Git tree、实际头文件和源文件、两个库、取消程序、原生测试程序及 84 份命令终态。 |
| R3 已执行回归 | `r3/runs/ctest-001` | JUnit 与冻结名单逐名相同。637 项全部实际运行并成功。 |
| RAM19、20、21、23、24 | `r3/native/runs/formal-002` | 20 个真实场景、两份逐字节和事件复算、24 个破坏性对照已执行。最终 GR3 评审仍在进行。 |
| RAM22 | `r3/cancel/runs/cpu-002`、`r3/independent/worker-issued-003.json` | 两种后端各有四个交付位置可继承。第五个位置证明 worker 已调度且继续持有槽和引用；取消发生在介质动作前，实际在途这一项验收失败。 |
| R4 准备 | `prep/r4/pilot-001`、`prep/r4/check-002`、`prep/r4/online-001` | 18 个预检进程、9,195 条模型记录、316 个物理动作分段。Host 两条在线输入均可自行重放；正式 36 份矩阵待 GR3 关闭后采集。 |
| R5 准备 | `prep/gpu/ssd/preflight-01/commands.jsonl` | 实际读取 18 份原进程回执、超时状态及输出摘要；这些进程属于预检。 |
| R6 | 剖析工具准备中 | 尚未进入正式采样或选择 RAM_OPT/NONE。 |

所有 raw 路径相对 `E:/SSD_Access/experiments/ram-plan`。恢复审计命令在仓库根执行。

```powershell
python -B validation/ram/r3/worker_issue_review.py ../experiments/ram-plan/r3/independent/worker-issued-003.json
python -B validation/ram/r3/resume_audit.py ../experiments/ram-plan/r3/resume-001/identity.json
```

**失败归因与继承**

- 测量失效和验收器缺陷。原 `issued` 守卫放在 worker 已选择 job、尚未调用 medium 的位置。独立审查将取消、放行、实际 submit 和 complete 按同一 Host 时钟关联，两后端均出现 cancel 在 submit 之前。原正向数据保留用于说明已调度任务的引用所有权。
- 契约仍为实际在途时能够接受交付取消，并持有底层所有权至确定终态。当前证据没有确定产品是否违反这一契约。新运行分别绑定已复制一部分的 RAM 数据，以及 Windows 原生 overlapped 读的提交、pending 状态和结果获取。
- 环境失败。`cpu-001` 卷查询受 PowerShell 执行环境限制，退出 1。原 `cpu-002` 在相同硬件门槛下通过卷核验。`native/preflight-001` 等运行保留了独立片段预留超过 16 张票据的错误布置；正式运行将互补片段同批登记，后片仍按冻结 Tick 发送。
- 复核程序故障。独立初稿读取 client.tsv 的 `id` 时遇到实际列名 `read_id`。归档脚本对该列修正后从原始文件重算。首次复制脚本时遇到 Windows 默认 GBK 解码错误，改用 UTF-8 后执行。原数据和阈值均可核验。

**下一任务** 为 T-R3-03 / RAM22。追加两个实际在途位置和定因负控，区分真实完成、仍 pending 和观测失效；维持原 120 s 场景、10 s request-drain、30 s close、容量和槽位。来源、条件、run 和输出必须另行绑定。GR3 需独立复核其余五项及新增两项现场证据。后续顺序为 R4 正式三方差分、R5 正式 GPU、R6 剖析及事前分支决定、R7 新候选和完整发布。
