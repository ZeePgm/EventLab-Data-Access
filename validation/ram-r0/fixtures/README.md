# R0 独立夹具 R0.4

六份夹具共用 `design.json`。输入和期望由本目录的 Python 程序生成，只读取输入规格及本仓固定的模型配置。逐字节和逐步参考在普通 CPU 上运行。六个模型输入也用本轮从本仓构建的 `hbf_eventlab_cli.exe` 独立预检。

| 夹具 | 冻结内容与复核入口 |
|---|---|
| F-BYTES | 两对象 × 两版本 × 两页，每页 4096 B。每个 64 B 扇区由 8 B 小端坐标头和 SHAKE256 的 56 B 组成。检查全部 512 个扇区和跨页的 97 B 有效范围。 |
| F-MODEL | 生成六份原生 workload、small.ini 及各自的预期：捕获后的冷读、Pending 命中和缺片、冷读后 Cache 命中、迟到读绑定旧版本、恢复成功、缺一个片段的恢复失败。逻辑标签按模型合法状态推导。模型 CLI 验证接纳输入的逻辑完成、服务种类、恢复次数及排空。实际动作和数据交付留给相应后续阶段。 |
| F-LATE | 两套可定位的暂停序列分别覆盖“选源持引用后、提交实际读之前”和“worker 已领取作业、实际动作之前”。前者可以在模型允许的合法改写后读出 v17，后者用现有 SSD worker 门控验证取消后作业仍持有引用。RAM 门控在 RAM 执行器实现时接入。 |
| F-GPU | A、B 各 4096 B；每个 512 B parent 包含 32 个 16 B lane，每 lane 有四个小端 uint32。两份 CPU 期望各列 1024 个输入字段、位置和结果。现有 GPU 夹具验证了接口及部分宽度，完整 4096 B 的双后端消费者留给 R5。 |
| F-CHAIN | 两份各 32768 B，均符合已有依赖客户端的 512 个 64 B 记录格式。CPU 表记录链号、步号、相对地址、记录号、next、value 和累积值。基础图为十六个互不相交的 32 节点环；变体只改记录 0 的 next。 |
| F-FAIL | `definition.json` 列出资源枯竭、模型可恢复/终态故障、真实读/写故障、五个取消位置与重复/错代完成的刺激、预期和释放边界。资源不足时保留同一输入重试；实际动作和消费者分别保护引用。 |

这里的 34 份载荷（含衍生的模型输入、结果和定义）均在 `manifest.json` 中登记大小和 SHA-256。清单自身的 SHA-256 为 `c8e75b75ee188bff6c4d4dc791aa27eddca1e6e9352ae732c6fdb7c9372152a9`。脚本、Python 版本和实际执行文件的哈希记录在各 run 的 `inputs.json`。R0 后续复验使用新的输出目录。

## 两个手算点

对象 1、版本 17、页 1、页内偏移 0 的坐标按 `uint8, uint8, uint16 LE, uint32 LE` 编码为 `01 11 01 00 00 00 00 00`。从对象偏移 4079 开始读 97 B 时，下页的第一个字节在返回范围中的位置为 4096 − 4079 = 17，故结果的第 17 个零基字节必为 `01`。负例在这个位置写入 `00`。

单链从记录 0 开始，第一步的 value 为 17，next 为 80。`2166136261 XOR 17 = 2166136276`；乘 16777619 再加 80 得 36342609140806924，模 2³² 得 336360716。第二次请求偏移为 80 × 64 = 5120 B。反事实将 next 改为 160，第一步累积值变为 336360796，第二次偏移变为 10240 B。两种情况的其余输入字节完全相同。

## 对原仓实现的绑定

- F-MODEL 沿用 `acceptance/p0/fixtures/small.ini` 及 `src/adapters/workload_reader.cpp` 的输入格式。原生 Stock CLI 不接受 write 的 `after` 字段。R0.3 用明确的 2000000 ps 释放改写或第二页写。预载两页的 CLI 恢复用例显式设 `host.max_resident_fragments=128`；完整/缺失两组的 `host.retained_fragments` 分别为 128、127。原增量恢复对照见 `tests/recovery_data.cpp::prefix`。
- `tests/read_lifecycle.cpp::cache_origin` 绑定冷读及随后的命中。`tests/read_interleavings.cpp::invalidation_case` 与 `late_terminal` 分别对应 F-LATE 的两种门控。单 worker 在 issued 门控处暂停时，针对该 worker 的新动作须在解锁后才能完成。
- F-GPU 和 F-CHAIN 对应 `integrations/real_gpu/tests/gpu_ssd_live.cu::returned_payload` 和 `experiments/gpu_dependent_access/workload.cu::walk`。F-CHAIN 可直接作为后者的命令行输入。F-GPU 将原先每 lane 单个字段扩为四个字段，四次正式内容实验及 GPU 最后使用的验证都属于 R5。

## 实际执行与纠错

以下命令的 cwd 为 `E:\SSD_Access\EventLab-SSD-Access`。

```powershell
python -B validation/ram-r0/fixtures/run.py vectors E:/SSD_Access/experiments/ram-r0-20261126/fixtures/fixture-run-008
python -B validation/ram-r0/fixtures/run.py models E:/SSD_Access/experiments/ram-r0-20261126/fixtures/model-check-005 --payloads E:/SSD_Access/experiments/ram-r0-20261126/fixtures/fixture-007 --cli E:/SSD_Access/experiments/ram-r0-20261126/cpu/build/Release/hbf_eventlab_cli.exe
```

两个入口均返回 0。每个子命令的完整 argv、进程 ID、时间限制、耗时、退出码和输出见对应目录的 `*.command.json` 与 `*.log`。负例为修改一个字节、修改一个 next、将 oracle 的对象参数改为 2 和在 B 条件下读 A，分别以退出 1 拒绝。模型六例均产生终态；Pending 缺片与缺失恢复页片段的预期退出为 2，其余四例为 0。模型 R4 三方矩阵和 RAM/GPU/DUT 运行尚待相应实现。

原始目录 `E:\SSD_Access\experiments\ram-r0-20261126\fixtures` 保留四版夹具及失败运行。首个模型预检命令因误用 `--path` 在参数解析时被拒绝，未启动模型。`model-check-002` 的三例 write 依赖被 `LIMIT-WRITE-001` 拒绝，修订 R0.2 后 `model-check-003` 的两例触发整批 resident 预算上限。R0.3 将 CLI 的整批输入容量绑定到实际所需的 128 个片段，两个 retention 条件均独立保持。R0.4 对照 src/data/ssd_store.cpp 的 transfer 修正了两种短 I/O 的判据：操作系统写入或读取 4096 B 并记录 complete / Ok；随后同一动作记录 injected / 2048 B / ShortIo，使票据进入 BackendError。旧版 R0.3 和原始运行继续保留。修订后全量复跑。每版向量/模型 raw 独立保存。

`coverage.tsv` 把 RAM01–48 逐项绑定到 32 个任务以及相应命令。RAM40 仅在 R6 选择 RAM_OPT 时适用。各命令实现和运行状态见上层 registry。
