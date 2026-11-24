# 写入、选源、恢复与回收

一次 4 KiB 写入跨过好几个状态。即使调用方的输入已被捕获、模型已收齐片段、介质 program 已成功，SSD 上的整页副本仍可能在途。排查读到旧内容或收到背压时，第一步是确定请求到了哪个状态，以及谁还持有它使用的版本。[写票据接口](../include/hbf_eventlab/data/write_lifecycle.hpp)

## 一页数据怎样提交

1. **捕获输入。** CPU 调用 `WriteLifecycle::try_capture` 可以取得持有输入的 `ByteSlice`，也可以用 `try_submit_page` 提交整页。片段携带父请求、页内数据引用和请求内偏移。`DataToken` 是模型的符号内容。返回给用户的字节来自独立捕获的输入。整批准入所需的区段、作业资源和票据在模型登记前预留。[输入 API](../include/hbf_eventlab/data/write_lifecycle.hpp) · [绑定类型](../include/hbf_eventlab/interfaces/data_binding.hpp)
2. **模型收片，后端组页。** 通道内的一页称为 DLU（4 KiB），由 64 个 64 B 片段组成。`WriteAssembly::accept` 管理这一代 DLU 的 received 位图。数据端口记录接受事件，在物理输入就绪后按掩码从 InputRetention 保存到 Pending。`ready_mask` 只在相应数据动作成功后前进。比如第 7 位已经 received 而尚未 ready，说明模型已经收片，相应真实字节仍待物化。[模型组装](../src/runtime/write_assembly.cpp) · [物理组装与就绪位图](../src/data/write_lifecycle.cpp)
3. **发射 program，固定实际版本。** 模型在块内写序和 Bank 允许时发射 program。数据层关联该次操作、擦除代次和 Pending 版本，并等待同一代数据确实就绪，再将整页复制到 Nand 区。模型 program 结果与 SSD 作业结果分别保留。[模型发射与完成](../src/runtime/write_path.cpp) · [页副本和票据](../src/data/write_lifecycle.cpp)
4. **返回写票据。** 模型请求已成功但物理数据未完成时，可以观察到 `AwaitPayload`。只有请求关联的模型结果和数据都成功，调用方才可通过 `take(id)` 取得 `Committed`。取走票据、Host 的恢复保留和旧版本的最后一个物理引用都有各自的结束条件。[票据状态](../include/hbf_eventlab/data/write_lifecycle.hpp) · [提交用例](../tests/write_lifecycle.cpp)

## 读必须固定哪一代

| 模型选中的来源 | 选源时要保留的信息 | 物理数据怎样取得 |
|---|---|---|
| Pending 转发 | 通道内 DLU、组装 generation、64 B 槽位 | 取得这一代 Pending 的版本引用，等待相应片段就绪，从固定区段取字节。随后同页发生另一代写入，旧引用仍有效。 |
| Cache 命中 | Bank、Cache 槽、填充 generation 和目标偏移 | 固定该版 Cache，即使替换已经开始，也按最初固定的版本取字节。在命中路径可观察到 Cache 区的文件读。 |
| NAND sense | 模型发射的读操作、物理页、erase epoch 和该页的已写状态 | 固定模型在该次 sense 观察到的 NAND 版本。有效页的整页读可产生 Cache 填充。如果目标是擦除态的未写页，仍按实际选源执行文件动作，模型错误决定外部结果状态。 |

选源固定发生在对应的正式模型交接点。之后即使实际 I/O 延迟到来，也只从已持有的版本读取。数据层按 `request_offset` 聚合父请求结果。一个片段就绪、模型 Egress 交接、Host 收到响应和调用方可消费结果，是不同的事件。[选源端口](../include/hbf_eventlab/interfaces/model_data.hpp) · [模型读路径](../src/runtime/read_path.cpp) · [固定来源和聚合实现](../src/data/read_lifecycle.cpp)

单个 CPU 消费者可以在完成后调用 `peek(id)` 检查状态和字节，再调用一次 `consume(id)`。异步传输使用 `try_claim(id)` 独占结果，发布后需显式消费。这样，后一条请求不能在前一条 GPU 传输仍使用数据时复用该结果槽。[结果所有权](../include/hbf_eventlab/data/read_lifecycle.hpp)

## 文件动作、恢复与资源上限

`SsdStore` 在一个新建的独占文件内划分 InputRetention、Pending、Nand、Cache 和 Temporary 区域。每次分配获得区段、槽位和分配代次。一个 `SsdExtent` 引用固定其分配，作业、读取者或已发布结果仍持有引用时，该分配继续受保护。Windows 的 `DirectFile` 检查偏移、缓冲地址和传输长度是否满足卷与句柄的对齐约束，再以无缓冲 I/O 实际读写文件。[区域与资源 API](../include/hbf_eventlab/data/ssd_store.hpp) · [原生文件实现](../src/data/direct_file.cpp)

| 遇到的情况 | 观察点和处理结果 |
|---|---|
| 资源已满 | 作业槽、对齐缓冲、工作页和外部结果各有上限。`Backpressured` 表示资源归还后可按相同输入重试。`TooLarge` 表示请求超过该配置可接纳的范围。用 `usage()` 和 `peak()` 分别查当前占用和高水位，另查 outstanding jobs 了解真正排队或已发射的作业。[准入与预留](../src/data/write_lifecycle.cpp) · [压力用例](../tests/pressure_stress.cpp) |
| 模型决定失败或重放 | Host 在恢复保留区查找允许重放的片段和原字节绑定，按模型恢复规则再提交。两页一共 128 个片段的案例中，保留 127 个会得到 `MissingRecoveryData`，128 个都保留时才能完整重放。SSD 上的旧字节和 Host 中的恢复资格分别管理。[恢复状态机](../src/host/recovery_manager.cpp) · [保留表](../src/host/retention_store.cpp) · [边界用例](../tests/recovery_data.cpp) |
| 短读、短写或系统错误 | worker 返回期望字节数、实际字节数和 I/O 状态，数据层可将票据置为 `BackendError`。模型失败通过 `ModelError` 表示。两种结果说明不同的失败位置。[作业完成](../src/data/ssd_store.cpp) · [读状态](../include/hbf_eventlab/data/read_lifecycle.hpp) |
| 擦除、取消与迟到 I/O | 擦除使新查找使用新的 epoch。取消可以先终止外部请求，已发射的作业仍持有其区段和缓冲，实际作业收尾后才归还。迟到读用例在 worker 接手后、实际文件动作之前暂停，改变版本或取消后才释放门控。[交错测试](../tests/read_interleavings.cpp) · [受控执行器](../include/hbf_eventlab/data/ssd_store.hpp) |

检查单次运行时，先在读审计中按父请求和偏移找到固定来源及其作业，再在 I/O 审计中按 session、job、action 和 extent 配对 `submit` 与 `complete`。例如一个快照作业可能既读 InputRetention 又写 Pending，仅用 job 号会把两个动作混在一起。现有恢复用例的验证范围是进程内模型恢复与真实字节的一致性。[SSD 审计记录](../src/data/ssd_store.cpp) · [模型与文件的核对用例](../tests/read_lifecycle.cpp)
