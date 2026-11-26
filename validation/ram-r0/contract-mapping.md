# R0 的所有权与可执行边界

冻结对象为本仓 `ada0d24`。一个 session owner 串行处理模型交接、请求状态与对外发布。后端 worker 完成字节动作，消费者持有结果。R1 抽取的接口位于这两方之间。下表中的新增判据是后续实现的验收目标。

| 契约 | 候选上的观察点与责任 | 后续应能判定的结果 |
|---|---|---|
| K01 合法性与选源 | `src/runtime/read_path.cpp`、`write_assembly.cpp`、`write_path.cpp` 作出决定，`IModelDataPort` 通知 `ReadLifecycle::{pending_read,cache_read,sense_read}` | 相同的可见模型输入下保留决定、版本与 Tick |
| K02 捕获 | 调用者拥有输入至 `WriteLifecycle::{try_capture,capture_pages}` 成功；`ByteSlice` 持有快照；`accepted` 按 received 边界绑定，`ready_mask` 随物理成功推进 | 捕获后改写原输入，逐字节重读旧快照 |
| K03 迟到来源 | `pin_pending/pin_nand`、CacheFill generation 和读 child 的版本引用；`SsdStore::pause_after_issue/wait_issued` | 任务放行后仍从已固定代次取字节，记录 action begin |
| K04 双完成 | `ReadLifecycle::Impl::settle`、`WriteLifecycle::Impl::settle` 与 `global_finished` 汇合模型终态及全部载荷；`program_finished` 接受单次 program 结果 | `AwaitPayload` 等待，真实短 I/O 归 BackendError，逻辑终态失败归 ModelError，可恢复 ProgramFail 继续 |
| K05 三类引用 | `SsdExtent` 与已发 `Job::source/destination`，读 child/result，`ReadResultClaim`、GPU delivery slot 各有最后持有人 | 版本、已发 job 和已发布结果可分别存活；最后一个引用退出后才允许复用 |
| K06 原子接纳 | `ReadLifecycle::reserve_batch`、`WriteLifecycle::reserve_with_reads` 和 `SimulationSession::try_submit` 先准备票据、lane、scratch、region，再合并到 owner | TooLarge 永久拒绝，Backpressured 可重试，拒绝后检查模型登记数、账本与 usage |
| K07 恢复资格 | `WriteRetentionStore::pin_prefix/find`、`src/host/recovery_manager.cpp` 决定前缀和 replay；数据层随被保留的 FragmentBinding 取旧输入 | 两页 128 段与缺一段分别恢复和 MissingRecoveryData；旧 SSD 页仍存在时也检查 |
| K08 身份 | session、`ExtentId::{slot,generation}`、`PendingKey`、`CacheFill`、NAND erase epoch、`SsdJob`、GPU `AsyncPayloadKey` | 各身份在所属 session/槽核验；旧完成、异会话引用、重复 ACK 单列 |
| K09 计费 | `GlobalRequestSplitter`、Host 接纳、`IModelDataPort::accepted`、`program_issued`、backend job/action | 规范键 (session,parent,subtransaction,logical_attempt)；相同键只计一次成功接纳，refusal、拆分、模型恢复、read/write/copy 各记原始记录 |
| K10 取消与最后使用 | `ReadLifecycle::{abort,publish,consume}`、`SsdStore::{cancel,abandon,try_take}`、`AsyncRuntime::Impl::{publish,poll_ack,reclaim}`、`SsdGpuTransfers::try_upload` | 见下面的可见性边界。现有 session abort、job cancel 和新请求级 cancel 具有各自范围 |
| K11 两级排空 | `ReadLifecycle/WriteLifecycle::drain_io`、`consume/take`、`SsdStore::{usage,close}`、CUDA event | 按 budgets.json 对照 request-drain 的保留项；unregister/close 后所属作业/引用/backing 归零，未知终态隔离 |
| K12 时钟 | 模型 Tick、SSD audit steady_clock、CUDA event/globaltimer、Host publish/ACK | 使用 clock-schema.json 中的同域端点和因果键 |
| K13 差分 | `SimulationSession` + `IModelDataPort` 为驱动边界；`experiments/gpu_dependent_access/replay.cpp` 是已有专项重放入口 | R4 的 M/R/S 独立输入、反馈、模型投影全序和实际动作偏序需分别验证 |
| K14 独立字节 | fixture 生成器输入为 object/version/page/offset、整数链初值；冻结输入及逐步 expected | 按切片、字段与计算检查，禁止以返回槽、镜像、extent 或 DUT 选源生成答案 |
| K15 GPU 实际消费 | `async_runtime.cu` 填充 mapped slot 后 release；`async_device.cuh` 获取返回内容并 ACK。传输路径为 `ssd_transfer.cu` | 仅所选后端字节能产生 B 的下一地址和累积量，错误阻止发布，最后使用有 ACK/fence |
| K16 回溯 | source-manifest 的 Git blob/文件哈希、每次冻结、命令/退出码、CTest 逐名报告及验收表 | 冻结旧失败和适用条件，新 run 留下独立身份，原件保持可复核 |

## 取消的判定

| 消费入口 | 成功发布的唯一判定 | 发布后的所有权 |
|---|---|---|
| CPU 非独占 peek/consume | owner 在 `Impl::settle` 将成功置 Ready，此时同一 owner 上的 `peek(id)` 即可返回稳定字节。以首次可见为界，实际调用 peek 可以更晚 | 返回 TooLate，保留至 consume；写端以 Committed 可由 take 取得为界 |
| GPU mailbox | owner 在填好字节、returned key 与 completion 后执行 `release(m.done_sequence,state.ticket)`。早先的 slot grant、source claim、Host ready 都在该边界之前 | 核对 key 的 consumed ACK 或证明最后设备使用已结束的 fence 后 reclaim |
| GPU 显式上传 | 独占路由中 `try_upload` 装好 H2D ready event、令 consumer stream 等待，`reads.publish(*claim)` 后将句柄交还调用者；owner 串行保证中途不可插入 cancel | 等该 consumer stream 上的最后使用事件完成后 `reads.consume(*claim)` 并归还槽 |

每次接纳绑定一个对外消费路由。CPU 可访问同一结果的场合以最早对外可见的边界为准。新请求级取消须在 owner 上与发布竞争一次，记录序号与 Accepted/TooLate；已接受取消成为该请求终态并禁止随后成功，原生动作仍持引用至完成。重复、跨代或迟到完成不覆盖终态。候选只提供现有 abort、claim 和底层 job 操作，R3/R5 补齐请求级 API 与竞争见证。

## 支持集

R0 协议入口接受版本 1、Host 载荷和 physical-ssd 路由。参数写入错误、Device 位置、未知后端和未实现的 host-ram 路由均在提交前拒绝。`protocol.py` 执行这些准入负例。Host 上的 pinned/mapped 交付属于 GPU 消费路径。此表仅约束本仓实验入口。产品内 RAM 后端、两后端 GPU、三方模型差分和新证据 verifier 的执行状态分别由后续阶段证明。
