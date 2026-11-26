# SSD 生命周期的抽象前后对照

R0 原候选 `ada0d24642afb6703f7097808d19401f0ca1970a` 与 R1 候选 `dcbbcaf0dbc100680e862b7a5e22477348db8291` 均使用 Release Ninja 构建的本仓客户端。外链见证从相应 Git 对象提取头文件，记录两个静态库的 SHA-256，再构建和运行。R0 的独立 F-BYTES 对象 1 的 v17 两页与 v18 第 0 页直接按 4096 B 切片。复核重新打开输入并核对 R0.4 manifest、切片和每一页实际输出。

| 条目 | 调用与可复算记录 |
|---|---|
| RAM07 | `SimulationSession::try_submit` 进入原模型。写的 accepted / program_issued / program_finished 来自 `src/runtime/write_path.cpp`；Pending、Cache、sense 来自 `read_path.cpp` 与 `device_driver.cpp` 对 IModelDataPort 的回调。Read/WriteLifecycle 经 ByteStore 发动作，SsdMedium 调用 DirectFile。新接口无模型选源/提交方法。外链见证记录一个父读因槽满而拒绝、同一到达 Tick 重试成功、两个 64 B 片段的原模型计费和一次成功回调。拒绝前后的 Tick、handoffs、accepted、引用额度及回调数保持一致。 |
| RAM09 | 对临时拒绝、DirectFile 的 Win32 ERROR_LOCK_VIOLATION (33)、合成 ShortIo 与 BackendError、原模型 ProgramFail、MissingRecoveryData 分别采证。真实 OS 读错误在本轮专用文件加锁时发生，解锁后同一页完整回读；票据的终态传播另用原 worker 已触盘之后的 2048 B ShortIo 注入验证。成功模型请求上的载荷故障使两名读者与等待写失败，已有结果保持成功。 |
| RAM10 | 一条真 copy 进入 worker 后暂停，客户同时放下源与目标，被占满的两区均拒绝复用。references.tsv 和 backing.bin.io.tsv 按 session/job/extent/generation 及 Host 单调时钟关联，释放 worker 后提交并完成 InputRetention read 与 NAND write。取回一次后拒绝重复取回，之后两区原 slot 分别升代。 |
| RAM11 | 每次 program-copy 依据原模型 operation/generation/DLU 与整页 mask 关联到实际 Pending read 与 NAND write。冷读后以独立 F-BYTES 重新读取整页 Cache 和 NAND。恢复组包含两次应用写、四次模型 program（其中有恢复尝试）、256 个 received 片段。缺一 retention 片段组的第二写未公开成功。原两通道 parent 用例同时检查了同一父读的六个拆分槽位。 |
| RAM12 | 十个原客户端各在两版本跑一遍。投影保留真实模型回调顺序、Tick、请求、command、DLU、世代、mask、操作号、epoch、Cache 标签、物理页和最低层的来源字段。每个请求单独比较外部结果与消费顺序。实际文件动作按分配世代配对并核对字节；合法快照批处理次数和不同 CPU 操作的墙钟差异留在原件。 |

新旧两侧各有 10 页由分析器重开逐字节复算，另外外链见证核对受控 copy 的整页与拒绝重试的 128 B 消费结果。负例覆盖重复/缺失模型交接、错页/缺片、早复用、仅延通知、缺少真实动作、错误分类与终态遗漏。

原件根目录为 `E:/SSD_Access/experiments/ram-plan/r1/semantic`。两组原客户端及逐进程 argv/exit 在 `before-002/` 与 `after-001/`，外链见证与静态库身份在 `native-build-pre-02/` 和 `native-build-post-01/`。每个 case 的 model/read 事件、物理动作、引用与完整字节来自本轮独立目录。`review-002/compare.command.json` 是最终分析器的真实命令与退出状态，`compare-002/` 保留两侧逐事例的 joins、projection、完整页和负例。首次在受限环境查询卷被拒绝，原 `before-001/` 保留；同一守卫在正常权限下成功。首次仅包含引用的旧库 witness 和首版比对也各有独立记录。
