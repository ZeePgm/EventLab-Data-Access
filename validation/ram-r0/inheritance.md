# 旧证据及受影响的回归

实际候选提交为 `ada0d24642afb6703f7097808d19401f0ca1970a`，tree 为 `357878b02c3dfd2b755b39f004f41c79f8192084`。首次检查 main 与 origin/main 同步且工作树干净。仓内 core、Host、数据层、客户端和 CMake 输入来自同一棵树。冻结器用 Git blob 及 SHA-256 对照全部 347 个跟踪文件，核对时新增的未跟踪目录为本次验收包。工作区、仓库及使用的子目录没有适用的 AGENTS.md。本次按本仓 README、validation/README、数据与 GPU 文档及 ssd_volume.ps1 执行。

原 core 的 `c8f06ff2` 在同级 HBF-EventLab 中可查；迁移快照 `1fd138d0` 和旧前端 `41b9f736` 的对象分别在本地 restore-check.git 和 GPU_RA.git 备份可查。这三处仅用于溯源。原件清单位于 raw 的 `source-01/inheritance.json`，逐路径给出实际读取结果。

| 历史证据 | 本次检查的边界 | 修改后需重新证明 |
|---|---|---|
| P0 | 原归档 manifest、原模型/夹具来源与测试登记。逐阶段 manifest 的哈希和本机载荷类型数量已登记 | 候选、构建配置、fixture 和硬件准入 |
| P1 | 不可变输入、代次、受控动作、租约及批量预留 | capture、资源原子性、worker 和最后引用 |
| P2 | 实盘文件、区域、对齐、故障和配额 | SSD 适配前后旗标、偏移/长度、短 I/O 与 drain |
| P3 | 写入、received、Pending 和整页 program 双完成 | 输入快照、成功汇合、操作身份和模型计费 |
| P4 | 原模型读选源、egress 和父请求聚合 | 三来源版本保护、Cache 填充、迟到动作和外部结果 |
| P5 | retention 前缀、恢复/取消/压力及两级回收 | 故障分类、双完成、遗留作业/引用、请求与会话排空 |
| P6 | 原 SSD+GPU 的捕获、返回、活跃 kernel、ACK、票据和到达 | 两后端 B 内容、依赖的下一地址、发布/取消竞争与最后使用 |
| P7/G7 | 原 G7 独立接受，5 个正式门槛；当时 GPU 回归 127/130。其 gate/manifest、原生汇总与后续修复资料已核哈希 | 候选回归和新 RAM 验收；原门槛只证明原范围 |
| PTX 修复 | G7 的 `lab_framework_ptx_compare`、`lab_framework_ptx_precedence`、`lab_framework_ptx_missing` 各自在第 16 行报参数必须是唯一标量。历史修复处理 CUDA 的 `.ptr .align` 参数。三项保留原 FAIL，在 R0 GPU 必需名单中再跑 | 相同三项及原 GPU / PTX 套件 |
| GPU 依赖访问 | 旧修复前重放有 13/2360 不匹配；修复后 2360/2360。发布证据的 14 个哈希、21 个配对、7 个等待窗口、16 个反事实/参考步骤重新核对；provenance 指向的 169 个归档文件逐一核哈希 | 两后端真实返回、release/ACK、依赖图和各自的重放；旧测时仅属原配置 |
| 独立仓迁移 | 取回 6 份原始 JUnit，对照 validation/migration.json 的哈希和 cases.tsv 的逐名名单，原来已经退出的 `experiment_qwen_audit_unit` 见 migration.json | 以当前实际发现、JUnit、原生 I/O 作为本次基线 |
| 选定权重联合实验 | 原报告 j6-committed-verification-001 记录旧科学候选、验证提交、23 份旧封存及其结论。本次核对该最终验证运行 manifest 及其列出的 58 个实际载荷，未重做联合实验或复算其全部旧运行 | 新 RAM 工程、模型迁移、新 GPU_RA、完整 LLM 和性能外推均另行验收 |

原 G7 与修复后的结果分别保留。迁移基线用例按套件比较；旧前端集合和核心集合有重叠，不跨版本相加。本线的实际编译输入始终取本仓，升级其他开发线不构成 R1 的先决条件。
