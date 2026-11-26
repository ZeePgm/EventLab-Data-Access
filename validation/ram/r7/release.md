# EventLab-SSD-Access 独立 RAM 后端发布报告

**发布状态为READY_FOR_REVIEW；RAM47、RAM48 等待提交后裁决。** 本仓为同一份 Host/Device 模型提供 Host RAM 和物理 SSD 两种字节后端。两者都由原模型选择 Pending、Cache 或 NAND 来源，并在取得对应版本的真实载荷后交付。已有 GPU 客户端可以消费任一后端返回的数据。最终源码 A 为 `c7bcceab54c454053ce7fc883f70bf370e38e2fd`，tree 为 `8f293d14a7a0bdff601d533b477e000f16686561`。报告 B 引用 A，B 的实际提交、包名、大小、SHA-256 和发布后裁决记入仓外复核回执 `experiments/ram-plan/release-review-001/result.json 和 experiments/ram-release-001/result.json`。

## 实现与能力范围

使用者在 Host 数据端口选择 `host-ram` 或 `physical-ssd`。ByteStore 统一预留、版本化 extent、作业、完成和回收。RAM 后端按需分配 4096 B 页，在真实写入或搬运后更新范围有效性。物理 SSD 后端继续在独占新文件上发起对齐的 Windows overlapped、无系统缓冲 I/O。原 Host、Device core、读写生命周期和既有 GPU 客户端均来自本仓冻结树。

模型决定的成功与字节动作成功均就绪后，结果才可公开。已接受的发布前取消会抑制成功交付，真实在途动作持有引用至终态。公开后的取消返回 TooLate；CPU 消费或设备最后使用、ACK/fence 满足后才允许复用。模型 Tick、Host 单调时钟、设备事件分别保留。原生耗时覆盖主机发起并取得完成状态的区间，持久化、断电恢复及盘内介质延迟需要另设实验。[契约](../../ram-r0/contract-mapping.md) · [时钟定义](../../ram-r0/clock-schema.json)

## 阶段与任务台账

下表每行的四组编号依次对应该阶段 `T-Rn-01` 至 `T-Rn-04` 的验收项。逐项来源、run、实际 argv、退出、负例及独立复核见各阶段 acceptance 和外部 manifest。用例数量以源码、run、套件、名称去重。固定范围共 31 项任务、47 个验收，另有条件实施项 T-R6-03 / RAM40。

| 阶段 | 各任务对应的 RAM 验收编号 | 独立结论与复核入口 |
|---|---|---|
| R0 | 01 ／ 02、03 ／ 04、05 ／ 06 | GR0 ACCEPTED。三项依赖各自准入，恢复命令和负例已冻结。[R0](../../ram-r0/acceptance.json) |
| R1 | 07 ／ 08、09 ／ 10、11 ／ 12 | GR1 ACCEPTED。原 SSD 前后使用同一份期望字节与操作合同。[R1](../r1/acceptance.json) |
| R2 | 13、16 ／ 14、15 ／ 17 ／ 18 | GR2 ACCEPTED。真实 RAM、范围、快照、额度与两级排空得到独立验证。[R2](../r2/acceptance.json) |
| R3 | 19、20 ／ 21 ／ 22、23 ／ 24 | GR3 ACCEPTED。两后端选源、迟到、取消、恢复、代次与资源闭合。[R3](../r3/acceptance.json) |
| R4 | 25 ／ 26、27 ／ 28、29 ／ 30 | GR4 ACCEPTED。同 core 的模型、RAM 和 SSD 做逐输入与逐反馈差分。[R4](../r4/acceptance.json) |
| R5 | 31 ／ 32、35 ／ 33、34 ／ 36 | GR5 ACCEPTED。真实 GPU 内容、依赖、核活跃、ACK、失败和自身重放。[R5](../r5/acceptance.json) |
| R6 | 37、38 ／ 39 ／ 40（条件） ／ 41、42 | GR6 ACCEPTED。18 份正式进程独立复算，262 项回归通过。RAM40 为 NOT_SELECTED / NOT_RUN。[R6](../r6/acceptance.json) |
| R7 | 43 ／ 44 ／ 45、46 ／ 47、48 | 干净构建通过全部 773 个具名用例，19 个真实 GPU 进程逐个完成独立模型重放。最终修订仅涉及计时回执与验收。RAM43–46 通过，RAM47、48 按流程等待提交后核验。[R7](acceptance.json) |

### R0 分项准入、基线与继承

| 项 | 状态及可复核事实 |
|---|---|
| RAM01 | PASS。本轮起点 `ada0d24642afb6703f7097808d19401f0ca1970a`。347 个跟踪文件对照 Git blob 和实际文件，记录真实 include/link、旧程序和工具路径。 |
| RAM02 | CPU、SSD、GPU 均 PASS。CPU 为 Ryzen 7 9800X3D，Windows 11 x64；E 盘分区 5、磁盘 0，Predator SSD GM7 1TB NVMe，逻辑扇区 512 B，物理扇区 4096 B。RTX 5070 完成 4096 B mapped Host/device 往返。 |
| RAM03 | CPU、SSD、GPU、PTX 均 PASS。六套实际发现与 JUnit 逐名对照，分别为核心 CPU/SSD 539（其中 23 个带物理 SSD 标签）、前端 CPU 75、前端 SSD 2、GPU 130、SSD+GPU 6、PTX 17。合计 769，失败及跳过为零。 |
| RAM04 | PASS。K01–K16 对应真实代码责任。模型、字节端口、调用方、工作线程及 GPU 消费者分别持有各自阶段的引用。CPU Ready、GPU mailbox 的 done_sequence release 或显式上传的 ready-event 句柄定义了各路径的公开界限。 |
| RAM05 | CPU、SSD、GPU 基线参数均 PASS。R0 工作示例的独立区域预算为 147456 B；计入各类暂存、快照、返回和审计后为 319488 B。后续硬件任务在首次使用前另行冻结实际限额和时钟，不将此设计预算当作实测。 |
| RAM06 | PASS。R0.4 的 F-BYTES、F-MODEL、F-GPU、F-LATE、F-FAIL、F-CHAIN 共 34 个载荷。独立检查包括 512 个 sector、2048 个 GPU 参考字段、144 个链步骤；错误字节、next、oracle 输入和回退 A 均被拒绝。 |

基线工具为 MSVC 19.44.35229.0、CMake/CTest 3.31.6-msvc6、Python 3.12.10。CUDA 13.0.88、驱动 616.56、架构 `120-real / compute_120`，GPU UUID 为 `GPU-1db35d10-e07d-84ba-3646-9c7be020f183`。基线 toolkit 路径为 `D:/HBF-Sim/HBFLab/tools/cuda-13.0.2-m0`。最终候选实际来源、设备及工具版本以 `experiments/ram-plan/r7/hardware-input.json 与 runs/bind-graph-001/command.log` 为准。[R0 环境](../../ram-r0/run-profile.json) · [基线](../../ram-r0/baseline.json)

R0 已绑定的命令为 CMD-SOURCE、CMD-DISCOVER、CMD-CONTRACT、CMD-BUDGET 和 CMD-FIXTURE。可在仓根执行 `python -B validation/ram-r0/protocol.py` 检查约束；实际 fixture/model 运行参数、CTest 名单、负例及全量 argv 见登记。正式新入口在实现后绑定，R1–R5 各阶段 acceptance 指向各自产生数据的命令回执。R6/R7 最终命令索引为 `validation/ram/r6/acceptance.json、validation/ram/r7/acceptance.json`。[R0 命令注册表](../../ram-r0/command-registry.json) · [实际命令示例](../../ram-r0/README.md) · [48 项覆盖表](../../ram-r0/fixtures/coverage.tsv)

P0–P7/G7、旧 PTX 修复、GPU 依赖访问与选定权重联合实验保留原来源和结论。历史 G7 的三条 PTX 失败保留，R0 在本轮 GPU 基线上逐名复验通过。旧联合报告仅核对封存来源，当前工程另验凡受共同端口修改影响的路径。其他 EventLab 或 GPU_RA 开发线按其自身版本演进；本发布依赖本仓冻结源码与这里登记的工具链。[继承逐项表](../../ram-r0/inheritance.md)

## 语义、内容与故障实证

- **R1–R2。** 真实 SSD 在抽象前后独立重开核字节。原生锁冲突与完成后注入的短 I/O 分开取证。RAM 读到两个对象、两个版本的八张完整页，并完成整页搬运和 97 B 跨页读。捕获后覆写、释放调用方缓存仍得到 A；故意借用地址的对照读到 B。32 轮排空回到可解释稳态，最后所有所属 backing 和 staging 归零。
- **R3。** 两后端合法产生 Pending、NAND 和 Cache。旧版本在动作开始前受到引用保护。模型先就绪、载荷先就绪及单侧终态错误分别观察。128 个保留片段允许恢复，127 个且缺指定片段时返回 MissingRecoveryData，此时旧物理页仍可完整读回。RAM22 最终审查覆盖 RAM 真传输窗口和 SSD 原生 overlapped 在途窗口；早期 worker-issued 证据与修复后的真在途证据分别保留。
- **R4。** 36 份有限矩阵进程及两条在线 Host 路径核对同 core 原事件，有限矩阵共有 18390 行模型事件。M 使用模型单独驱动，R/S 各自有真实动作、源版本和字节。在线输入用各自接纳和反馈重放，规范化映射保留来源、版本和 Tick。
- **R5。** 两种后端共 18 份主 GPU 运行和 18 份自身输入模型重放，另有一份 RAM 修复运行及对应重放。A/B 返回内容、1/16 链及 8 步逐项比对，反事实只改第一个 next，次请求从 5120 变为 10240。核内心跳、单槽占用、ACK 和设备最后使用均有证据。RAM34 的旧执行器前置拒绝与新 RAM 真复制 2048 B 后故障分别记录。前端与硬件必要集合 230 个测试均执行，补验范围另列于 R5 台账。

## 成本与条件决定

每格为 3 个独立进程，共 18 份。W-PAGE/W-BULK 从开始注册计至全部请求排空，W-CHAIN 从内核启动计至 Host 观察到运行时空闲。源码、协议、全量进程值和原始动作索引见 [R6 台账](../r6/acceptance.json)。

| 工作负载 | Host RAM 中位数（范围），ms | 物理 SSD 中位数（范围），ms |
|---|---:|---:|
| W-PAGE | 1.244（1.122–1.561） | 8.916（8.781–9.434） |
| W-BULK | 178.645（176.503–181.100） | 1565.807（1561.910–1603.053） |
| W-CHAIN | 11.517（11.229–11.870） | 12.771（12.589–13.552） |

W-BULK 对 1,536 个不同页各写、搬、读一次。两个 6 MiB 区域同时存在，RAM 物化峰值为 12 MiB，共分配和释放 3,072 页。输入捕获和结果返回各复制 6 MiB，单个 4 KiB staging 缓冲服务全部请求，工作页申请为零。实盘做 3,072 次整页读取和 3,072 次整页写入。

W-CHAIN 每次实际 GPU 消费 1,024 B。RAM 原生读 40,448 B，SSD 原生读 524,288 B，另有各 32,768 B 写入。每次在途峰值为 16 个请求、16 个返回槽和 1 个 store job。三份 RAM 的 Host 原生动作并集为 0.5903/0.5874/0.5498 ms，SSD 为 6.4052/7.0337/6.3704 ms。独立的 GPU 请求区间并集依次为 RAM 11.0618/11.3967/11.6615 ms、SSD 12.5392/13.3186/12.3894 ms。返回槽在设备 ACK 后释放；注册和物化的最终释放另有账本。域内重叠取并集。

2026-11-26T17:27:24+08:00 冻结 NONE。RAM 的 W-CHAIN 读取工作页申请 111、113、111 次，同时只占一页。现有区间包含来源选择和调度，无法单独归因分配耗时。W-BULK 的直接整页搬运、写快照和调用方读返回各有用途。保留当前实现，配对轮次为零，未估计优化效应。262 项受影响回归均通过。首次验收器混用时间域的失败保存在 R6 的 measurements-001.json；修正后 17 对相邻样本的同机 QPC 区间均严格不重叠。

真实硬件候选为 `ecc304ab85af91cf738ead45211e73824c115203`。首次独验保留在 R7 的 `runs/hardware-independent-001/`。四个模型重放进程正常退出，但 Windows 上原有计时器的分辨率不足，四条耗时无效。最终修订只涉及回执计时、受影响模型重放入口及验收器。新进程使用相同可执行文件和接纳输入，实测正的高分辨率时间并核对原始输出。逐文件差异和继承依据见 `recovery-001/identity.json`，新裁决见 `independent/hardware-002.json`。

## 从本地 Git bundle 独立构建与复核

发布目录包含 `EventLab-SSD-Access-RAM.bundle`、`result.json`、`commands.jsonl`、`bundle-ram.xml` 和负控收据。B 的实际值取自发布后生成的仓外 result，报告正文只记录 A。以下示例在 Windows x64、有 Git、Visual Studio 2022 C++ Build Tools 和 Python 3.12 的机器执行。将参数换为实际路径并使用新的空工作目录。

```powershell
$release = 'E:/SSD_Access/experiments/ram-release-001'
$fresh = 'E:/SSD_Access/experiments/ram-bundle-recheck-002'
$receipt = Get-Content -Raw (Join-Path $release 'result.json') | ConvertFrom-Json
$bundle = Join-Path $release $receipt.bundle
if ((Get-FileHash -Algorithm SHA256 $bundle).Hash.ToLowerInvariant() -ne $receipt.sha256) { throw 'bundle SHA-256 mismatch' }
git clone --no-local --no-checkout $bundle $fresh
git -C $fresh bundle verify $bundle
git -C $fresh switch --detach $receipt.report
git -C $fresh merge-base --is-ancestor $receipt.source $receipt.report
$tools = Join-Path ${env:ProgramFiles(x86)} 'Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin'
$python = (Get-Command python).Source
$build = Join-Path $fresh 'build/release-check'
& (Join-Path $tools 'cmake.exe') -S $fresh -B $build -G 'Visual Studio 17 2022' -A x64 -DBUILD_TESTING=ON "-DPython3_EXECUTABLE=$python"
& (Join-Path $tools 'cmake.exe') --build $build --config Release --target hbf_ram_r2_resources --parallel 2
& (Join-Path $tools 'ctest.exe') --test-dir $build -C Release -R '^ram_store_bytes$' --no-tests=error --timeout 120 --output-on-failure --output-junit (Join-Path $build 'bundle-ram.xml')
$case = @(Get-ChildItem (Join-Path $build 'ram-tests') -Directory -Filter 'bytes-*')
if ($case.Count -ne 1) { throw 'expected one fresh RAM case' }
& $python -B (Join-Path $fresh 'validation/ram/r7/package_smoke.py') --check-bytes (Join-Path $case[0].FullName 'observed/observed.bin') (Join-Path $case[0].FullName 'fixtures/F-BYTES') (Join-Path $fresh 'validation/ram-r0/fixtures/manifest.json')
```

包内生成器重建冻结输入，脚本随后从公开的 SHAKE256 扇区公式独立重算 32768 B 对象数据、4096 B 搬运结果和 97 B 跨页结果。最终包验证应记录实际 36961 B 及 SHA-256，变更偏移 36881 的副本应被拒绝。发布后 bundle、clone、编译、字节重算与负控的实际 argv、PID 与退出码在发布目录的 commands.jsonl。最终 CPU/实盘/GPU/PTX 全量回归见 `experiments/ram-plan/r7/runs/ctest-001/results.xml`。

## 封存、责任和下一项工作

R0 大 raw 位于 `E:/SSD_Access/experiments/ram-r0-20261126`，R1–R7 各阶段 raw 按 `E:/SSD_Access/experiments/ram-plan/rN/` 保存。R0 证据索引在 Git 内，之后各阶段的逐文件大小与 SHA-256 位于 `E:/SSD_Access/experiments/ram-plan/manifests/rN.json`。本地 bundle 携带仓内源码、协议和验证器；复算全部既有科学证据还需要上述仓外载荷。原失败 run 与补验收据并存。A 的绑定见 R7 的 hardware-input.json 和 inheritance.json。原始科学复算见 science-pre-B/，最终在途取消与资源归零见 cancel-medium/runs/final-001/。运行负责人保管源与载荷，独立复核人签发 release-review-001/result.json。R5 最终哈希不含稍后到达的交接附记，原件另存于 experiments/ram-plan/handoffs/r5-late-001/。[R0 证据索引](../../ram-r0/evidence-index.json)

现有能力覆盖 Host RAM、真实 Windows 文件 SSD、本仓 GPU 客户端及所列规模和负载。SSD 读写调度优化、GDDR、完整 LLM、新 GPU_RA 适配、三仓联合或模型容量外推均须另行立项。出现可定位的 SSD 重复读/就绪队列瓶颈、设备端直接消费版本的研究需求、或成熟新 GPU_RA 客户端需要真实返回服务时，再冻结相应依赖和验收。GR7 后，本线固定任务已交接。源码、工具链、驱动、物理设备、模型契约或工作负载范围改变时，重新冻结依赖并运行受影响的必要项。
