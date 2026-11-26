# R0 冻结与交接

**GR0 已由独立审查接受，下一任务为 T-R1-01。** 候选为 `ada0d24642afb6703f7097808d19401f0ca1970a`。本次执行独立仓的原实现，在同一台 Windows x64 主机上重建 CPU 与 CUDA 程序。六套 CTest 共发现并实际通过 **769 项**，失败 0，跳过 0。CPU、实盘与 GPU 准入均有本轮读写证据。机器可读的阶段状态、逐项责任和证据位于 [acceptance.json](acceptance.json)。原始数据根目录为 `E:/SSD_Access/experiments/ram-r0-20261126`，文件大小与 SHA-256 可由[证据索引](evidence-index.json)定位。

| 验收 | 状态 | 本轮见证 |
|---|---|---|
| RAM01 来源 | PASS | 对 347 个跟踪文件比对实际字节和 Git blob；锁定 core/data/旧 GPU 客户端及实际编译、链接输入，错误 Git 对象被拒绝。[继承登记](inheritance.md) |
| RAM02 准入 | PASS | Ryzen 7 9800X3D；E: → 分区 5 / 磁盘 0 / Predator SSD GM7 1TB NVMe，逻辑/物理扇区 512/4096 B；RTX 5070 逐字节验证 4 KiB mapped Host 与设备缓冲，可重查无效目录及错误设备的负例。[设备与路径](run-profile.json) |
| RAM03 基线 | PASS | 539 项核心 CPU/SSD（其中 23 项带实盘标签），另 75 项前端 CPU、2 项前端实盘、130 项 GPU、6 项 SSD+GPU、17 项 PTX。六套的发现和执行逐名一致，空匹配退出 8。[六套 JUnit 及哈希](baseline.json) |
| RAM04 责任与取消 | PASS | K01–K16 对应实际 owner/函数。CPU 以结果 Ready 首次可见为发布点；GPU mailbox 以 done_sequence 的 release 为界；显式上传以带 ready event 的句柄发布为界。发布后的取消返回 TooLate，消费或最后使用结束后再回收。新逐请求 API 属 R3/R5。[契约表](contract-mapping.md) |
| RAM05 预算与时间 | PASS | 本轮用例上限、超时及排空边界已绑定。手算 profile 的区域 backing 为 147456 B，另计 staging、快照、结果和审计后为 319488 B。示例的模型接纳至终态为 60 ps，Host 排队和实际动作分别为 50 ns 和 70 ns。实际 RAM 实现的峰值待后续测量。[预算](budgets.json) · [时间定义](clock-schema.json) |
| RAM06 独立夹具 | PASS | R0.4 包含六类夹具，复核 34 份载荷、512 个不同扇区、2048 个 GPU 字段参考、144 个链步骤。六个原模型用例均得到预期终态，篡改字节、next、oracle 输入、回退到 A 的四个负例均被拒绝。48 个验收逐一绑定到 32 个任务。[夹具及手算](fixtures/README.md) · [覆盖表](fixtures/coverage.tsv) |

### 实际命令与回执

执行目录为 `E:/SSD_Access/EventLab-SSD-Access`。下面摘录成功运行中的等价 PowerShell 写法；完整 argv（含失败尝试）、cwd、退出码、环境与时限可在 [命令注册表](command-registry.json) 按套件查找。运行器使用唯一目录；复验时须分配新的 run ID 及输出文件。

```powershell
$raw = 'E:/SSD_Access/experiments/ram-r0-20261126'
$toolsDir = 'C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin'
& "$toolsDir/cmake.exe" --build "$raw/cpu/build" --config Release --parallel 4
& "$toolsDir/ctest.exe" --test-dir "$raw/cpu/build" -C Release --tests-from-file "$raw/cpu/required.txt" --no-tests=error -j 1 --timeout 120 --output-on-failure --output-junit "$raw/cpu/cpu-r0-test-001/cpu.xml"
& "$toolsDir/ctest.exe" --test-dir "$raw/gpu/build-02" -C Release -L '^p6$' --no-tests=error --parallel 1 --timeout 120 --verbose --test-output-size-passed 1048576 --test-output-size-failed 1048576 --output-junit "$raw/gpu/gpu-ssd6.xml"
python -B validation/ram-r0/protocol.py
python -B validation/ram-r0/fixtures/run.py vectors "$raw/fixtures/fixture-run-008"
python -B validation/ram-r0/fixtures/run.py models "$raw/fixtures/model-check-005" --payloads "$raw/fixtures/fixture-007" --cli "$raw/cpu/build/Release/hbf_eventlab_cli.exe"
```

构建绑定 MSVC 19.44.35229.0、CMake/CTest 3.31.6-msvc6、Python 3.12.10、CUDA 13.0.88、驱动 616.56，GPU 架构为 `120-real / compute_120`。CPU 成功构建、GPU 第二次构建的回执及所有测试输出都指向本轮目录。CPU 原生文件动作配对 1913 笔，GPU 构建的前端和实盘套件合计配对 716 笔。Windows 后端使用 NO_BUFFERING、OVERLAPPED 和独占新建文件，两份审计都检验了实际提交与完成。观察到的是主机文件调用完成。

### 保留的失败与继承边界

- 首次 CPU 构建遇到 MSBuild 节点通信重试，首次 GPU 构建遇到 MSVC C1902。两次失败保留日志和终态。在相同源码、名单及额度下重试，构建及随后所有必需用例成功。GPU DLL 取证的首次路径解析失败也保留了单独回执。
- 早期模型夹具使用了 stock CLI 拒绝的 write-after 输入，并且将预载两页所需的 resident 限额设得过低。最终夹具用固定到达 Tick 和 128 个 resident 片段，恢复资格分别保持 128/127。R0.4 同时区分 4096 B 原生成功完成与随后 2048 B 的 ShortIo 注入。预算检查器在复核后补验缺失注册容量、结果容量和排空期限等输入。
- 迁移时归档的核心原生计数为 1953，本轮为 1913。逐场景差异是 20 对 InputRetention 读与 Pending 写。该快照批量取决于收到的片段何时就绪以及前一实际动作何时收回。名称、逻辑结果与每一笔 native action 仍各自核验，R1 应沿用同一核对口径。
- P0–P7/G7、PTX 修复、旧 GPU 依赖访问及选定权重联合实验按来源继承。三项旧 PTX 失败保留原诊断，这三项在本轮 GPU 基线通过。后续使用 RAM 或改动共同生命周期时应重新验证受影响路径。其他开发线保持其各自版本。

### 下一项工作

**T-R1-01** 使用本轮抽象前基线，逐个映射 `ReadLifecycle(SsdStore&, ...)`、`WriteLifecycle` 的区域预留、实际动作与完成交接，确定最小内部接口。以原 SSD flags、逐请求语义、真实 I/O 审计和双完成作为前后对照。R1–R7 在本次交接时均为 NOT_STARTED。

后续 RAM/SSD 双后端执行器、三方模型差分、两后端 GPU、剖析与最终封存命令均登记为 TO_IMPLEMENT；实现后在首次使用前填写新候选、实际硬件参数、配额、argv 与时限。独立审查原始复算在 raw 的 `independent-review-01/`，无需等待新 GPU_RA、EventLab 模型线或平台共同升级。
