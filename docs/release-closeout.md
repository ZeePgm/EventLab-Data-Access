# EventLab-SSD-Access 阶段整理与证据处置

2026-11-27。目标仓库为 [ZeePgm/EventLab-SSD-Access](https://github.com/ZeePgm/EventLab-Data-Access)。本次只整理已验收的共同数据生命周期、SSD/RAM、受控 GPU 消费和实验依据。源码与归档的实验身份见[实验索引](experiments.md)。

## 来源及读取方式

起点为干净的实验分支 `experiment/ram-ssd-dependent-waits-001`，提交 `32930eecc6058a96f8059f7439b442655368cc70`。开始时本仓只有一个工作树，忽略和未跟踪文件均为空；origin 的 fetch、push 同为用户指定仓库，远端 main 为 `ada0d24642afb6703f7097808d19401f0ca1970a`，是实验分支的祖先。通过独立的 `release/stage-20261127` 本地分支整理。原测量、原失败和原提交保留各自身份。报告展示的提交与文件 SHA 均按原字节解释。

| 类别 | 实物、用途及获取方式 |
|---|---|
| A · Git | 模型、数据端口、两个后端、受控 GPU 前端，构建配置、测试和实验脚本，R0–R7 阶段裁决，旧 SSD 公开数据、等待实验[原报告及逐请求结果](../evidence/ram-ssd-dependent-waits-001/REPORT.md)。等待报告及其直接链接的文件从原封存逐字复制；其中的绝对路径属于原机回执。 |
| B · 公开科学附件 | `waits-science.zip` 收入 351 个原文件（10,193,293 B），含 12 个 GPU 进程的逐步原始记录、12 份独立模型重放、夹具、首份采集器失败、关联命令和十张参考表。`ram-science.zip` 收入 332 个原文件（13,362,829 B），含 R0 独立夹具、R5/R7 的真实基础及 next 反事实链和逐例模型重放、R6 六份 16 链 W-CHAIN。各包的 SCIENCE-MANIFEST.json 列出相对路径、原来源、长度和 SHA-256。 |
| B · 本机完整封存 | 以下路径以原工作区 `E:/SSD_Access/` 为根。`experiments/ram-plan-release-001.tar.gz` 和同名 receipt 保存 R0–R7 签入载荷与原时间。`experiments/ram-ssd-dependent-waits-001-release/ram-ssd-dependent-waits-001.zip` 保存等待实验全套源码快照和 1,668 个 raw 文件（250,258,406 B）。完整包含现场桌面进程与守卫清单、机器与编译缓存、历史工具链产物；公开附件按科学依赖逐项选取。 |
| B · 补充保全 | `experiments/eventlab-closeout-20261127/ram-evidence/ram-supplement-001.tar.gz` 补足旧包外的 prep、失败、科学复核及本地构建/源码证明。`experiments/eventlab-closeout-20261127/migration-evidence/publish-builds-001.zip` 保存早期迁移的四个构建和相关 JUnit、实际运行日志。留在本地的原件按项目或原归档读取。 |
| C · 已结束的生成物 | 处置对象按完整相对路径逐条登记，构建中的 CMakeCache、Testing 日志、真实临时介质及历史失败均纳入对应归档。恢复验证目录与已归档的原目录分别计量。 |
| D · 保留 | GPU_RA 的工作区、共享模型和 `experiments/v3-ssd-selected-weight-001` 属独立工作树。HBF-EventLab 有未提交工作，历史 SSD raw 和联合实验来源保持原位；`EventLab-migration-backup` 中的 bare 仓和历史 bundle 仍被迁移记录引用。`ram-plan/prep/gpu/src` 拥有独立 Git common-dir 及两个工作树。保留这些源、现场冻结 fixture 与签名原始日志。 |

## 校验和恢复

从 [阶段附件](https://github.com/ZeePgm/EventLab-Data-Access/releases/tag/eventlab-stage-20261127) 获取科学数据。在一份包含本提交的 checkout 中执行下列命令。校验器先核验整包，解到指定的新目录，再逐文件核验原始 SHA，最后调用原项目的离线检查。适用 Python 3.11 或更高版本。

```text
python -B validation/verify_science_archive.py waits-science.zip restored-waits
python -B validation/verify_science_archive.py ram-science.zip restored-ram
python -B evidence/verify.py
```

| 实物 | SHA-256 |
|---|---|
| waits-science.zip | `4e6f2b9eabbce33f390d1bfb7fe1aa1f814aa5beba5af3b9984037dc270c31d3` |
| ram-science.zip | `b81b5bccbfb57697487bbbc58efcca45ef009e51ddfcd8bb6eeb6b39d3e1200f` |
| R0–R7 完整 TAR.GZ | `b9fc73d5ae9303599c342d129e563bae5123cc9be81d6ec3b6191de37ab17b3c` |
| 等待实验完整 ZIP | `02fd8f38372afe724ff37a83798d39c71606e32c1cc7561d1bdb7d087b7c45bb` |
| R0–R7 本地补充包 | `e23c3619bbd715e5b7c28ca89bf514be859d655d7514a487760432aedc1a0259` |
| 迁移构建本地补充包 | `d27e14382d20b67102c93ebcd5d1aadf5aff9dcbdd5e571db790e86f30dc9806` |

等待实验完整包使用 `raw/` 和 `source/` 两个目录。以包内 manifest.json 和报告提交 `32930eec` 运行原生 seal verify 可核对完整现场；使用原生 recompute.py 可重新生成十张表。R0–R7 完整包保留时间信息，按其现有还原入口恢复后可用各阶段原生 seal 对照对应提交。原文中的 E: 路径表示实测文件的原位置。[R7 完整报告](../validation/ram/r7/release.md) · [公开包恢复入口](../validation/verify_science_archive.py)

## 已执行的恢复与清理

GitHub 在 `main` 快进接收成果，阶段附件固定在提交 `f15fe94e40fea4159419be25b55a1fb22d6b2b6b` 的标签 `eventlab-stage-20261127`，Release ID 为 460328989。两份附件均已从公开 GitHub/CDN 匿名取回，其实物长度、SHA、逐文件恢复和科学复算均已通过。RAM 子集重建了 576 步 R5/R7 返回及自身模型投影、768 条 R6 观测；等待子集重建了 12 个独立进程、816 请求、912 动作，并与十张表逐件同哈希。完整工具链、现场进程清单、未公开的失败现场和原编译树通过前述本地封存取得。Git 仓不使用 LFS 或子模块。[RAM 科学附件](https://github.com/ZeePgm/EventLab-Data-Access/releases/download/eventlab-stage-20261127/ram-science.zip) · [等待实验科学附件](https://github.com/ZeePgm/EventLab-Data-Access/releases/download/eventlab-stage-20261127/waits-science.zip)

R0–R7 的完整旧包为 536,446,710 B。本次补充包为 70,731,650 B，其中覆盖此前未纳入旧包的 5,052 个路径。实际在独立目录还原并逐件复读 21,062 文件、2,720,250,433 B，核对 SHA、长度和精确修改时间。R0 原生 fixture 校验覆盖 34 个载荷、512 扇区、2,048 个 GPU word 参考结果及 144 个链步，四类错误输入按预期被拒绝；R1–R7 分别用归档对应报告提交运行原生 seal。等待实验完整 ZIP 54,385,306 B，实体恢复后 1,668 项均通过原生 seal，十表离线复算一致。迁移构建包 62,822,002 B，独立恢复 1,606 个文件，并核回 769 个历史逐名 JUnit 用例、匿名样例和 19 次历史重放。这里的历史结果来自旧 raw。本次实际新增的运行是归档校验、模型最小示例及一项 RAM 测试。

等待实验原 `portable-check-001` 的 383 个文件中，有 3 份还原见证与已有 ZIP 成员的内容不同。用 `portable-evidence/distinct-witness.zip`（56,172 B）和 `witness-index.json` 保全差异，按清单从两个实体还原并核验全部 383 个文件后，才删除旧解压目录。完整本地增量包共新增 **133,609,824 B**；另有两份面向发布的科学附件合计 **2,943,229 B**。本轮新增归档逻辑字节合计 **136,553,053 B**，已存在的两个完整包不计入新增。

### 原有实验目录的空间对账

表中每格为文件数 / 逻辑字节。按磁盘目录在清理后重新枚举；删除按实际消失的文件计算。每个路径、保留归档、原长度和 SHA-256 均可从[逐件处置清单，gzip TSV](release-closeout-files.tsv.gz)核对。该表覆盖所有本轮清理的原有目录；本轮为恢复产生的临时副本另计。

| 目录，相对原工作区根 | 初始 | 已删除 | 保留 |
|---|---:|---:|---:|
| `experiments/ram-plan` | 17,811 / 2,395,177,892 | 1,992 / 1,087,609,707 | 15,819 / 1,307,568,185 |
| `experiments/ram-r0-20261126` | 2,462 / 292,701,472 | 238 / 116,724,574 | 2,224 / 175,976,898 |
| `experiments/ram-release-001` | 763 / 32,125,319 | 607 / 25,334,237 | 156 / 6,791,082 |
| `experiments/ram-ssd-dependent-waits-001` | 1,668 / 250,258,406 | 147 / 94,626,750 | 1,521 / 155,631,656 |
| `experiments/ram-ssd-dependent-waits-001-release` | 395 / 66,374,028 | 383 / 11,645,910 | 12 / 54,728,118 |
| `EventLab-publish-validation` | 3,386 / 328,315,778 | 1,565 / 291,767,129 | 1,821 / 36,548,649 |
| **合计** | **26,485 / 3,364,952,895** | **4,932 / 1,627,708,307** | **21,553 / 1,737,244,588** |

- 16 个准备构建或干净的 release-smoke 副本共 1,454 文件、376,806,543 B。保留 GPU 准备仓的独立 Git 历史、两个关联工作树、R0 独立夹具、R6 正式 W-CHAIN 和重放程序、release-smoke 的实测字节。
- 早期迁移的 `gpu-native`、`cpu-build`、`anonymous-example-build` 和 `gpu-build` 共 1,565 文件、291,767,129 B。四个 CMakeCache 和六份 Testing 日志已在迁移归档中恢复核验；对应原路径与原始 JUnit 可通过该包还原。
- R0–R7 与等待实验的 1,495 个 .obj 和 35 个 .res 共 947,488,725 B。逐件核对原包、恢复件和删除前的原件。运行入口依赖的 EXE、库、Ninja 图、MSBuild 跟踪日志、具名中间文件、原始观测与失败回执均留在原位。**现在原始签名目录为部分在线状态。完整 seal 须针对完整恢复树运行。** 清理后再次逐件检查 16,122 个在线签名成员、1,497,659,417 B；缺项恰为清单中的 1,530 个冷存文件。
- 原来已解压的等待实验复验副本另有 383 文件、11,645,910 B。上述四类合计即表中原有删除量。没有文件移动到回收站。

E: 初次盘点可用 **272,449,638,400 B**。实际删除原有文件的区间，卷从 **268,861,595,648 B** 增至 **270,499,831,808 B**；当时另有恢复临时树占盘。本次回收八个主要恢复临时树共 27,058 文件、3,339,150,881 B。完成该步并核对在线成员时，E: 可用 **273,885,474,816 B**，相对初盘增加 **1,435,836,416 B**。这是指定时间点的卷级净变化，含归档、收据、Git 写入、文件系统分配和其他进程活动。C: 的 README 验证另外清理了本次新建的 1,002 个临时文件、53,545,114 B，不计入 E: 或原有文件收益。

### 保留项、路径及复核入口

- D 类继续原位保留的迁移备份是 447 文件、260,862,541 B，其中有独立 bare 仓、原始迁移 bundle 及恢复见证。HBF-EventLab 的旧 SSD 实验原目录为 603 文件、13,835,771 B，所在工作树有未提交内容。选定权重联合实验的报告目录 53 文件、961,163 B，证据索引目录 24 文件、844,039 B，仍归独立 GPU_RA 工作树管理。本次未更改这些目录、共享模型、历史仓库或原远端配置。[既有继承边界](../validation/ram-r0/inheritance.md)
- 旧 SSD 引用的 `HBF-EventLab/artifacts/experiments/gpu-dependent-access/20261123-fixed/{report.md,parent_waits.tsv}` 在 [继承报告](../evidence/ram-ssd-dependent-waits-001/inherited/old-ssd/report.md) 所在目录另有原件。早期 P7 完整审查和专属补丁仍依旧报告的 HBF-EventLab 源树解释。历史摘要保留当时措辞；当前正式结论见[新实验报告](../evidence/ram-ssd-dependent-waits-001/REPORT.md)。
- 本机处置工作目录为 `experiments/eventlab-closeout-20261127/`。完整恢复使用 `ram-evidence/RESTORE.md` 及相邻的 `restore-all.py`。独立验收在 `ram-evidence/native-verify-001/result.json`、`waits-restored.json` 和 `migration-evidence/acceptance-001.json`。等待实验原观测可直接读取；完整包解开后，用本 Git checkout 的 `validation/ram/seal.py verify <解包目录>/raw <解包目录>/manifest.json --report 32930eec --report-path experiments/ram_ssd_dependent_waits/acceptance.json` 验完整性。运行 smoke 支持资料见 `doc-smoke/README.md`。
- 实际删除回执在 `operations/retired-originals-002.jsonl` 及 `operations/retired-scratch-001.jsonl`。原路径经解析、确认在所登记目录内，检查了重解析点、进程占用，删除前独占打开并核对大小、SHA。首次清理预检在 Windows 父目录类型检查处主动退出，未执行删除；修正类型检查后采用同一份已核准清单。旧归档补充恢复曾遇 Windows 长路径错误，改用扩展路径后全量复核。文档烟测的 MSBuild 长路径失败与缩短路径后的成功均保留。
- README 的三个模型请求和 `ram_store_bytes` 已从源码重新构建运行，36,961 B 返回值经独立核对。早期公开表也重新执行 `python -B evidence/verify.py`。GitHub 发布、匿名下载和复算的原始回执在 `release-transfer-001/`；对远端最终 main 的独立检出回执保存在 `operations/final-remote.json`。阶段标签固定于科学附件发布时的提交，后续整理提交补充处置记录。
