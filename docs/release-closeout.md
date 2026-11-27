# EventLab-SSD-Access 阶段整理与证据处置

2026-11-27。目标仓库为 [ZeePgm/EventLab-SSD-Access](https://github.com/ZeePgm/EventLab-SSD-Access)。本次只整理已验收的共同数据生命周期、SSD/RAM、受控 GPU 消费和实验依据。源码与归档的实验身份见[实验索引](experiments.md)。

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

从 [阶段附件](https://github.com/ZeePgm/EventLab-SSD-Access/releases/tag/eventlab-stage-20261127) 获取科学数据。在一份包含本提交的 checkout 中执行下列命令。校验器先核验整包，解到指定的新目录，再逐文件核验原始 SHA，最后调用原项目的离线检查。适用 Python 3.11 或更高版本。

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
