# 在 Linux 上复现 CUDA 13.2 验收

2026 年 11 月 30 日，Ubuntu 24.04.5 LTS 上的 RTX 6000 Ada（计算能力 8.9）运行了 EventLab 后端和 CUDA 前端。参考环境为 G++ 13.3、GNU Make、CMake/CTest 3.28.3、Python 3.12.3、CUDA Toolkit 13.2.86、NVIDIA 驱动 595.99.02，测试文件位于本地 NVMe 的 ext4 分区。

此次运行使用公开提交 `82643e9a613c42f540e15602998d2db878cb2fe0` 和一份单独保存的五文件补丁。原提交的前端首轮有 4 项失败。适配补丁让 PTX 解析器接受 CUDA 13.2 生成的 PTX 版本，并为超额订阅测试中的大量等待读者设置有界的请求时限。最终后端 546/546 项、前端 230/230 项通过。前端中有 136 项带 `gpu` 标签，其中 6 项同时带 `physical_ssd` 标签。[复现材料](../../validation/linux-cuda-13.2-repro.zip)

## 1. 在目标 SSD 上准备固定源码

从含复现材料的仓库根目录打开 Bash。如果手头是单独克隆的公开基线，先把随本指南提供的压缩包保存为仓库内的 `validation/linux-cuda-13.2-repro.zip`。以下命令使用当前账户可写的 ext4 目录。四链实验会把 SSD 后端文件写入工作树的 `out/linux-gpu/`，因此这里将**工作树也建在待测 SSD 上**。若使用其他挂载点，先修改 `ssd`。

```bash
set -e
repo=$(pwd -P)
ssd="$HOME/eventlab-ssd"
mkdir -p "$ssd"
findmnt -T "$ssd"
lsblk -o NAME,TYPE,ROTA,MOUNTPOINTS
run=$(mktemp -d "$ssd/eventlab-cuda-XXXXXX")
git worktree add --detach "$run/src" 82643e9a613c42f540e15602998d2db878cb2fe0
python3 -m zipfile -e "$repo/validation/linux-cuda-13.2-repro.zip" "$run/inputs"
(cd "$run/inputs" && sha256sum -c SHA256SUMS)
cd "$run/src"
git apply --check "$run/inputs/linux-cuda-13.2.patch"
git -c core.whitespace=cr-at-eol apply "$run/inputs/linux-cuda-13.2.patch"
```

补丁的 SHA-256 为 `0e02c16070f0bccbb44f519fd5ac9fb7fc61d6bfcd2b76c2a82975c1d46db9bd`。`ctest-cases.tsv` 由原始 JUnit 逐项提取，列出测试名、标签、是否属于 36 项共同验收，以及前端在适配前后的结果。原始补丁、四链运行脚本和 `pair-reference.json` 按原字节收录。

以下命令接续使用**同一 Bash 会话**。将 CUDA Toolkit 的 `bin` 目录加入 `PATH`，核对 `nvcc` 报告 13.2、`nvidia-smi` 列出目标设备。参考环境用 `89` 编译 GPU 代码，用 `compute_89` 生成嵌入的 PTX。

```bash
export PATH="/usr/local/cuda-13.2/bin:$PATH"
nvcc --version
nvidia-smi --query-gpu=name,compute_cap,driver_version --format=csv
mkdir -p "$run/ssd-cpu" "$run/ssd-gpu" out/linux-cpu out/linux-gpu
```

## 2. 构建并运行两组 CTest

从仓库根工程构建 CPU、RAM 和 SSD 后端。启用 Python 实验测试，并指定 SSD 目录，以注册实盘用例。

```bash
cmake -S . -B build/linux-cpu -G "Unix Makefiles" \
  -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON -DHBF_EVENTLAB_EXPERIMENT_TESTS=ON \
  "-DPython3_EXECUTABLE=$(command -v python3)" "-DHBF_EVENTLAB_SSD_ACCEPTANCE_ROOT=$run/ssd-cpu"
cmake --build build/linux-cpu --parallel 4
ctest --test-dir build/linux-cpu -C Release --no-tests=error --output-on-failure \
  --output-junit "$PWD/out/linux-cpu/junit.xml"
```

从 `integrations/real_gpu` 单独配置 CUDA 前端。`HBFLAB_BACKEND_TESTS=OFF` 使这一组只统计前端用例，前端仍链接实际后端库。

```bash
cmake -S integrations/real_gpu -B build/linux-gpu -G "Unix Makefiles" \
  -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON -DHBFLAB_ENABLE_CUDA=ON -DHBFLAB_BACKEND_TESTS=OFF \
  "-DCMAKE_CUDA_COMPILER=$(command -v nvcc)" -DCMAKE_CUDA_ARCHITECTURES=89 -DHBFLAB_PTX_ARCHITECTURE=compute_89 \
  "-DPython3_EXECUTABLE=$(command -v python3)" "-DHBF_EVENTLAB_SSD_ACCEPTANCE_ROOT=$run/ssd-gpu"
cmake --build build/linux-gpu --parallel 4
ctest --test-dir build/linux-gpu -C Release --no-tests=error --output-on-failure \
  --output-junit "$PWD/out/linux-gpu/junit.xml"
```

固定版本的预期结果为两组共 776 个不同的测试名，全部通过，零跳过。后端的 546 项中已有全部 36 项共同验收。复跑时按测试名和状态对照 `ctest-cases.tsv`。下表的哈希标识历史 JUnit 原件，每次新运行都会记录新的耗时和时间戳。

| 历史 JUnit | 通过 / 总数 | 原件 SHA-256 |
|---|---:|---|
| 后端 | 546 / 546 | `115849618d132311c77badbafa356a82613657b40461bfb12ce7adae6c7a6c25` |
| CUDA 前端 | 230 / 230 | `ed337617b44ebaac683032dad25f52d57a0d992404ee09bbe090c4befa67bd6b` |

## 3. 用两种后端运行同一份四链输入

单独构建依赖读取和模型重放程序。把随附的原始运行脚本放在 `out/linux-gpu/`，它会相对该位置定位源码和二进制文件，并为每轮新建 `pair-*` 目录。

```bash
cmake --build build/linux-gpu --parallel 4 --target hbflab_gpu_dependent_access hbflab_dependent_replay
cp "$run/inputs/run-pair.py" out/linux-gpu/run-pair.py
python3 -B out/linux-gpu/run-pair.py
```

脚本分别选用 `host-ram` 和 `physical-ssd`。两次都使用同一份 32 KiB 输入、4 条链、每链 8 步、零额外发布延迟。程序在 GPU 上读取 `next` 和 `value`，脚本用独立 CPU 参考逐步核对地址、值、累积值及链的终点，再按各次实际输入重放模型。[GPU 工作负载](../../experiments/gpu_dependent_access/workload.cu) · [逐步比对](../../experiments/gpu_dependent_access/analyze.py) · [模型重放](../../experiments/gpu_dependent_access/replay.cpp)

首行输出是本轮目录。打开其中的 `verified.json`，与材料包中的 `pair-reference.json` 对照。历史运行中两个后端各提交、完成、确认消费 32 次，32/32 步的设备观测及 32/32 次模型重放均匹配。SSD 的 I/O 日志配对到 90 次原生传输的提交与完成。另从选源日志可见 18 次 NAND 区读取、14 次 Cache 区读取和 18 次 Cache 填充写。复跑时可用字节、确认数、重放结果及实盘审计判断是否通过，耗时随机器和调度而变。
