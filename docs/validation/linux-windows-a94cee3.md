# Windows 与 Linux 的 CPU、RAM 和 SSD 验收

2026 年 11 月 28 日，Windows 11 和 Ubuntu 26.04.1 LTS 均从干净提交 `a94cee37c08a75f6270acd4998969c6964ec69a9` 构建 Release 版本。两端注册并执行了相同的 36 个用例，各通过 36 项，失败和跳过均为 0。本轮覆盖 CPU 模型、RAM 与 SSD 文件后端及其共享生命周期。

| 环境 | Windows | Linux |
|---|---|---|
| C++ 工具链 | MSVC 19.44.35229 | G++ 15.2.0 |
| CMake | 3.31.6-msvc6 | 4.2.3 |
| 实验存储 | 本机 NVMe SSD，NTFS | 云服务器系统盘，ext4 |
| CTest 总耗时 | 3.69 秒 | 3.37 秒 |

## 可直接比对的结果

- **CPU 模型**　`host_cli_normal` 均处理 11,790 个事件，在 Tick 1,753,065 完成。三个全局请求均成功。
- **RAM 读回**　`ram_store_bytes` 均读回 36,961 B，与冻结夹具逐字节匹配。两端原始读回文件的 SHA-256 均为 `178b64480334b3f44f63963d62ce30f34db63dda2e74bbb38d252b62ae97bbba`，资源台账的 567 个事件及各公共计数也一致。
- **SSD 文件读回**　`data_lifecycle_ssd_round_trip` 写入五个区域，关闭后以只读方式重新打开并校验每个区域。两端最终 20,480 B 文件的 SHA-256 均为 `31f9c47b8d555fb648f107de629383c0a55dc795d373963569549c25c2b8a64d`。
- **模型轨迹**　读聚合和写接纳用例各验证四组冻结输入。每项对应的八份规范化轨迹在两端有相同的事件数、退出码和 SHA-256。
- **取消与资源采样**　对六个取消时点，两端 15 份 RAM 字节记录和 14 份共有的 SSD 返回文件分别相符。Windows 在提交后观察 overlapped I/O 的事件状态，Linux 在同步 `pread` 返回后、工作线程发布前检查数据。内存采样分别记录 Windows 工作集与私有提交量、Linux RSS。

## 逐项结果

按完整 CTest 用例名关联两端的注册清单、运行记录与 JUnit。表中耗时直接取自本次 JUnit 的 `time` 字段，单位为秒，包含测试框架开销。

| CTest 用例 | Windows 结果 | Windows 秒 | Linux 结果 | Linux 秒 |
|---|---|---:|---|---:|
| `ram_store_sparse` | 通过 | 0.236197 | 通过 | 0.116193 |
| `ram_store_bytes` | 通过 | 0.192241 | 通过 | 0.205533 |
| `ram_store_quotas` | 通过 | 0.169081 | 通过 | 0.176213 |
| `ram_store_cycles` | 通过 | 0.194148 | 通过 | 0.216771 |
| `ram_store_cancel` | 通过 | 0.284596 | 通过 | 0.219706 |
| `data_lifecycle_ram_ssd_cancel` | 通过 | 0.339895 | 通过 | 0.331902 |
| `data_lifecycle_pending_missing_read` | 通过 | 0.0819253 | 通过 | 0.018163 |
| `data_lifecycle_pending_forward_after_timeout` | 通过 | 0.0274784 | 通过 | 0.0183828 |
| `data_lifecycle_sense_cache_origin` | 通过 | 0.0422342 | 通过 | 0.037965 |
| `data_lifecycle_read_version_invalidation` | 通过 | 0.0480945 | 通过 | 0.029569 |
| `data_lifecycle_egress_handoff` | 通过 | 0.044102 | 通过 | 0.0274414 |
| `data_lifecycle_parent_read_aggregate` | 通过 | 0.469525 | 通过 | 0.331449 |
| `data_lifecycle_bounded_pressure` | 通过 | 0.119069 | 通过 | 0.0642025 |
| `data_lifecycle_close_stress_sanitizers` | 通过 | 0.264594 | 通过 | 0.911247 |
| `data_lifecycle_retention_prefix_replay` | 通过 | 0.103947 | 通过 | 0.042222 |
| `data_lifecycle_retention_eviction` | 通过 | 0.0294948 | 通过 | 0.0117493 |
| `data_lifecycle_model_failure_io_success` | 通过 | 0.0409716 | 通过 | 0.027694 |
| `data_lifecycle_backend_error_completion` | 通过 | 0.0174035 | 通过 | 0.0123497 |
| `data_lifecycle_late_io_generation` | 通过 | 0.0871987 | 通过 | 0.0579122 |
| `data_lifecycle_capture_before_program` | 通过 | 0.0762392 | 通过 | 0.0138192 |
| `data_lifecycle_interleave_assembly` | 通过 | 0.0348288 | 通过 | 0.0248079 |
| `data_lifecycle_program_dual_completion` | 通过 | 0.0180258 | 通过 | 0.0127729 |
| `data_lifecycle_program_snapshot_error` | 通过 | 0.0281264 | 通过 | 0.0366427 |
| `data_lifecycle_write_admission_trace` | 通过 | 0.38892 | 通过 | 0.305701 |
| `data_lifecycle_ssd_round_trip` | 通过 | 0.0666564 | 通过 | 0.0143713 |
| `data_lifecycle_ssd_region_sentinels` | 通过 | 0.0149122 | 通过 | 0.0122984 |
| `data_lifecycle_ssd_alignment_short_io` | 通过 | 0.0148156 | 通过 | 0.00757075 |
| `data_lifecycle_ssd_file_contract` | 通过 | 0.0093064 | 通过 | 0.00726369 |
| `data_lifecycle_pending_snapshot_order` | 通过 | 0.0134936 | 通过 | 0.00823689 |
| `data_lifecycle_ssd_quota_drain` | 通过 | 0.0233053 | 通过 | 0.0104781 |
| `data_lifecycle_payload_capture` | 通过 | 0.0657387 | 通过 | 0.00241433 |
| `data_lifecycle_identity_transfer` | 通过 | 0.0058049 | 通过 | 0.00236026 |
| `data_lifecycle_late_io_extent_reuse` | 通过 | 0.0059421 | 通过 | 0.00214595 |
| `data_lifecycle_lease_terminal_once` | 通过 | 0.0053676 | 通过 | 0.00219827 |
| `data_lifecycle_batch_reservation` | 通过 | 0.0056574 | 通过 | 0.00220751 |
| `host_cli_normal` | 通过 | 0.0792702 | 通过 | 0.0400161 |

## 复核记录

验收脚本配置 Release，记录磁盘环境并生成 CTest 计划、JUnit 与日志。原始文件保存在本地。下表列出两份 JUnit 文件的 SHA-256，供核验原件时使用。[验收脚本](../../validation/port_cpu.py)

| 平台 | JUnit 文件 SHA-256 |
|---|---|
| Windows | `467d5ae559a9a1f695b0fa4ba6d93eeef5aa6f7e28f514d215ca1a36bf74c6fc` |
| Linux | `757b6f19d0ab4a9dbdf802ff486e1b8092d3035d7b59221d8bcfbb785037777e` |
