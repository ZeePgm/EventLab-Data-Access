# GPU 数据依赖读取

[workload.cu](workload.cu) 从模型选择的真实后端读取字段，GPU 消费后用返回的 next 计算下一地址。[replay.cpp](replay.cpp) 在 CPU 上驱动同一核心，检查每次运行实际接纳的输入与模型终态。

[run.py](run.py) 和 [analyze.py](analyze.py) 服务于早期物理 SSD 的 1/4/16 链、正常或延后发布设计。历史组内的七轮是事先组织的配对。其输入、端点和统计口径见[已发表的 SSD 证据](../../evidence/README.md)。

现行 RAM/SSD 正常服务的 12 进程诊断使用[独立协议与运行入口](../ram_ssd_dependent_waits/protocol.json)。[实验索引](../../docs/experiments.md) 列出两套研究各自的真实测量提交和复算命令。
