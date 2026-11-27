# RAM/SSD 依赖 GPU 读取等待实验

在一台 RTX 5070 上，单链八步的 GPU 完工中位数为 RAM 1.107 ms、物理 SSD 3.091 ms。16 条独立链各八步时，分别为 10.200 和 12.121 ms。单链的主要差异落在源读及填充写的执行期间。16 链的首动作前平均等待从 1278.07 降到 1048.36 µs，来源绑定前后的等待变化方向相反。三个独立进程的描述性结果不足以选择下一项实现优化。

12 份正常进程和 12 份自身输入重放覆盖 816 个 parent、912 个实际动作。独验核对了每步实际地址、返回值、中间累积值、事务、资源归零和 40 项受影响回归。首份测量正常退出；原解析器遇到重复表头的失败和同一 PID 的续验均已保存。

[完整报告及逐请求分布](../../../experiments/ram-ssd-dependent-waits-001/REPORT.md) · [命令和终态](../../../experiments/ram-ssd-dependent-waits-001/commands.tsv) · [独立验收](../../../experiments/ram-ssd-dependent-waits-001/independent/review-001.json) · [封存清单](../../../experiments/ram-ssd-dependent-waits-001-release/manifest.json) · [发布身份](acceptance.json)
