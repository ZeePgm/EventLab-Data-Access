# 模型、数据端口和执行线程

一个读请求有两个完成条件。事件队列处理到某个 Tick 时，Host 可以收齐响应并完成模型请求。调用方取得真实字节，还需要数据层从当时选定的版本完成 I/O。观察到模型回调后，CPU 可以查看读票据，GPU 服务线程可以继续接纳其他请求。[模型会话](../src/runtime/simulation_session.cpp) · [读票据定义](../include/hbf_eventlab/data/read_lifecycle.hpp)

```mermaid
flowchart LR
    App[CPU 或受控 CUDA 请求] --> Host[Host 拆分与准入]
    Host --> Device[Device 调度与介质事件]
    Device -->|模型响应| Host
    Host -->|登记与 Global 完成| Data[读写生命周期]
    Device -->|收片、program、选源及交付| Data
    Data -->|有界作业| Store[SSD worker 和专用文件]
    Store -->|实际字节、完成状态| Data
    Data -->|外部结果就绪| Owner[CPU 调用方或 GPU 服务]
    Owner -->|消费确认| Data
```

## 跟踪一个 Global 请求

| 经过的位置 | 在源码中看什么 |
|---|---|
| 应用提交 | `SimulationSession::try_submit` 接收带全局字节地址、长度、操作和请求 ID 的输入。`GlobalRequestSplitter` 按地址与 Host 配置拆分，保留父请求 ID 和请求内偏移。跨通道返回时仍按这些偏移拼接。[会话](../src/runtime/simulation_session.cpp) · [拆分器](../src/host/global_request_splitter.cpp) |
| Host 准入 | 对整批待登记请求，先验证和预留所需物理资源，再登记模型输入。Host 管理可发命令、重试和恢复保留。一次命令重试仍归属同一逻辑片段。[输入登记](../src/host/host_storage.cpp) · [请求与字节的绑定](../include/hbf_eventlab/interfaces/data_binding.hpp) |
| Device 推进 | 设备接收命令，检查 RX 空间、块内写序、Bank、Cache 和 Egress。写聚合、program/sense、响应返回均有各自的模型事件。I/O 测得的墙钟耗时不会改写介质目标时延。[Device](../src/runtime/device_driver.cpp) · [写序](../src/runtime/block_write_order.cpp) · [读调度](../src/policies/read_dispatch.cpp) |
| 正式数据交接 | 模型所有者线程通过 `IModelDataPort` 逐次传出 DLU 的收片情况、program 的发射与完成、读绑定的具体来源和已交付的响应片段。`ReadLifecycle` 可将写事件转交 `WriteLifecycle`。相应物理动作关联到已登记的逻辑事务。[业务端口](../include/hbf_eventlab/interfaces/model_data.hpp) · [读写装配用例](../tests/read_test_support.hpp) |
| 文件动作与交付 | `SsdStore` 的 worker 在固定资源内执行文件读写。所有者取回作业结果、更新就绪状态，再向 CPU 或 GPU 公布结果。调用方归还结果后，相关槽位才可复用。[文件执行器](../src/data/ssd_store.cpp) · [设备结果交付](../integrations/real_gpu/src/async_runtime.cu) |

把 `SsdStore`、`WriteLifecycle`、`ReadLifecycle` 和 `SimulationSession` 按此顺序构造，在提交任何输入前调用 `sim.set_data_port(reads)`。这个顺序也保证析构时模型先于业务端口、端口先于存储退出。需要人工推进在线会话时，`next_event_time()` 返回队首 Tick，`advance_before(T)` 的上界是开区间。要处理队首 Tick 的全部事件，示例推进至该值加一。[示例会话](../tests/read_test_support.hpp)

## 时间与计数

| 观测 | 时钟和区间 | 用来回答什么 |
|---|---|---|
| `arrival_ps / admitted_ps / end_ps` | 模型 Tick。依赖访问实验配置为 1 ps/Tick，目标服务时间为 `end_ps - admitted_ps` | 给定实际提交顺序、地址与准入时刻，模型安排了多长服务？ |
| 文件 `submit / complete`、`ready_wall_ns / published_wall_ns` | 主机单调时钟。前一对环绕原生文件动作，后一对记录结果汇合与发布 | 实际文件动作何时发生？拿到可交付数据后，主机又等了多久？ |
| `wanted_ns / arrival_ns / resumed_ns / consumed_ns` | GPU 设备时钟。同一设备上的时间戳可比较相邻操作 | 该链何时申请、发出请求、恢复执行并消费返回结果？ |

计算耗时时，同一区间两端使用同一种时钟。链内下一地址取决于前一步的返回值，主机发布变慢会改变后续实际到达时间，进而改变下一批模型输入。比较模型时序时要指定输入的地址、生产者、提交顺序和 Tick。比较主机耗时时还要说明是否包含启动、初始化和结果收尾。[实验指标与重放](gpu-and-experiment.md)
