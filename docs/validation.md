# v1.1.0 验收记录

v2.0 的容量调度、真实引擎压测与故障演练记录见[弹性容量与计量](capacity.md)。

按[需求验收表](requirements/04-验收与运营-prd.md)逐项复核。MySQL 集成测试使用一次性 8.4.13 实例。文件分发和异常 SSE 使用确定性夹具。模型载入、灰度切换与性能演练使用实际的 llama.cpp 推理引擎。

| 用例 | 验收结果 | 证据 |
| --- | --- | --- |
| AC-01 | 节点心跳过期后停止领取和接流量。同一进程重连后，只有重新验包、加载并通过探针才恢复准入。 | [MySQL 集成测试](../internal/fleet/fleet_test.go) |
| AC-02 | 节点退役后不能通过旧心跳恢复。节点换代并由新进程报到后，旧代际心跳仍被拒绝。 | [MySQL 集成测试](../internal/fleet/fleet_test.go) |
| AC-03 | 从本地文件导入模型包，两个节点的已下载权重 SHA-256 相同并与清单一致。 | [真实模型演练](results/cpu-rehearsal-v1.1.json) |
| AC-04 | 替换已提交的权重内容后，加载入口返回错误，未把路径交给引擎。 | [仓库完整性测试](../internal/warehouse/store_test.go) |
| AC-05 | 第二个缓存中断且有后续片段被改动时，只复用校验通过的首段，从损坏处向已完成的源缓存重新取数，最终摘要一致。 | [双缓存续传测试](../internal/warehouse/store_test.go) |
| AC-06 | 空间比续传所需少一字节时，返回明确的一字节缺口。回收只移除可淘汰缓存，活动模型仍可读取。 | [缓存水位测试](../internal/warehouse/store_test.go) |
| AC-07 | 两个请求并发争抢同一最后槽位，只有一个绑定，另一个获得容量错误。 | [MySQL 集成测试](../internal/fleet/fleet_test.go) |
| AC-08 | 上下文超过实例支持上限时，返回独立的上下文限制错误。 | [MySQL 集成测试](../internal/fleet/fleet_test.go) |
| AC-09 | 候选权重可启动但健康探针未通过，候选留在失败状态，现行版本仍正常推理。 | [真实模型演练](results/cpu-rehearsal-v1.1.json) |
| AC-10 | 实例进入排空后保留活跃流，直到请求结束才为节点生成回收任务。 | [MySQL 集成测试](../internal/fleet/fleet_test.go) |
| AC-11 | 默认路由回滚后，显式指定 v2 的请求仍由 v2 服务，实例、引擎和版本在执行记录中一致。 | [真实模型演练](results/cpu-rehearsal-v1.1.json) |
| AC-12 | 夹具中途断流时保留首段输出，随后发送流错误事件。真实客户端收到首段后断开，落库为 `partial` 并保留原先绑定的版本与 `client-disconnected` 原因。 | [HTTP 流回归](../internal/api/inference_test.go)、[真实模型演练](results/cpu-rehearsal-v1.1.json) |
| AC-13 | 90/10 灰度实测两个目标。升至 v2 全量和回滚期间，既有流保持原绑定，新流使用当前路由。 | [真实模型演练](results/cpu-rehearsal-v1.1.json) |
| AC-14 | 尝试把失败的候选纳入路由得到 503，既有路由版本和权重保持。 | [真实模型演练](results/cpu-rehearsal-v1.1.json) |
| AC-15 | 同一 CPU 主机执行两个量化版本，分别记录首字 P95、回答严格匹配数和生成 Token。 | [逐请求数据](results/cpu-rehearsal-v1.1.json) |
| AC-16 | 真实环境中未采集到的设备利用率保留为 `null`。MySQL 回归区分实际零值与空值，浏览器显示缺采样。 | [MySQL 集成测试](../internal/fleet/fleet_test.go)、[工作台验收](results/workbench-acceptance.json) |

## 工作台、升级和恢复

Chrome 无头浏览器连接隔离测试库。批次提交成功后主动丢弃响应，再提交查回同一批次和实例。清单保留拒绝的节点供后续操作，工作台显示对象时间线，支持按条件查看并下载计量。换用应用角色后，页面清空此前加载的运维数据。[工作台验收](results/workbench-acceptance.json)

从正式 v1.0.0 二进制写入旧模式回执，就地升级 MySQL 模式后将备份恢复至另一独立库并复原模型仓库。请求号、实例号、路由修订和模型文件摘要均可核对，重复业务键没有增加执行次数。此演练采用本地录制的 HTTP 夹具，主要核对持久化与版本兼容。[升级与恢复记录](results/upgrade-restore.json)

## 真实 CPU 演练

Go 1.26.0、MySQL 8.4.13、llama.cpp b12686。单台 Windows 主机运行两个独立节点进程，每引擎两个 CPU 线程。模型为 Qwen2.5-0.5B-Instruct 的 Q4_K_M 和 Q8_0 两份 GGUF。严格匹配使用重复的短数字答案，结果适用于本轮路由与计量复核。记录限于这台 CPU 主机。

正式样本运行 900.5 秒。每轮同时发送两个流式请求，预热 4 条另计。基准流量按 1.5 秒间隔发起，表中的吞吐是本轮墙钟平均值。

| 版本 | 请求数 | 严格匹配答案 | 首字 P95 | 输出 Token | 墙钟 Token/秒 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q4_K_M | 600 | 400 | 233.46 ms | 1,200 | 1.333 |
| Q8_0 | 600 | 400 | 209.56 ms | 1,200 | 1.333 |

两个版本各有 200 条回答未严格匹配。逐请求记录保留了答案、预期数字、初始延迟和版本标识，可复算表中结果。[完整采样记录](results/cpu-rehearsal-v1.1.json)

[部署与验收命令](operations.md) · [v1.0.0 基线](results/cpu-rehearsal.json) · [官方模型](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF) · [推理引擎](https://github.com/ggml-org/llama.cpp/releases/tag/b12686)
