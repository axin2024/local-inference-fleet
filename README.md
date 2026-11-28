# 私有模型部署与推理集群管理平台

用 Go 和 MySQL 管理本地模型包、推理节点、灰度流量及版本回滚。控制面提供 Web 工作台与 OpenAI 兼容的流式接口。节点使用各自的缓存和 llama-server 进程，先验证权重，再用真实探针检查模型是否能接收请求。

| 业务域 | 可执行操作 |
| --- | --- |
| 节点 | 注册、心跳、代际退役、重连后重新核验实例 |
| 仓库 | 生成 GGUF 清单、记录许可、校验每块和完整 SHA-256 |
| 分发 | 断点复核、磁盘水位、缺失容量回执、保护已加载缓存 |
| 准入 | 保留内存与槽位、检查上下文、按版本排队、按请求键去重 |
| 运行 | 独立引擎进程、引擎版本约束、语义探针、排空、CPU 或 CUDA 选项 |
| 推理 | 流式及非流式调用、指定版本、取消、超时诊断和结果回执 |
| 发布 | 批量部署及逐项回执、比例灰度、幂等发布、历史修订回滚 |
| 运维 | 排队、首字与生成耗时、模型用量、节点采样、对象时间线和数据导出 |
| 容量 | 服务等级和令牌预算、跨租户的加权准入、实测资源画像、弹性池和历史窗口复算 |
| 替代与计费 | 按任务和传输域审核模型替代，保留实际执行版本及中断前已生成的令牌 |

[快速开始与配置](docs/operations.md) · [2.0 容量调度手册](docs/capacity.md) · [2.0 产品需求](docs/requirements/08-容量调度-prd.md) · [验收记录](docs/validation.md)

## 本地核验

准备 Go 1.26、PowerShell 7 和 MySQL 8.4。完整本地模型演练还需要 Python 3.10+、llama-server 与两份经授权的 GGUF 文件。

```shell
go test ./...
go vet ./...
node --check internal/api/ui/fleet.js
```

```powershell
pwsh -File scripts/test-mysql.ps1 -MySQLBin 'C:\mysql-8.4\bin'
```

模型权重、推理引擎与 MySQL 需要自行取得。本项目使用 Apache-2.0 许可证。

[第三方依赖和素材权利](THIRD_PARTY.md) · [贡献指南](CONTRIBUTING.md) · [安全反馈](SECURITY.md)
