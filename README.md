# 私有模型部署与推理集群管理平台

用 Go 和 MySQL 管理本地模型包、推理节点、灰度流量及版本回滚。控制面提供 Web 工作台与 OpenAI 兼容的流式接口。节点使用各自的缓存和 llama-server 进程，先验证权重，再用真实探针检查模型是否能接收请求。

| 业务域 | 可执行操作 |
| --- | --- |
| 节点 | 注册节点、查看心跳、按代际退役与重新注册 |
| 仓库 | 生成 GGUF 清单、记录许可、校验每块和完整 SHA-256 |
| 分发 | 按 HTTP 字节范围分发、断点复核、报告缺失容量、回收未加载缓存 |
| 准入 | 保留内存与槽位、检查上下文、按版本排队、按请求键去重 |
| 运行 | 独立引擎进程、语义探针、排空、CPU 或 CUDA 选项 |
| 推理 | 支持 SSE、指定版本、请求状态及客户端断开 |
| 发布 | 版本权重、修订冲突检测、回滚，以及在途请求固定原实例 |
| 运维 | 首字延迟、模型用量、节点采样、基准结果与 MySQL 恢复 |

[运行与维护](docs/operations.md) · [产品需求](docs/requirements/01-产品总览-prd.md)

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

[真实 CPU 演练与逐请求数据](docs/validation.md)
