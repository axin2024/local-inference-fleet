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
| 批量分类 | 上传 JSONL、固定模型包、为在线请求保留槽位、暂停续跑、冻结抽检、逐行导出及独立计量。[工作台与技术验收](docs/classification-v5.md) |
| 发布 | 批量部署及逐项回执、比例灰度、幂等发布、历史修订回滚 |
| 运维 | 排队、首字与生成耗时、模型用量、节点采样、对象时间线和数据导出 |
| 容量 | 服务等级和令牌预算、跨租户的加权准入、实测资源画像、弹性池和历史窗口复算 |
| 替代与计费 | 按任务和传输域审核模型替代，保留实际执行版本及中断前已生成的令牌 |

[快速开始与配置](docs/operations.md) · [2.0 容量调度手册](docs/capacity.md) · [2.0 产品需求](docs/requirements/08-容量调度-prd.md) · [验收记录](docs/validation.md)

## 团队应用接入

管理员在工作台「应用与密钥」配置负责人、服务等级、模型白名单、每分钟准入量和 UTC 月度 Token 上限，再签发应用密钥。密钥明文仅在签发响应显示。轮换可以设定旧密钥过渡期，撤销会拦截新调用，已受理的调用继续结算。应用负责人使用自己的工作台凭据读取接入示例、请求回执和账期用量。

流式和普通调用均发送到 `/v1/chat/completions`，使用应用密钥和可选 `X-Request-ID`。该 ID 在应用内去重，服务端的 `X-Fleet-Request` 用于查回执。相同 ID 的重放可读原回执。预算先按估算输入与输出上限预留，实际结算使用引擎计数，缺失数据在请求上保留为空。资源池和替代模型同时受服务等级审批与应用白名单约束。

## 本地核验

准备 Go 1.26、PowerShell 7 和 MySQL 8.4。完整本地模型演练还需要 Python 3.10+、llama-server 与两份经授权的 GGUF 文件。

```shell
go test ./...
go vet ./...
node --check internal/api/ui/fleet.js
node --check internal/api/ui/applications.js
```

```powershell
pwsh -File scripts/test-mysql.ps1 -MySQLBin 'C:\mysql-8.4\bin'
```

安装 Python Playwright 并提供 Chrome 时，可以将环境变量 `FLEET_TEST_APPLICATION_BROWSER` 设为 Python 可执行文件路径。同一条 MySQL 测试命令会同时验证桌面端管理员签发和手机端负责人试发、回执及预算回读。该演练使用可控的 HTTP 流式引擎。

模型权重、推理引擎与 MySQL 需要自行取得。本项目使用 Apache-2.0 许可证。

[第三方依赖和素材权利](THIRD_PARTY.md) · [贡献指南](CONTRIBUTING.md) · [安全反馈](SECURITY.md)
