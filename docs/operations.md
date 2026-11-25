# 运行与维护

## 启动顺序

1. 创建空的 MySQL 8.4 数据库，设置环境变量 `FLEET_MYSQL_DSN`。迁移账号需要该库的 DDL 权限。生产运行账号只需要表的读写权限。
2. 执行 `fleet migrate`。使用 `fleet secret` 生成控制面的 `FLEET_DISPATCH_KEY`。通过 `fleet provision -tenant demo -actor operator -role admin` 获得管理凭据。短期的服务调用方使用 `application` 角色。
3. 用 `fleet manifest` 从本地许可书和 GGUF 文件生成清单。设置了 `FLEET_TOKEN` 的管理环境执行 `fleet import -dir ./model -registry ./registry -accept-license Apache-2.0`。接受项必须等于清单中的实际许可证。
4. 启动 `fleet serve -listen 127.0.0.1:8084 -registry ./registry`，登录工作台。跨主机监听同时配置 TLS 证书与密钥。
5. 给每个节点分配独立的 `node` 凭据和缓存目录，用管理身份在 `POST /api/nodes/{node}` 登记可达的节点地址和原代际。新节点的 `expected_epoch` 为零。
6. 通过 `fleet node-key -tenant demo -id node-a` 派生单个节点的密钥。仅向节点下发 `FLEET_NODE_TOKEN` 与 `FLEET_NODE_DISPATCH_KEY`，用 `fleet node --help` 查看启动参数。设置真实内存预算，按实际硬件决定是否允许 CUDA。
7. 回到发布页创建部署。实例通过哈希和真实模型探针进入 `ready` 后，发布第一份流量修订。单版本权重为 100。

保留控制面注册目录、节点缓存及凭据的访问边界，避免多个节点进程共用同一份可写缓存。请求正文保留在请求与进程内存中，MySQL 存放去重摘要、路由绑定、时间和用量。

## 请求与回滚

`POST /v1/chat/completions` 使用 `Authorization: Bearer <application-token>`。请求体包含 `model` 和 `messages`，可带 `stream`、`max_tokens`、`temperature` 与 `response_format`。设置 `X-Fleet-Version` 可指定版本，设置 `X-Request-ID` 可防止重复执行。已记录的同键请求返回原记录号，状态可从 `GET /api/requests/{id}` 查询。

设置新比例时填写当前修订。回滚同样要求当前修订，并创建一份新修订指向指定的历史权重。仅为有可用实例的版本发布流量。准备下线实例时先转移流量，再开始排空。活动流按原实例继续执行。连接中断后可查看部分输出或终止的计量状态。

## 备份与演练

在维护窗口停止写入和引擎请求，使用 MySQL `mysqldump --single-transaction --hex-blob` 备份业务库，并复制注册目录的已提交模型包。恢复到新 SQL 库与新注册目录，分别检查模式版本、租户授权、完整模型包摘要和当前路由。使用独立的缓存目录重建节点，以旧实例均失效的状态开始调度。备份中的已过期凭据按服务授权规则处理。

测试配置、临时注册目录和本地端口由脚本创建。真实推理使用原生 HTTP 与两个独立节点。指向授权的两份本地 GGUF 权重。

```powershell
pwsh -File scripts/test-mysql.ps1 -MySQLBin 'C:\mysql-8.4\bin' -Scenario Engine -Engine 'C:\llama\llama-server.exe' -EngineVersion 'upstream-version' -Model 'C:\models\q4_k_m.gguf' -Candidate 'C:\models\q8_0.gguf' -Evidence '.local/rehearsal.json'
```

控制面认定未知设备利用率时写入空值。比较同一设备上的量化版本时同步记录 CPU 线程、持续时间、正确数、首字耗时与输出 Token。
