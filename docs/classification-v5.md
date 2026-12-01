# 批量分类与在线容量

在控制台打开「批量分类」，输入受管应用的密钥、资源池名、模型包摘要和候选标签。可上传 UTF-8 JSONL 文件或直接粘贴内容。预览会列出原始行号、可提交行数、token 与费用上限。确认后保存作业编号，重新打开页面时可凭编号查询进度和下载结果。

```jsonl
{"key":"ticket-001","input":"纸箱破损，希望换货。","reference":"售后"}
{"key":"ticket-002","input":"还会补货吗？"}
```

每份输入最多 10,000 行、4 MiB。参考答案仅用于抽检。每行使用作业固定的模型包和池修订完成推理。结果包含行键、原始序号、模型版本、请求编号、尝试次数和首次失败原因。下载时会包含尚待处理的行及其状态。

### 运维与执行

1. 管理员在原节点工作台的「新增节点测试池」选择在线节点及与其匹配的实测画像。该入口创建一个副本、费率为零的测试池。正式池可沿用容量配置中的费率和多副本设置。
2. 在「批量分类」设置在线保留槽、批并发上限与是否允许借用。未配置的池不会领取批工作。服务根据当前健康节点的实际槽数分配容量。启用借用后，在线请求恢复时会停止新借出的槽位，已经运行的请求可结算。
3. 使用页面上的「运行作业」，或设置进程环境变量 `FLEET_APPLICATION_KEY` 后运行下列命令。服务端检查池上限，多个工作进程可共同处理同一作业。

```sh
python scripts/classification-worker.py http://127.0.0.1:8080 JOB_ID --workers 2
```

暂停后可从任一工作站查询进度，恢复作业并重新运行工作进程。服务记录逐行检查点，90 秒租约到期后可以重新认领。迟到的旧尝试无法修改新尝试的结果。引擎已经报告的用量按尝试结算。一次网络中断可能导致同一行再次执行，各次引擎回执可用请求编号核对。

### 接口

| 操作 | HTTP 入口 | 返回 |
| --- | --- | --- |
| 预览、提交 | `POST /v1/batch-jobs/preview`、`POST /v1/batch-jobs` | 提交需提供 `X-Request-ID`，允许舍弃错误行时设置 `submit_valid_rows=true` |
| 查询进度、导出 | `GET /v1/batch-jobs/{job}`、`GET /v1/batch-jobs/{job}/results` | 计数或按输入顺序排列的结果，工作台可下载 JSONL |
| 运行一行 | `POST /v1/batch-jobs/{job}/next` | 新进度，容量暂满返回 429 |
| 暂停、恢复、重试失败行 | `POST /v1/batch-jobs/{job}/pause`、`/resume`、`/retry` | 更新后的状态和行数 |
| 冻结、查看抽检 | `POST /v1/batch-jobs/{job}/sample`、`GET /v1/batch-jobs/{job}/sample` | POST 的 `size` 指定按输入顺序冻结的标注行数，显示正确数量、结构有效数和错误原文 |
| 配置容量 | `PUT /api/pools/{pool}/batch-policy` | 管理员保存在线保留、批并发和借用条件 |
| 查看账单及负载 | `GET /api/applications/{app}/traffic/{pool}` | 管理员或应用负责人查看 UTC 本月实计 token、费用、耗时及每秒负载 |

### 技术验收

Windows 11，MySQL 8.4.13。协议测试使用独立 MySQL、真实 HTTP 网关和可控制输入输出的节点。真实引擎使用本机 CPU、4 个执行线程、llama.cpp b12686 与 Qwen2.5-0.5B-Instruct Q4_K_M。下表中的工作负载和准确率均对应具名样例。

| 用例 | 操作和实得 |
| --- | --- |
| INF5-01 | 100 行中第 17、93 行缺少输入。预览给出行号，拒绝无确认提交，确认后数据库保存 98 行。相同提交键再次请求返回原作业。 |
| INF5-02 | 4 槽池预留 2 个在线槽时，两行进入节点，第 3 行返回 429。启用空闲借用后允许第 3 个认领，在线请求进入时停止借用，在线完成后最多认领 4 行。 |
| INF5-03 | 40 行成功时暂停，强制终止正在处理下一行的独立工作进程。恢复后累计 98 个唯一成功结果。人工推进旧租约到期，旧尝试写回返回冲突。 |
| INF5-04 | 冻结按输入顺序选出的 20 个标注样本。20 个输出均符合结构，18 个正确，错例为原始第 4、5 行，保留原文、答案与模型版本。 |
| INF5-05 | 首轮成功 95 行，3 行的节点返回 HTTP 503。只重试这 3 行，桌面及手机各下载 98 条排序结果，首次错误保留。 |
| INF5-06 | 10 个在线请求共 300 token，批作业共 700 token，逐笔应用账合计 1000。3 个 HTTP 503 及一次进程中断均无引擎计量；报表保留各状态。 |
| INF5-07 | Chrome 在 1440 与 390 px 上分别从原节点工作台创建 4 槽测试池，完成提交、运行、抽检、下载和费用查询。连续发送在线探针时，两条批请求同时占槽，按 UTC 秒保留最近一分钟数据。原节点工作台独立用例亦通过，包括启动、就绪、排空和停止。 |
| INF5-08 | 协议端验证暂停、进程终止和跨密钥撤权。真实引擎两行分别输出 positive 与 negative，另 1 行待处理，撤权后下载与继续执行均返回 401，已结算 115 token。 |

[逐秒计量及抽检](results/classification-protocol.json) · [真实引擎及撤权回执](results/classification-real-engine.json)

V4 基线为 `0381266a73943e7af8eb6b57ed7ddb7185156361`。使用该提交编译的二进制建立 schema 9、实际应用密钥、历史费用和在途预约，导出数据库并复制模型仓库。原库及还原副本分别升至 schema 12。两边均保留历史请求及实例编号、模型包、已撤销密钥、应用已结算 10 token；原预约可继续推理并释放。[V4 备份与双库升级回执](results/classification-v4-upgrade.json)

使用 `scripts/test-mysql.ps1 -MySQLBin <MySQL-8.4-bin> -Scenario Integration` 运行协议测试，设置 `FLEET_TEST_CLASSIFICATION_BROWSER=1`、`FLEET_TEST_PLAYWRIGHT` 与 `FLEET_TEST_CHROME` 加入浏览器。设置 `FLEET_TEST_CLASSIFICATION_EVIDENCE` 可保存逐秒回执。原节点测试用 `-Scenario Nodes`。真实引擎使用 `-Scenario Classification -Engine <llama-server> -EngineVersion <build> -Model <GGUF> -Evidence <json>`。升级演练使用 `-Scenario Upgrade -Previous <V4程序> -PreviousSchema 9 -Evidence <json>`。
