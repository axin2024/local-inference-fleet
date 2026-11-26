# 第三方组件

| 组件 | 许可证 |
| --- | --- |
| Go 标准库 | [BSD-3-Clause](licenses/go.txt) |
| go-sql-driver/mysql | [MPL-2.0](licenses/go-sql-driver-mysql.txt) |
| golang-migrate/migrate | [MIT](licenses/golang-migrate.txt) |
| filippo.io/edwards25519 | [BSD-3-Clause](licenses/filippo-edwards25519.txt) |
| golang.org/x/sys | [BSD-3-Clause](licenses/golang-x-sys.txt) |

依赖版本与源包校验见 `go.mod` 和 `go.sum`。模型和推理引擎由部署人员按上游许可自行取得。模型包清单记录所采用的许可证和文件摘要，导入时需要明确确认接收条款。

| 演示素材 | 使用方式 | 权利与来源 |
| --- | --- | --- |
| Qwen2.5-0.5B-Instruct GGUF | 真实演练使用 Q4_K_M 与 Q8_0。权重由部署者从上游获取 | [Apache-2.0 模型卡](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF) |
| llama.cpp b12686 | 通过部署者提供的 `llama-server` 启动 CPU 推理 | [上游版次](https://github.com/ggml-org/llama.cpp/releases/tag/b12686) |
| 数学探针、仓库和升级夹具、工作台 | 仓库内测试和演练使用的合成输入 | 本仓库 Apache-2.0 |
