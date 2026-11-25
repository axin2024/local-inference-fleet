# 验收记录

2026-11-25 在一台 Windows 主机以两个独立节点进程验收，Go 1.26.0、MySQL 8.4.13、llama.cpp b12686，每个引擎使用两个 CPU 线程。模型为 Qwen2.5-0.5B-Instruct 的 Q4_K_M 与 Q8_0 两份 GGUF。共运行 900.474 秒，1,200 个流式请求。

| 版本 | 请求数 | 严格匹配答案 | 首字 P95 | 计量输出 Token |
| --- | ---: | ---: | ---: | ---: |
| Q4_K_M | 600 | 400 | 225.20 ms | 1200 |
| Q8_0 | 600 | 400 | 193.04 ms | 1200 |

连续两次路由切换完成。切换前的旧流继续完成，失败模型探针被隔离，跨租户请求返回 404。模型正确率使用重复的数字回答夹具，适合复核路由、耗时和输出计量。两个节点共用同一台被测主机，数据表述限于本次 CPU 部署。

[逐请求数据](results/cpu-rehearsal.json) · [演练命令](operations.md) · [官方模型](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF) · [推理引擎](https://github.com/ggml-org/llama.cpp/releases/tag/b12686)
