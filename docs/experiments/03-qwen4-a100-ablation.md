# Qwen4-35B-A3B 在 A100 上的推理性能与 SSE 断连计费

数据来源：[real_a100_qwen4_v2_ablation.json](../../benchmark/results/real_a100_qwen4_v2_ablation.json)、[real_a100_qwen4_v2_ablation.csv](../../benchmark/results/real_a100_qwen4_v2_ablation.csv)。

测试平台为单张 `NVIDIA A100-SXM4-40GB`（宿主机内存 `83 GiB`），对比三组配置：`vLLM AWQ-W4A16`（显存 `35.5 GiB`，Engram CPU 卸载）、`llama.cpp Q4_K_M`（显存 `24.3 GiB`）与 `llama.cpp BF16`（显存 `31.5 GiB`，`--n-cpu-moe 25` 卸载部分专家层到 CPU）。

## 准确率与吞吐量

- **同引擎配对比较（OCRBench + GSM8K 各 50 题）**：`llama.cpp Q4_K_M` 与 `BF16` 均答对 `90/100`，各有 1 题仅单一配置答对（McNemar 双侧精确检验 `p = 1.0000`）。样本量不足以证明量化前后等效，且 ChartQA 与 MathVista 缺少 `Q4_K_M` 对照。
- **跨引擎比较（增加 ChartQA 与 MathVista 各 50 题）**：`vLLM AWQ` 答对 `173/200`，`llama.cpp BF16` 答对 `169/200`，其中 7 题仅 AWQ 答对、3 题仅 BF16 答对（`p = 0.3438`）。由于引擎与卸载方式同时变化，差异无法单独归因于量化。

下表为 `vLLM AWQ` 在输入 1024、输出 256、关闭前缀缓存时的吞吐与延迟表现：

| 发送速率（req/s） | 分块配置 | 完成数 | 完成速率（req/s） | 输出吞吐（tok/s） | TTFT P99（ms） |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 默认 | 60 | 0.958 | 245.13 | 446.49 |
| 2 | 默认 | 100 | 1.884 | 482.31 | 512.77 |
| 4 | 1024 | 160 | 3.171 | 811.71 | 8127.30 |
| 4 | 默认 | 160 | 3.645 | 933.18 | 1999.39 |
| 8 | 默认 | 200 | 4.384 | 1122.34 | 16332.74 |

最高输出吞吐档（8 req/s）的实际完成速率仅为发送速率的约 55%，说明已过载；缺乏长稳队列观测与 SLO 约束，不能据此确定可持续容量。

## 长上下文与故障注入

- `vLLM AWQ` 的 4K、16K 档实测平均输入分别为 `7774.7` 和 `30594.3` Token，均命中 `3/3`；29.5K 档命中 `0/3`（输入、耗时和吞吐均记为 0），因汇总文件未记录逐次报错，该档不参与性能比较。
- [A100 80GB 独立复测](../../benchmark/results/real_a100_awq_context.json) 先经 `/tokenize` 对齐长度，再通过 `/v1/completions` 请求：`29500` 与 `30208` Token 均命中 `3/3`，`56000` Token 3 次均因超过 `32768` 上下文上限返回 HTTP 400。旧实验 29.5K 档的失败原因仍未确认。
- `llama.cpp BF16` 的 4K 档命中 `2/3`，最长档（平均输入 `44668` Token）命中 `2/2`；样本数过少，无法估计稳定失败率。
- 故障排错任务中，两种部署均通过 `5/5`，平均耗时分别为 `8.83 s`（均输出 `7917.6` Token）和 `226.59 s`（均输出 `11015` Token）。

## 网关路由与计量

- 32 GB 模拟节点未收到任何 35B 请求。10 组 4K 前缀冷/热 TTFT 中位数分别为 `690.15 ms` 和 `259.02 ms`（按中位数计算降幅 `62.47%`，原汇总字段记录 `61.51%`，缺少逐组原始样本待复核聚合方式）。
- 45 笔请求包含推理阶段与正文阶段断连各 15 笔：Redis 已用量与 PostgreSQL 账单合计均为 `14753` Token，冻结余额为 `0`，A100 保持健康。由于断连输出按非空增量估算（单条增量可能含多个 Token），总量一致仅说明本次对账无漂移，不代表逐笔分词精确。

![Qwen4 在不同推理配置下的准确率、输入长度和预填充速度](../charts/qwen4_v2_ablation_a100.png)

## 早期单卡测试与图表复现

[AWQ 吞吐与答题结果](../charts/qwen4_awq_a100_benchmark.png) 与 [BF16 单请求速度与答题对照](../charts/qwen4_4bit_vs_bf16_a100.png) 来自更早的小样本批次（每项 5 或 10 题），与上文配对实验数据独立。

在仓库根目录运行 `python benchmark/plot/plot_qwen4.py`（依赖 Matplotlib 与 NumPy），可从 [AWQ](../../benchmark/results/real_a100_qwen4_awq_w4a16.json)、[BF16](../../benchmark/results/real_a100_qwen4_bf16_llamacpp.json) 和 [V2](../../benchmark/results/real_a100_qwen4_v2_ablation.json) 重新生成上述三张图。
