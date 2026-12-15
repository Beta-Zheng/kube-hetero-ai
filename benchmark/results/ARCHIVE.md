# 实验结果归档索引（`benchmark/results/`）

本文件索引 `benchmark/results/` 内保留的 37 份有效实验数据（过时或有缺陷的历史记录已清理，需要回溯时可查阅 Git 历史）。引用数据时需遵守下表注明的测试边界与限制。

---

## 一、实验记录自动校验（8 份）

在仓库根目录执行以下命令，脚本将核对本目录全部 JSON/CSV 的索引覆盖情况，并对下表 8 份记录进行逐笔账单、路由与摘要校验：

```bash
python benchmark/verify_results.py
```

| 文件 | 来源提交 | 测试内容 | 关键结论与边界限制 |
| --- | --- | --- | --- |
| [real_a100_80g_gemma4_budget.json](real_a100_80g_gemma4_budget.json) | `346f963` | A100-80GB `gemma-4-26B-A4B-it` GSM8K-50 输出上限对照 | 200 条逐笔记录完整。关思考 2048 正确 `50/50`；开思考 2048/4096/8192 分别正确 `22/27/32`、触及上限 `28/23/18`，正常结束答错为 `0`。未清空前缀缓存，不用于比较冷启动延迟。 |
| [real_c500_a100_qwen38_probe_comparison.json](real_c500_a100_qwen38_probe_comparison.json) | `3226743` | C500-64GB + A100-80GB 双节点并发探测与路由复测（`Qwen3.8-27B`） | 4 个租户结算 187 笔（163 笔非预热通过 PG SHA-256 核对）。并发探测 + 立即摘流（`639199e`）使下线观测从 `3093 ms` 降至 `915 ms`，恢复从 `3059 ms` 降至 `878 ms`，轮询 `30/30` 保留双候选。**限制**：仅覆盖计划内下线；C500 经 SSH 转发 RTT 约 `518 ms`（A100 `17 ms`），`auto` 全发往 A100；产于 `be40aee` 修复 vLLM V1 KV 指标名前，全程 `kv_usage=0`。 |
| [real_a100_awq_context.json](real_a100_awq_context.json) | `master` | A100-80GB `Qwen4-35B-A3B-AWQ` 上下文上限复测 | `29500` 与 `30208` Token 均命中 `3/3`；`56000` Token 3 次均返回 HTTP 400 超限。仅覆盖 `/v1/completions`。 |
| [real_a100_routing_fixed.json](real_a100_routing_fixed.json) | `master` | A100-80GB 单卡双进程路由复测（`7f70f42`） | 48 笔账单与上游用量一致；轮询 12 笔严格交替；`auto` `9/9` 命中原节点。共享单张物理卡，不外推多卡吞吐。 |
| [real_a100_tokenizer_bytewise.json](real_a100_tokenizer_bytewise.json) | `master` | A100-80GB `Qwen3-4B` 断连计费（逐字节读流） | 48 笔共扣 `114235` Token；8 笔长输入断连因客户端逐字节读流导致断开滞后，账单多计 `9–13` Token。 |
| [real_a100_tokenizer_blocks.json](real_a100_tokenizer_blocks.json) | `master` | A100-80GB `Qwen3-4B` 断连计费（按网络块读流） | 48 笔共扣 `114046` Token，输出 Token ID 计数与账单完全一致。 |
| [real_a100_replicas.json](real_a100_replicas.json) | `master` | 双网关副本 PostgreSQL 停库恢复 | 停库期间 16 笔（每副本 8 笔）暂存 Redis，恢复后全量落库，合计 `422` Token，无重复或丢失。 |
| [real_a100_restart.json](real_a100_restart.json) | `master` | 双网关停库并强制重启恢复 | 停库并强制退出两网关后 16 笔保留在队列中，重启后全量落库，合计 `422` Token。未测试 Redis 故障。 |

---

## 二、完整有效记录（29 份）

### 1. A100-80GB 单卡模型评测（5 份）

以下 5 份包含逐笔明细与实测 `usage`，仅反映单卡模型与推理引擎特性（产于 `c94bf8f` 之前，未记录新版 `engine_flags` 或 `dataset_sha256`）：

| 文件 | 来源提交 | 测试内容 | 关键结果 |
| --- | --- | --- | --- |
| [real_a100_80g_qwen4_capacity.json](real_a100_80g_qwen4_capacity.json) | `b0a8b10` | `Qwen4-35B-A3B-AWQ` 容量扫描（`enforce_eager=True`） | 109 批共 `637/637` 成功；`1024 / c=1 / out=128` 耗时 `14889.5 ms`。 |
| [real_a100_80g_qwen4_capacity_cudagraph.json](real_a100_80g_qwen4_capacity_cudagraph.json) | `b0a8b10` | `Qwen4-35B-A3B-AWQ` 容量扫描（开启 CUDA Graph） | 109 批共 `637/637` 成功；同项 `1024 / c=1 / out=128` 耗时降至 `998.9 ms`。 |
| [real_a100_80g_qwen4_thinking_ablation.json](real_a100_80g_qwen4_thinking_ablation.json) | `b0a8b10` | `Qwen4-35B-A3B-AWQ` 思考开关延迟对照 | `8+8` 笔全部成功。关思考正文 TTFT P50 `162.95 ms`（均输出 `629.2` Token）；开思考 `1960.03 ms`（均输出 `951.4` Token）。 |
| [real_a100_80g_qwen4_thinking_gsm8k50.json](real_a100_80g_qwen4_thinking_gsm8k50.json) | `038e324` | `Qwen4-35B-A3B-AWQ` GSM8K-50（`max_tokens=2048`） | `50+50` 笔全部完成：关思考 `47/50`，开思考 `49/50`（未记录 `finish_reason`）。 |
| [real_a100_80g_qwen4_fp8_gsm8k50.json](real_a100_80g_qwen4_fp8_gsm8k50.json) | `c0dcb49` | `Qwen4-35B-A3B-FP8` GSM8K-50（`max_tokens=2048`） | `50+50` 笔全部完成：关思考 `47/50`，开思考 `49/50`（未记录 `finish_reason`）。 |

### 2. 专题实验与回归记录（24 份）

对应分析见 `docs/experiments/` 与 [benchmark/README.md](../README.md)：

- **A100 计量、前缀与控制器恢复**：[real_a100_sse_usage.json](real_a100_sse_usage.json)、[real_a100_qwen3_4b_sse_phase.json](real_a100_qwen3_4b_sse_phase.json)、[real_a100_qwen3_4b_sse_metadata.json](real_a100_qwen3_4b_sse_metadata.json)、[real_a100_vision.json](real_a100_vision.json)、[real_a100_prefix_pairs.json](real_a100_prefix_pairs.json)、[k3d_kueue_restart.json](k3d_kueue_restart.json)（控制器重启测试中 Agent 与网关为 Mock）。
- **C500 / A100-40GB 单卡与集群实验（实验 1–4）**：[real_c500_exp1.json](real_c500_exp1.json)、[real_a100_exp1.json](real_a100_exp1.json)、[real_a100_qwen35_4b.json](real_a100_qwen35_4b.json)、[real_c500_27b_w8a8.json](real_c500_27b_w8a8.json)、[real_c500_27b_bf16.json](real_c500_27b_bf16.json)、[real_c500_prefill_prefix.json](real_c500_prefill_prefix.json)、[real_a100_prefill_agent.json](real_a100_prefill_agent.json)、[real_3c500_cluster.json](real_3c500_cluster.json)、[real_c500_exp3_baseline.json](real_c500_exp3_baseline.json)、[real_c500_exp3_colocation.json](real_c500_exp3_colocation.json)、[real_c500_exp4_finops.json](real_c500_exp4_finops.json)、[real_a100_spot_failover.json](real_a100_spot_failover.json)。
- **A100-40GB Qwen4 单卡部署对比（实验 6）**：[real_a100_qwen4_v2_ablation.json](real_a100_qwen4_v2_ablation.json) / [CSV](real_a100_qwen4_v2_ablation.csv)、[real_a100_qwen4_awq_w4a16.json](real_a100_qwen4_awq_w4a16.json) / [CSV](real_a100_qwen4_awq_w4a16.csv)、[real_a100_qwen4_bf16_llamacpp.json](real_a100_qwen4_bf16_llamacpp.json) / [CSV](real_a100_qwen4_bf16_llamacpp.csv)。
