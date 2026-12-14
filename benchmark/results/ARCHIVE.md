# 实验结果归档索引（`benchmark/results/`）

本文件统一记录仓库内已保留的所有实验数据：把**事实清楚、可核验的记录**和**因代码或脚本问题导致过时/有缺陷的历史记录**分开归档。历史文件全部保留在 `benchmark/results/` 中不删除，方便回溯排错，但引用数据时必须以本文标注的状态为准。

---

## 一、可用记录：通过离线自动校验

在仓库根目录运行以下命令。脚本检查每份 JSON 和 CSV 是否有且仅有一个归档条目，并复核下表记录。其余文件只检查索引覆盖情况。

```bash
python benchmark/verify_a100_results.py
```

| 文件 | 所属分支 / 提交 | 测试内容 | 关键事实与限制 |
| --- | --- | --- | --- |
| [real_a100_80g_gemma4_budget.json](real_a100_80g_gemma4_budget.json) | `optimization-plan` (`346f963`) | A100-80GB `gemma-4-26B-A4B-it` GSM8K-50 输出上限对照 | 200 条逐笔记录，`dataset_sha256`、`finish`、`last_line`、`usage` 完整。关思考 2048 正确 50/50；开思考 2048/4096/8192 分别正确 22/27/32、截断 28/23/18，正常结束但答错为 0。未清空前缀缓存，不用于比较冷启动延迟。 |
| [real_c500_a100_qwen38_probe_comparison.json](real_c500_a100_qwen38_probe_comparison.json) | `optimization-plan` (`3226743`) | C500-64GB + A100-80GB 双节点并发探测与路由复测（`Qwen3.8-27B`） | 4 个独立租户共结算 187 笔（163 笔非预热 + 24 笔预热），163 笔非预热请求通过 PostgreSQL SHA-256 摘要核对。并发探测 + 立即摘流（`639199e`）相比串行探测（`f55b001`），观测下线从 `3093 ms` 降到 `915 ms`，恢复从 `3059 ms` 降到 `878 ms`，v3 轮询 30/30 保留双候选（v2 仅 22/30）。**限制**：① 仅测计划内下线（`/admin/slot_state`），不能说明进程崩溃或断网；② C500 经 Windows SSH 转发延迟约 `518 ms`（A100 本机 `17 ms`），`auto` 将 30/30 全发到 A100；③ 受下方 KV 指标名问题影响，全程 `kv_usage=0`；④ 两端未配置 `MODEL_DEPLOYMENTS` 时延覆盖，且 `cache_samples=0`。 |
| [real_a100_awq_context.json](real_a100_awq_context.json) | `master` | A100-80GB `Qwen4-35B-A3B-AWQ` 长上下文上限复测 | 29500 与 30208 Token 各命中 3/3；56000 Token 3 次均返回 400 超限。仅走 `/v1/completions`。 |
| [real_a100_routing_fixed.json](real_a100_routing_fixed.json) | `master` | A100-80GB 单卡双进程路由复测（`7f70f42` 修复轮询后） | 48 笔账单与上游用量一致；轮询 12 笔严格交替；`auto` 9/9 回到原节点。共享单张物理卡，不能推算多卡吞吐。 |
| [real_a100_tokenizer_bytewise.json](real_a100_tokenizer_bytewise.json) | `master` | A100-80GB `Qwen3-4B` 断连计费（逐字节读流） | 48 笔共扣 `114235` Token；8 笔带累计用量的长输入断连因逐字节读流延迟断开，多计 9–13 Token。 |
| [real_a100_tokenizer_blocks.json](real_a100_tokenizer_blocks.json) | `master` | A100-80GB `Qwen3-4B` 断连计费（按网络块读流） | 48 笔共扣 `114046` Token，输出 Token ID 数与账单全部一致。 |
| [real_a100_replicas.json](real_a100_replicas.json) | `master` | 双网关副本 PostgreSQL 停机恢复 | 16 笔（每副本 8 笔）在停库期间暂存 Redis，恢复后全量落库，合计 422 Token，无重复无缺失。 |
| [real_a100_restart.json](real_a100_restart.json) | `master` | 双网关副本停库并强制退出网关后重启恢复 | 停库并强制退出两个网关后 16 笔仍在队列中，重启后全量落库，合计 422 Token。未测试 Redis 故障。 |

---

## 二、可用记录：逐笔数据完整（人工或文档核对）

### 1. `optimization-plan` 新增单卡模型评测（5 份）

这 5 份文件包含完整逐笔明细和实测 `usage`，可复核部分统计，只反映单张 A100-80GB 上模型或推理引擎的表现，不代表多节点调度系统能力；且均产于 `c94bf8f` 之前，未记录新版 `engine_flags` 或 `dataset_sha256` 字段。

| 文件 | 来源提交 | 测试内容 | 关键结果 |
| --- | --- | --- | --- |
| [real_a100_80g_qwen4_capacity.json](real_a100_80g_qwen4_capacity.json) | `b0a8b10` | `Qwen4-35B-A3B-AWQ` 容量扫描（`enforce_eager=True`） | 109 批共 637/637 成功，逐笔含实测 `usage.prompt_tokens`、`ttft_ms`、`elapsed_ms` 与前后前缀缓存计数。如 `1024 / c=1 / out=128` 耗时 `14889.5 ms`。 |
| [real_a100_80g_qwen4_capacity_cudagraph.json](real_a100_80g_qwen4_capacity_cudagraph.json) | `b0a8b10` | `Qwen4-35B-A3B-AWQ` 同构对照（`enforce_eager=False`，开启 CUDA Graph） | 109 批共 637/637 成功。同项 `1024 / c=1 / out=128` 耗时降至 `998.9 ms`。 |
| [real_a100_80g_qwen4_thinking_ablation.json](real_a100_80g_qwen4_thinking_ablation.json) | `b0a8b10` | `Qwen4-35B-A3B-AWQ` 思考开关延迟对比 | 8+8 笔全部成功。关思考正文 TTFT P50 `162.95 ms`、均输出 `629.2` Token；开思考正文 TTFT P50 `1960.03 ms`、均输出 `951.4` Token。 |
| [real_a100_80g_qwen4_thinking_gsm8k50.json](real_a100_80g_qwen4_thinking_gsm8k50.json) | `038e324` | `Qwen4-35B-A3B-AWQ` GSM8K-50（`max_tokens=2048`） | 50+50 笔全部收到完整响应，未记录结束原因：关思考 47/50，开思考 49/50。缺少 `finish` 与 `dataset_sha256` 字段。 |
| [real_a100_80g_qwen4_fp8_gsm8k50.json](real_a100_80g_qwen4_fp8_gsm8k50.json) | `c0dcb49` | `Qwen4-35B-A3B-FP8` GSM8K-50（`max_tokens=2048`） | 50+50 笔全部收到完整响应，未记录结束原因：关思考 47/50，开思考 49/50。缺少 `finish` 与 `dataset_sha256` 字段。 |

### 2. `master` 已有实测与回归记录（23 组）

详细说明分别见 [主 README](../../README.md) 与 [benchmark/README.md](../README.md)：

- **A100 计量、前缀与控制器恢复**：[real_a100_sse_usage.json](real_a100_sse_usage.json)、[real_a100_qwen3_4b_sse_phase.json](real_a100_qwen3_4b_sse_phase.json)、[real_a100_qwen3_4b_sse_metadata.json](real_a100_qwen3_4b_sse_metadata.json)、[real_a100_vision.json](real_a100_vision.json)、[real_a100_prefix_pairs.json](real_a100_prefix_pairs.json)、[k3d_kueue_restart.json](k3d_kueue_restart.json)（控制器重启测试中 Agent/网关为 Mock，容器仅运行等待命令）。
- **C500 / A100-40GB 单卡与集群实验（实验 1–4）**：[real_c500_exp1.json](real_c500_exp1.json)、[real_a100_exp1.json](real_a100_exp1.json)、[real_a100_qwen35_4b.json](real_a100_qwen35_4b.json)、[real_c500_27b_w8a8.json](real_c500_27b_w8a8.json)、[real_c500_27b_bf16.json](real_c500_27b_bf16.json)、[real_c500_prefill_prefix.json](real_c500_prefill_prefix.json)、[real_a100_prefill_agent.json](real_a100_prefill_agent.json)、[real_3c500_cluster.json](real_3c500_cluster.json)、[real_c500_exp3_baseline.json](real_c500_exp3_baseline.json)、[real_c500_exp3_colocation.json](real_c500_exp3_colocation.json)、[real_c500_exp4_finops.json](real_c500_exp4_finops.json)、[real_a100_spot_failover.json](real_a100_spot_failover.json)。
- **A100-40GB Qwen4 早期对比（实验 6）**：[real_a100_qwen4_v2_ablation.json](real_a100_qwen4_v2_ablation.json) / [CSV](real_a100_qwen4_v2_ablation.csv)、[real_a100_qwen4_awq_w4a16.json](real_a100_qwen4_awq_w4a16.json) / [CSV](real_a100_qwen4_awq_w4a16.csv)、[real_a100_qwen4_bf16_llamacpp.json](real_a100_qwen4_bf16_llamacpp.json) / [CSV](real_a100_qwen4_bf16_llamacpp.csv)（其局限性已写在主 README 实验 6）。

---

## 三、过时或有缺陷的历史记录（保留不删除）

### 影响多份路由与审计记录的已知代码问题

- **KV 缓存指标名当时未兼容 vLLM V1（代码已在 `be40aee` 修复）**：在 `be40aee` 之前，`agent/hetero_node_agent.py`（`_sync_upstream_vllm_metrics`）与 `gateway/internal/router/discovery.go`（`parsePrometheusMetrics`）只解析旧指标名 `vllm:gpu_cache_usage_perc`，没有解析 vLLM 0.28 / 0.35 使用的 `vllm:kv_cache_usage_perc`。此前只提供新指标名的引擎可能被误记为零。在双卡探测复测记录中，`kv_cache_usage_perc` / `kv_usage` 全程为 `0`，KV 拥堵惩罚项未生效。

### 1. `optimization-plan` 中过时或存在缺陷的记录（11 份）

以下文件均产于 `f55b001`（实测 RTT）、`c94bf8f`（E1/E3/E4/E5/E6 统计与校验修复）或 `6ea0b21`（无核实价格时不输出美元成本）之前，未重跑，不可直接当作正式结论引用：

| 文件 | 来源提交 | 存在的代码 / 脚本 / 环境问题 | 替代或处理方式 |
| --- | --- | --- | --- |
| [real_a100_80g_gemma4_gateway_audit_and_mm.json](real_a100_80g_gemma4_gateway_audit_and_mm.json) | `7f8eb2e`、`ab3fa9a` | ① `backends_after` 显示 `vram_used_gb=20`、`gpu_util_ratio=0.08`、`rtt_ms=30`，精确命中 `MockCollector` 公式，符合模拟采样特征，无法确认当时的实际硬件采集状态；② PG 账单有 31 笔，但 JSON 客户端明细只保存了 30 笔，漏记预热请求 `req-ec63d050-dbb6-49ef-89aa-165932e65ac7`；③ 缺少 `c94bf8f` 修复后的 `valid` 字段与逐笔对账检查；④ 受 KV 指标名问题影响 `kv_cache_usage_perc=0`。 | 需在真机 Agent 上用修复后的 [run_gce_gateway_audit_gemma4.py](../run_gce_gateway_audit_gemma4.py) 重跑。 |
| [real_a100_80g_qwen4_e3_colocation.json](real_a100_80g_qwen4_e3_colocation.json) | `038e324` | 运行于 `c94bf8f` 修复前，吞吐分母漏计最后一批离线请求的收尾时间 `drain_s`，且缺少 `valid` 与逐笔明细，不能直接按文件内吞吐对比。另该文件记录了无 MIG/MPS 算力隔离时双进程 Group C 在线 TTFT P99 升至 `11579.5 ms`（高于单进程 Group B 的 `788.8 ms`），仅作问题复现参考。 | 需用修复后的 [run_a100_e3_colocation.py](../run_a100_e3_colocation.py) 重跑。 |
| [real_a100_80g_e4_kueue_5stage.json](real_a100_80g_e4_kueue_5stage.json) | `7f8eb2e`、`ab3fa9a` | ① 离线 Pod 从 suspend 到退出仅 `1.1 ms`（`350.7 -> 351.8 ms`），仅凭这个观测间隔无法确认离线作业占用或释放了 GPU 显存；② `scale_down_to_offline_resumed` 为 `null`，未验证缩容恢复和 Kueue Workload 清理；③ 轮询观测出现 `t3b_slotlease_online`（`1133.5 ms`）晚于 `t4_gateway_ready`（`1095.5 ms`）；④ 由手动 `kubectl scale` 触发，未走 KEDA；⑤ 缺少 `c94bf8f` 新增的 `valid`、`restored`、`original_pods`、`restored_pods`、`surge_job_uid` 字段。 | 需用修复后的 [run_e4_kueue_5stage.py](../run_e4_kueue_5stage.py) 配合真实占显存作业和 KEDA 重跑。 |
| [real_c500_a100_qwen38_e2_strategy_compare.json](real_c500_a100_qwen38_e2_strategy_compare.json) | `e8dc5fb` | 运行于 `f55b001`、`6ea0b21` 与 `be40aee` 修复前：使用写死模拟 RTT，包含未核实单价算出的 `usd_per_million_output_tokens`（`$7.39–$7.59`），无逐笔 `rows`、无 `X-Route-Candidates` 轨迹和节点分布，且 `kv_usage` 未采集、`cache_samples=0`。 | 已被新版脚本与 `probe_comparison` 流程取代；KV 指标解析已在 `be40aee` 修复，待在均衡延迟条件下重跑。 |
| [real_c500_a100_qwen38_e2_ablation_compare.json](real_c500_a100_qwen38_e2_ablation_compare.json) | `e8dc5fb` | 同上：产于 `f55b001`、`6ea0b21` 与 `be40aee` 之前，使用模拟 RTT 与未核实美元成本，无逐笔明细和候选轨迹，且 KV 因子实际输入恒为 `0`。 | KV 指标解析已在 `be40aee` 修复，待在高负载或均衡延迟条件下重跑。 |
| [real_c500_a100_qwen38_e6_failover.json](real_c500_a100_qwen38_e6_failover.json) | `e8dc5fb` | 运行于 `c94bf8f` 与 `639199e` 之前，缺少 `phase`、`valid`、`restored` 字段；同一条 `"Reply with OK."` 请求在 A100 输出 2 Token、在 C500 输出 8 或 12 Token。 | 计划内下线部分已由 [real_c500_a100_qwen38_probe_comparison.json](real_c500_a100_qwen38_probe_comparison.json) 取代。 |
| [real_a100_80g_gemma4_26b_bf16_gsm8k50.json](real_a100_80g_gemma4_26b_bf16_gsm8k50.json) | `90e5c6b`、`ab3fa9a` | 缺少 `finish` 原因与 `dataset_sha256` 字段；开思考组 28 题触及 2048 上限，无法区分截断与答错。 | 已由 [real_a100_80g_gemma4_budget.json](real_a100_80g_gemma4_budget.json) 取代，仅保留作两轮对比基线。 |
| [real_a100_80g_qwen4_e1_full.json](real_a100_80g_qwen4_e1_full.json) | `038e324` | 运行于 `c94bf8f` 之前：未保存逐笔 `rows`，把构造提示词的目标长度直接写成 `"prompt_tokens": 1024`，含硬编码 `rust_frontend: true`，缺少 `engine_flags`。 | 需用修复后的 [run_qwen4_e1_full.py](../run_qwen4_e1_full.py) 重跑。 |
| [real_a100_80g_qwen4_fp8_throughput.json](real_a100_80g_qwen4_fp8_throughput.json) | `c0dcb49` | 运行于 `c94bf8f` 之前：未保存逐笔 `rows`，把 `" green" * 992` 目标长度直接写成 `"prompt_tokens": 1024`，含硬编码 `rust_frontend: true`，缺少 `engine_flags`。 | 需用修复后的 [run_qwen4_quant_ablation.py](../run_qwen4_quant_ablation.py) 重跑。 |
| [real_a100_80g_gemma4_26b_bf16_e1.json](real_a100_80g_gemma4_26b_bf16_e1.json) | `90e5c6b` | 同上：未保存逐笔 `rows`、目标长度误记为 `"prompt_tokens": 1024`、缺 `engine_flags`；此外 `length_class=4096` 热请求 TTFT（`1654.1 ms`）异常慢于冷请求（`241.5 ms`）。 | 需用修复后的 [run_qwen4_quant_ablation.py](../run_qwen4_quant_ablation.py) 重跑。 |
| [real_a100_80g_qwen38_27b_bf16_e1.json](real_a100_80g_qwen38_27b_bf16_e1.json) | `90e5c6b` | 同上：未保存逐笔 `rows`、目标长度误记为 `"prompt_tokens": 1024`、缺 `engine_flags`；且 `16384` 与 `30208` 长上下文均失败（`cold_ok=false, warm_ok=false`），`c=1, out=128` 首字延迟（`1211.3 ms`）高于 `c=4`（`786.3 ms`），疑似首组未预热。 | 需用修复后的 [run_qwen4_quant_ablation.py](../run_qwen4_quant_ablation.py) 重跑，不能直接用于与 C500 严格同输入对比。 |

### 2. `master` 中已被取代的历史记录（2 份）

| 文件 | 问题原因 | 替代文件 |
| --- | --- | --- |
| [real_a100_qwen3_4b_sse_baseline.json](real_a100_qwen3_4b_sse_baseline.json) | 全组开启思考导致 16 笔正文断连中有 11 笔提前结束，不能作为完整正文断连对照。 | [real_a100_qwen3_4b_sse_phase.json](real_a100_qwen3_4b_sse_phase.json) |
| [real_a100_shared_routing.json](real_a100_shared_routing.json) | 旧版轮询直接按 Go map 快照顺序取模，出现连续选中同一节点。 | [real_a100_routing_fixed.json](real_a100_routing_fixed.json) |
