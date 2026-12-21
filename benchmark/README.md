# Benchmark Suite (`benchmark/`)

本目录包含压测脚本、离线校验工具与原始实验数据。全部有效数据的核验状态见 [实验结果归档索引](results/ARCHIVE.md)。

### 目录结构

- **根目录**：CI 单元测试（`test_*.py`）、实验记录校验（`verify_results.py`）、引擎元数据采集（`engine_metadata.py`）与 GSM8K-50 固定题集（`gsm8k_50_seed42.jsonl`）。
- **`runners/cluster/`**：集群与系统级实验脚本（多节点路由对照、在离线混部、Kueue 抢占、故障切换、计费审计）。
- **`runners/models/`**：单卡模型压测与消融脚本（A100 吞吐、并发断连、Qwen4 / Gemma4 量化与思考预算）。
- **`plot/`**：图表生成脚本（输出至 `docs/charts/`）。
- **`results/`**：已核验的原始 JSON / CSV 实验结果。

---

## A100 流式断连计费对照（2026-12-13）

[逐笔记录](results/real_a100_sse_usage.json) 产自提交 `e289fa3`。实验在单台 Colab A100-SXM4-80GB 上本地运行 Gateway、NVIDIA Agent、vLLM 0.35.0、Redis 7.0.15 与 PostgreSQL 16.16（未经过 Kubernetes），模型为 `Qwen/Qwen2.5-0.5B-Instruct`（服务名 `qwen`）。

分别在开启与关闭节点 `continuous_usage` 下串行发送 12 笔请求（正常结束及收到第 1、8、24 个非空正文增量后主动断连，各重复 3 轮；`temperature=0`、`max_tokens=96`），通过响应头 `X-Request-ID` 核对账单：

| 逐事件累计用量 | 正常结束 | 客户端断开 | 正常扣款 | 断连扣款 | 合计 Token |
| --- | ---: | ---: | ---: | ---: | ---: |
| 开启 | 3 | 9 | 310 | 551 | 861 |
| 关闭 | 3 | 9 | 310 | 524 | 834 |

- **结果**：开启时 9 笔断连账单与客户端末次收到的统计完全一致；关闭时每笔断连少估 3 个输入 Token（输出计数相同）。24 笔账单均为 `SETTLED`（18 笔记为 HTTP 499），Redis 已用量与 PostgreSQL 扣款合计均为 `1695` Token，冻结、待结算与账单积压均为 `0`，节点保持健康。
- **边界**：该差额仅对应当前模型与提示词；此外客户端仍可能在网关已刷新事件但对端尚未读取前断开。
- **附属验证**：
  - 预置错误类型的 `usage_source` 列时迁移检查返回退出码 `3` 并回滚前置 DDL；移除错误列后连续两次迁移成功。
  - 在 Redis DB 2 将已核对记录保留期设为 2 秒，到期后已核对记录清理完毕，未核对记录与活动请求冻结额度（25 Token）保留。
  - 向账单流写入缺少身份字段的异常事件后，网关将其转入死信/隔离流并清空主队列，原 24 条账单不受影响。

## Qwen3-4B 四并发断连计费（2026-12-14）

环境为单台 Colab A100-SXM4-40GB 本地部署 `Qwen/Qwen3-4B`（vLLM 0.35.0，开启 Qwen3 推理解析、`max_model_len=8192`、eager 模式）、NVIDIA Agent 与 Gateway（`569334e`，未经过 Kubernetes）。

- 首轮（`d40b054`，历史文件已清理）全组开启思考导致 16 笔计划正文断连中有 11 笔提前结束，不作为正文断连对照。
- [第二轮记录](results/real_a100_qwen3_4b_sse_phase.json)（`5342c8b`）在正文断连组关闭思考，其余组保持开启；两个断连组分别在第 8 个非空推理或正文增量断开，4 并发覆盖短/长输入：

| 第二轮断连组 | 关闭累计统计（每笔扣款） | 开启累计统计（每笔扣款） |
| --- | ---: | ---: |
| 短输入，推理阶段 | 64 | 49 |
| 短输入，正文阶段 | 64 | 52 |
| 长输入，推理阶段 | 11104 | 4209 |
| 长输入，正文阶段 | 11104 | 4212 |

第二轮共 16 笔正常结束（200）、32 笔断连（499）。开启累计统计的 16 笔断连均与客户端末次统计一致（共扣 `34088` Token）；关闭时依赖字符长度与增量数估算（共扣 `89344` Token，长输入估算 `11096` vs 实际 `4200/4204`，推理组 8 个增量对应上游 9 个输出 Token）。说明缺少累计统计时，字符数与增量数无法替代真实分词。

[综合元数据与账单](results/real_a100_qwen3_4b_sse_metadata.json) 覆盖两轮 96 笔请求，合计扣款 `335573` Token，与 Redis 和 PostgreSQL 账户完全一致，最终冻结与积压均为 `0`。

### 单卡双进程路由对照

在单张 A100-80GB 上运行两个 `Qwen3-4B`（vLLM 0.35.0）进程，各自维护前缀缓存。每组独立启动网关串行发送 12 笔请求（3 篇长文档各 `3929` Token 循环 4 轮，输出 `12` Token）。首次测试（历史文件已清理）暴露出旧版轮询直接按 Go map 遍历顺序取模导致连续命中同一节点；`7f70f42` 改为按节点 ID 排序后，[复测](results/real_a100_routing_fixed.json) 轮询严格交替：

| 网关版本与策略 | TTFT P50 / P95（ms） | 输出吞吐（tok/s） | 重复文档命中原节点 | 引擎前缀缓存命中（Token） |
| --- | ---: | ---: | ---: | ---: |
| `a9aa7e7` auto | 137.10 / 274.17 | 23.50 | 9/9 | 35136 |
| `7f70f42` auto | 136.05 / 245.50 | 23.22 | 9/9 | 35136 |
| `7f70f42` round-robin | 158.09 / 245.85 | 22.48 | 0/9 | 23424 |
| `7f70f42` least-conn | 146.65 / 265.23 | 22.31 | 1/9 | 23424 |

48 笔账单与上游用量全部一致。由于两个进程共享单张物理卡，本测试仅验证路由逻辑，不外推跨机网络开销或独立多卡吞吐。

### Qwen4 AWQ 上下文上限

[复测记录](results/real_a100_awq_context.json) 使用 A100-80GB + vLLM `0.35.0rc1.dev877+g47ef7350b`（Engram CPU 卸载、`max_model_len=32768`、`max_tokens=64`）。通过 `/tokenize` 对齐输入长度后经 `/v1/completions` 执行大海捞针检索：

| 实际输入 Token | HTTP 状态 | 检索命中 | 端到端耗时范围 |
| ---: | --- | --- | --- |
| 29500 | 200 | 3/3 | 2.777–5.005 s |
| 30208 | 200 | 3/3 | 2.790–2.845 s |
| 56000 | 400 | 未生成 | 0.159–0.163 s |

该版本引擎对 `/v1/chat/completions` 报 `requires native chat encoding`，本复测仅验证文本补全路径下的长度上限与检索命中。

### A100 图片用量和前缀缓存

运行 `uv run --with matplotlib python benchmark/plot/plot_a100_inputs.py` 可重绘 [首字延迟与图片计量图](../docs/charts/a100_prompt_accounting.png)。以下两项直连 A100-80GB 上的 vLLM 0.35.0（未经过网关）：

1. **图片 Token 分词**（[real_a100_vision.json](results/real_a100_vision.json)，`Qwen2.5-VL-3B-Instruct`）：网关默认按「文本 20 + 每图 1024」估算，实测 6 组 `/tokenize` 均与生成接口 `usage.prompt_tokens` 一致，但在大图与小图上与固定估算偏差明显，高分辨率变化场景需配置 `TOKENIZER_URLS`：

| 图片尺寸（px） | 网关默认估算 | 实测 Token | 偏差（估算 − 实际） |
| --- | ---: | ---: | ---: |
| 无图 | 20 | 23 | -3 |
| 224×224 | 1044 | 89 | +955 |
| 448×448 | 1044 | 281 | +763 |
| 896×896 | 1044 | 1049 | -5 |
| 1344×1344 | 1044 | 2329 | -1285 |
| 448×448 + 896×896 | 2068 | 1307 | +761 |

2. **Prefix Cache 延迟对比**（[real_a100_prefix_pairs.json](results/real_a100_prefix_pairs.json)，`Qwen3-4B`，关闭思考、`max_tokens=12`）：每档 6 对冷/热请求，36/36 返回 HTTP 200，冷请求缓存命中均为 `0`：

| 输入 Token | 热请求命中 Token | 冷请求中位数（ms） | 热请求中位数（ms） | 逐对降幅中位数 | 中位数相对降幅 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1081–1085 | 1024 | 82.22 | 81.60 | 0.70% | 0.75% |
| 4203–4206 | 4160 | 232.58 | 90.29 | 60.97% | 61.18% |
| 7711–7716 | 7680 | 410.80 | 99.87 | 75.67% | 75.69% |

### A100 计量与故障恢复

网关 `a9aa7e7` + A100-80GB + `Qwen3-4B`，启用 `TOKENIZER_URLS` 与 `BENCH_TOKEN_IDS=1`。两轮各 16 笔正常、32 笔断连（关闭累计用量的 16 笔按分词结果与输出 Token ID 计数）：

| 客户端读取方式 | 扣款合计（Token） | 客户端与账单差异 |
| --- | ---: | --- |
| [逐字节](results/real_a100_tokenizer_bytewise.json)（`BENCH_BYTEWISE=1`） | 114235 | 8 笔带累计用量的长输入断连因读流延迟多计 `9–13` Token |
| [按网络块](results/real_a100_tokenizer_blocks.json)（默认） | 114046 | 48 笔输出 Token ID 数与账单完全一致 |

**数据库停机与双网关重启恢复**：双网关副本各接收 8 笔非流式请求。停用 PostgreSQL 16 期间，16 笔账单暂存 Redis；[第一轮](results/real_a100_replicas.json) 直接恢复数据库，[第二轮](results/real_a100_restart.json) 先强杀两网关再重启数据库与网关。两轮均落库 16 笔、扣款 `422` Token，无重复或丢失，最终冻结与积压均为 `0`（未测试 Redis 故障）。

运行 `python benchmark/verify_results.py` 可离线复核上述四份记录、路由修复复测与 Qwen4 上下文测试。

### 复现方法

`REQUIRES_CLUSTER`：在独立 A100 环境执行 [run_a100_sse_concurrency.py](runners/models/run_a100_sse_concurrency.py)（使用空闲 `tenant-bench` 账户）：

- vLLM 加载 `Qwen/Qwen3-4B`（`--served-model-name qwen --reasoning-parser qwen3 --max-model-len 8192`），Agent 监听 `18001`，Gateway 监听 `18080`，Redis 监听 `6381`，PostgreSQL 本地库 `kha`。
- 设置 `BENCH_KEY` 与 `GPU_MODEL` 后执行：

```bash
uv run --with redis --with psycopg2-binary --with requests python benchmark/runners/models/run_a100_sse_concurrency.py
```

结果默认写入 `/tmp/qwen4-usage.json`（可通过 `RESULT_PATH` 覆盖）。

---

## 路由策略对照（REQUIRES_CLUSTER）

[run_routing_comparison.py](runners/cluster/run_routing_comparison.py) 要求至少两个健康、在线且服务同一模型的后端，并支持 `min_tokens`、`ignore_eos`。有核实单价时通过 `--hourly` 指定全部节点合计每小时费用，省略时成本字段记为 `null`。

```bash
uv run --with httpx python benchmark/runners/cluster/run_routing_comparison.py --url "$GATEWAY_URL" --model "$MODEL" --engine "$ENGINE" --hourly "$TOTAL_USD_PER_HOUR" --cache cold --policy auto --out auto.json
uv run --with httpx python benchmark/runners/cluster/run_routing_comparison.py compare auto.json round-robin.json least-conn.json
```

默认计划速率 `4 req/s`、并发 `4`、共 `32` 笔；对照命令校验配置、节点快照、发送时刻与逐笔 Token 数。引擎缓存命中仅采信 `usage.prompt_tokens_details.cached_tokens`。

### 路由评分与探测延迟

`/admin/backends` 返回 `health_probe_ms`、`tcp_rtt_ms`、生效 `rtt_ms` 及 `rtt_source`：
- Linux 直连非回环 IP 优先采集 `TCP_INFO`；其余情况回退为 HTTP 健康检查耗时，同源样本按 `0.2` 权重做指数平滑。仅 `mode=mock` 使用模拟 RTT。
- 开启 `ROUTING_TRACE=true` 并传入 `--require-trace` 时，响应头 `X-Route-Candidates` 输出各候选节点评分分项（超过 `6144` 字节省略）。

### 真机路由消融的验收条件

两端 Agent 分别运行 `AGENT_MODE=metax` / `nvidia` 并配置 `UPSTREAM_VLLM_URL`。引擎指标拉取失败时 `/metrics` 返回 503，`/health` 恒返回 200；缺有效 KV 样本上报 `NaN`，空缓存上报 `0`。

1. 在独立控制面主机部署网关并开启 `ROUTING_TRACE=true`，确认 `/admin/backends` 中两端 `real_gpu=true` 且 `kv_observed=true`。
2. 固定模型、负载与初始缓存，先跑完整评分基线，再依次将 `ROUTING_OMIT_FACTOR` 设为 `rtt`、`queue`、`kv`、`price`、`prefix` 并传入相同 `--omit`。
3. 六组均启用 `--policy auto --require-trace --require-telemetry`，校验被关闭分项为 `0` 且基线组该分项至少触发一次。
4. 汇总命令：

```bash
uv run --with httpx python benchmark/runners/cluster/run_routing_comparison.py compare baseline.json rtt.json queue.json kv.json price.json prefix.json
```

## 集群实验判定条件（REQUIRES_CLUSTER）

| 实验脚本 | 判定与统计约束 |
| --- | --- |
| [E3 混部](runners/cluster/run_a100_e3_colocation.py) | 预热后计时；在线结束后停止发送离线请求，吞吐分母计入离线收尾耗时 `drain_s`，逐笔核对输入/输出 Token 数。 |
| [E4 Kueue 抢占](runners/cluster/run_e4_kueue_5stage.py) | 使用独立 Deployment 与匹配离线 Job，记录 Suspend、Pod 退出、Agent/Controller 上线、网关就绪与推理成功时刻；缩容后校验离线恢复与 Workload 清理。 |
| [E5 断连计费](runners/cluster/run_gce_gateway_audit_gemma4.py) | 使用干净租户执行预热 1 笔、延迟 10 笔、断连/正常 15 笔、图片 5 笔；客户端提前停读导致的状态差异单列报告。 |
| [E6 计划下线](runners/cluster/run_e6_failover.py) | 多节点同模型轮询，经 Agent 变更后端接流状态；仅统计观测下线后发起的切换请求，并校验恢复回流。不覆盖进程崩溃或断网。 |

---

## Gemma-4-26B-A4B-it 输出上限复测

单张 A100-80GB 运行 [GSM8K-50](gsm8k_50_seed42.jsonl)（并发 `8`、`temperature=0`、`max_model_len=16384`），按 `4096 开 -> 8192 开 -> 2048 开 -> 2048 关` 顺序执行，结果存于 [real_a100_80g_gemma4_budget.json](results/real_a100_80g_gemma4_budget.json)（未清空前缀缓存，不比较冷启动延迟）：

| 思考模式 | 最大输出 Token | 正确 | 达到上限截断 | 正常结束但答错 |
| --- | ---: | ---: | ---: | ---: |
| 关 | 2048 | 50 | 0 | 0 |
| 开 | 2048 | 22 | 28 | 0 |
| 开 | 4096 | 27 | 23 | 0 |
| 开 | 8192 | 32 | 18 | 0 |

仅对 `finish_reason=stop` 且末行匹配 `FINAL: <number>` 的回答判分。`4096` 与 `8192` 相比 `2048` 分别多答对 5 题和 10 题，原正确 22 题无回退。复现命令（`REQUIRES_CLUSTER`，本机 vLLM 监听 `18003`）：

```bash
uv run --with requests python benchmark/runners/models/run_gsm8k_budget.py --output gemma-budget.json
```

---

## C500 与 A100 双节点探测复测（REQUIRES_CLUSTER）

[real_c500_a100_qwen38_probe_comparison.json](results/real_c500_a100_qwen38_probe_comparison.json) 覆盖 C500（vLLM 0.28.0）与 A100（vLLM `0.35.0rc1.dev877+g47ef7350b`）上的 `Qwen3.8-27B`。网关部署在 A100 节点，访问 C500 经 Windows SSH 转发，延迟含跨网开销，不作单卡速度对比。

### C500 计划下线

探测间隔 `1000 ms`、单请求超时 `1200 ms`。新版（`639199e`）改为并发读取健康与指标并在明确离线/未就绪时立即摘流：

| 网关版本 | 观测到下线 | 下线至首笔切换完成 | 恢复至重新就绪 | 成功请求 |
| --- | ---: | ---: | ---: | ---: |
| `f55b001`（串行探测） | 3093 ms | 4216 ms | 3059 ms | 22/22 |
| `639199e`（并发探测 + 立即摘流） | 915 ms | 1978 ms | 878 ms | 21/21 |

每版执行一次 [E6](runners/cluster/run_e6_failover.py)：下线后 8 笔请求均切往 A100，恢复后 6 笔中有 3 笔回流 C500。

### 预热后的混合请求

使用 [run_routing_comparison.py](runners/cluster/run_routing_comparison.py) 预热 6 个前缀后发送 30 笔请求（短输入 181、长输入 2377、输出固定 48 Token）。新版轮询 `30/30` 保留双候选（旧版仅 `22/30`）：

```bash
uv run --with httpx python benchmark/runners/cluster/run_routing_comparison.py --url "$GATEWAY_URL" --engine "$ENGINE" --model Qwen3.8-27B --cache warm --policy round-robin --requests 30 --prefixes 3 --short-repeats 12 --repeats 256 --rate 1.5 --concurrency 4 --tokens 48 --require-trace --out round-robin.json
```

| 策略 | A100 请求 | C500 请求 | TTFT P50（ms） | TTFT P95（ms） |
| --- | ---: | ---: | ---: | ---: |
| round-robin | 15 | 15 | 1247 | 1907 |
| auto | 30 | 0 | 994 | 1118 |
| least-conn | 18 | 12 | 1123 | 1813 |

由于 A100 平滑探测 RTT 为 `17 ms`、C500 经 SSH 转发为 `518 ms`，`auto` 策略将全部请求路由至 A100。

### 账单复核

4 个独立租户共结算 187 笔（含 24 笔预热），冻结与待结算均为 `0`；163 笔非预热请求按 `(request_id, node, prompt_tokens, output_tokens)` 生成 SHA-256 摘要，可通过 `python benchmark/verify_results.py` 离线复核。
