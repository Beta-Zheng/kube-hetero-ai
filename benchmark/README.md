# Benchmark Suite (`benchmark/`)

本目录包含四类实验脚本和结果。
1. 异构单卡画像（A100 vs C500）
2. 异构路由策略与 Prefix Cache 加速对照
3. 在离线混部与 KEDA + Kueue 弹性抢占
4. 并发配额防透支与 Spot 故障转移

## A100 流式断连计费对照（2026-12-13）

[逐笔记录](results/real_a100_sse_usage.json)来自提交 `e289fa3`。同一台 Colab A100-SXM4-80GB 上运行 Gateway、NVIDIA Agent、vLLM 0.35.0、Redis 7.0.15 和 PostgreSQL 16.16。服务仅监听本机地址，未经过 Kubernetes。模型为 Qwen/Qwen2.5-0.5B-Instruct，服务名为 `qwen`。

先开启节点的 `continuous_usage`，再关闭。每组串行发送 12 笔请求，按正常结束、收到第 1、8、24 个非空正文增量后断开连接的顺序重复三次。每组的 n 从 0 到 11，提示词为 `List the numbers 1 through 100 in order, explain each number. Trial {n}.`。温度为 0，最大输出为 96 Token。用响应头 `X-Request-ID` 查询账单。

| 逐事件累计用量 | 正常结束 | 客户端断开 | 正常扣款 | 断连扣款 | 合计 Token |
| --- | ---: | ---: | ---: | ---: | ---: |
| 开启 | 3 | 9 | 310 | 551 | 861 |
| 关闭 | 3 | 9 | 310 | 524 | 834 |

开启时，9 笔断连账单的输入和输出用量均与客户端最后收到的统计一致。关闭时，每笔断连少估 3 个输入 Token，输出计数相同。样本只覆盖该模型和提示词，不能据此给其他模型加固定补偿。客户端仍可能在网关写出后、实际收到事件前断开。

24 笔账单均为 `SETTLED`，其中 18 笔记为 499。两组共用账户，JSON 中 `fallback` 下的账户快照、行数和扣款为两组累计值。Redis 已用量与 PostgreSQL 扣款均为 1695 Token，冻结、待结算和待写账单均为零，节点健康。

另用测试数据验证了以下行为。

- 在旧表预置错误类型的 `usage_source`，迁移检查退出码为 3，前面的新增列均已回滚。移除错误列后连续两次执行迁移均成功。
- 在隔离的 Redis DB 2 中将已核对记录保留期设为 2 秒。到期后已核对的事件和请求消失，未核对记录仍在，活动请求的冻结额度保持 25 Token。
- 在上述 24 笔账单写入后，向账单流插入一条缺少身份字段的测试事件。网关将其移到隔离流，原流清空，账单行数仍为 24。

## Qwen3-4B 四并发断连计费（2026-12-14）

在单台 Colab NVIDIA A100-SXM4-40GB 上运行 Qwen/Qwen3-4B、vLLM 0.35.0、NVIDIA Agent 和网关。vLLM 开启 Qwen3 推理解析，最大上下文 8192，显存比例 0.55，使用 eager 模式。客户端和服务都在同一台机器上。网关与 Agent 取自 `569334e`，两轮只调整测试脚本。未经过 Kubernetes。

[首轮原始记录](results/real_a100_qwen3_4b_sse_baseline.json)使用 `d40b054`。所有组均启用推理，16 笔计划在正文阶段断开的请求中，11 笔在到达断连位置前已结束，脚本按预期报错。这轮共有 48 条账单、166228 个扣款 Token，不能当作完整的正文断连对照。

[第二轮原始记录](results/real_a100_qwen3_4b_sse_phase.json)使用 `5342c8b`。只在正文断连组禁用推理。推理断连组与正常结束组仍启用推理。正常结束指收到了 `[DONE]`，包含达到 768 Token 输出上限的情况。两个断连组分别按第 8 个非空推理或正文增量断开。每组四并发，按短输入、长输入两个条件重复。比较时使用相同输入和相同阶段，不能把两种推理设置混作同一个请求。

| 第二轮断连组 | 关闭累计统计时每笔扣款 | 开启累计统计时每笔扣款 |
| --- | ---: | ---: |
| 短输入，推理 | 64 | 49 |
| 短输入，正文 | 64 | 52 |
| 长输入，推理 | 11104 | 4209 |
| 长输入，正文 | 11104 | 4212 |

第二轮 16 笔正常结束、32 笔断连，账单分别记为 200 和 499。开启累计统计的 16 笔断连均与客户端最后收到的输入、输出统计一致。关闭时 16 笔断连共扣 89344 Token，开启时共扣 34088 Token。长输入估算为 11096，实际报告为 4200 或 4204。输出也有差异，推理组 8 个非空增量对应上游 9 个输出 Token。这些差额只适用于本次模型和请求。没有累计统计时，字符数和增量数均不能替代模型分词结果。

[环境、延迟指标和账单](results/real_a100_qwen3_4b_sse_metadata.json)覆盖两轮。第二轮扣款 169345 Token，两轮 96 个不同请求的扣款合计 335573 Token，与 Redis 已用额度、PostgreSQL 账户一致。最终冻结、待结算和账单积压均为零，节点健康。网关记录首个有效增量 96 次、首次推理 80 次、首次正文 28 次。两类内容可以出现在同一请求中，样本数不能相加。客户端与网关同机，本次结果不能证明跨网络断连时客户端一定收到最后一次刷新。

### A100 计量与故障恢复

网关版本 `a9aa7e7`，A100-SXM4-80GB，vLLM 0.35.0，Qwen3-4B。两轮均启用 `TOKENIZER_URLS` 和 `BENCH_TOKEN_IDS=1`。长输入按是否启用推理分别计为 4200、4204 Token。每轮 16 笔正常结束、32 笔断连。关闭累计用量的 16 笔断连按分词结果和输出 ID 计费。

| 客户端读取方式 | 扣款合计（Token） | 客户端与账单差异 |
| --- | ---: | --- |
| [逐字节](results/real_a100_tokenizer_bytewise.json)，`BENCH_BYTEWISE=1` | 114235 | 16 笔带累计用量的断连中，8 笔长输入多计 9 至 13 Token。未单独记录输出 ID 数 |
| [按网络块](results/real_a100_tokenizer_blocks.json)，默认 | 114046 | 48 笔输出 ID 数均与账单一致 |

逐字节读取首个事件中的输入 ID 可能延迟客户端断连。网关按成功刷新的事件结算，无法确认客户端读到了哪些事件。两轮生成长度也可能不同，不能用扣款总额之差计算断连误差。

故障测试使用另一个租户，两个网关进程各接收 8 笔非流式请求。停用测试库 PostgreSQL 16 后，Redis 暂存 16 笔账单。[第一轮](results/real_a100_replicas.json)直接恢复数据库。[第二轮](results/real_a100_restart.json)先强制退出两个网关，确认 16 笔仍在队列中，再启动数据库和两个网关。每轮扣款 422 Token，按请求 ID 核对上游用量与账单，未发现重复或缺失。最终两个租户的冻结、待结算和积压均为零。所有进程在同一实例上运行，未测试 Redis 故障。

在仓库根目录运行 `python benchmark/verify_a100_results.py` 可离线复核这四份记录。

### 复现方法

`REQUIRES_CLUSTER` 在独立的 A100 测试环境执行 [run_a100_sse_concurrency.py](run_a100_sse_concurrency.py)。脚本会重新注册节点 `a100` 并改变其逐事件统计选项，结束后保持开启。使用空闲的 `tenant-bench` 账户，避免其他请求影响余额核对。

- vLLM 加载 `Qwen/Qwen3-4B`，参数为 `--served-model-name qwen --reasoning-parser qwen3 --max-model-len 8192`。NVIDIA Agent 在本机 18001 端口代理该模型，网关监听 18080。
- Redis 使用本机 6381 端口，PostgreSQL 通过本地套接字连接数据库 `kha`，用户为 `root`。设置环境变量 `BENCH_KEY` 为测试租户密钥，`GPU_MODEL` 为实际 GPU 对应的定价表型号。
- 在仓库根目录运行 `uv run --with redis --with psycopg2-binary --with requests python benchmark/run_a100_sse_concurrency.py`。结果默认写入 `/tmp/qwen4-usage.json`，可用 `RESULT_PATH` 指定新文件。

脚本先关闭再开启逐事件统计。每种配置都测短输入和重复 320 次填充句的长输入。每组并发 4 笔，分别在第 8 个推理增量、第 8 个正文增量断连，或等待正常结束。共计划 48 笔。每组保存客户端统计和账单，最后检查断连位置、账单状态、扣款、余额与积压。若模型没有生成足够的推理或正文增量，核对会报错。中间结果不能当作完整测试报告。

## 路由策略对照（REQUIRES_CLUSTER）

[请求回放脚本](run_routing_comparison.py) 要求至少两个健康、在线、已就绪且声明提供目标模型的后端。使用独立测试网关和支持 `min_tokens`、`ignore_eos` 的推理引擎。设置 `BENCH_KEY`、网关地址、模型名、引擎版本和全部节点的合计每小时美元费用。单台 A100 无法验证多节点分配效果。

每次运行前恢复相同的网关路由状态和空引擎缓存。脚本不清理缓存。冷启动组直接发送请求，同组后续请求可能复用前缀。预热组先按当前策略发送每个前缀各一次，预热请求不计入统计。每种缓存条件分别运行三种策略，以下为冷启动组的单次命令和对照命令。

```bash
uv run --with httpx python benchmark/run_routing_comparison.py --url "$GATEWAY_URL" --model "$MODEL" --engine "$ENGINE" --hourly "$TOTAL_USD_PER_HOUR" --cache cold --policy auto --out auto.json
uv run --with httpx python benchmark/run_routing_comparison.py compare auto.json round-robin.json least-conn.json
```

默认每秒计划发送 4 笔，最多 4 笔在途，共 32 笔。检查 `sent_ms` 与 `due_ms` 之差判断排队情况。对照命令检查配置、首尾节点信息、计划到达时间和逐笔输入输出 Token 数。请求失败或输出长度不符时保留明细，不纳入完整对照。引擎版本、实际缓存初始状态及节点价格需由操作者核实。

TTFT 从实际发出请求计到首个推理、正文或工具增量。分位数取向上取整的样本排名。吞吐和每百万输出 Token 成本使用整组耗时与成功请求的上游输出量。按发出顺序统计相同前缀与上一次分配到同一节点的次数。引擎缓存统计仅采用 `usage.prompt_tokens_details.cached_tokens`，没有上报时结果为 null，不能用节点复用次数代替。
