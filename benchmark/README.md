# Benchmark Suite (`benchmark/`)

对应方案第 6 节的 4 组标准化对照压测脚本与图表生成工具（待 Week 2/3 实现）：
1. 异构单卡画像（A100 vs C500）
2. 异构路由策略与 Prefix Cache 加速对照
3. 在离线混部与 KEDA + Kueue 弹性抢占
4. 高并发防超卖与 Spot 断连容灾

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

## Qwen3-4B 并发断连测试（待真机验证）

`REQUIRES_CLUSTER` 在独立的 A100 测试环境执行 [run_a100_sse_concurrency.py](run_a100_sse_concurrency.py)。脚本会重新注册节点 `a100` 并改变其逐事件统计选项，结束后保持开启。使用空闲的 `tenant-bench` 账户，避免其他请求影响余额核对。

- vLLM 加载 `Qwen/Qwen3-4B`，参数为 `--served-model-name qwen --reasoning-parser qwen3 --max-model-len 8192`。NVIDIA Agent 在本机 18001 端口代理该模型，网关监听 18080。
- Redis 使用本机 6381 端口，PostgreSQL 通过本地套接字连接数据库 `kha`，用户为 `root`。设置环境变量 `BENCH_KEY` 为测试租户密钥。
- 在仓库根目录运行 `uv run --with redis --with psycopg2-binary --with requests python benchmark/run_a100_sse_concurrency.py`。结果默认写入 `/tmp/qwen4-usage.json`，可用 `RESULT_PATH` 指定新文件。

脚本先关闭再开启逐事件统计。每种配置都测短输入和重复 320 次填充句的长输入。每组并发 4 笔，分别在第 8 个推理增量、第 8 个正文增量断连，或等待正常结束。共计划 48 笔。每组保存客户端统计和账单，最后检查断连位置、账单状态、扣款、余额与积压。若模型没有生成足够的推理或正文增量，核对会报错。中间结果不能当作完整测试报告。
