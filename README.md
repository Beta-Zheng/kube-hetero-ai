# KubeHetero-AI

KubeHetero-AI 在 Kubernetes 上把推理请求分配给 MetaX C500 和 NVIDIA A100。项目还验证了同一张 GPU 上的在线推理与离线批处理如何共享显存，以及客户端中途断开时如何结算用量。

- [Agent](agent/) 通过 `mx-smi` 或 `pynvml` 采集设备指标，代理 vLLM 的 OpenAI 兼容接口。无 GPU 时可使用 Mock 模式。
- [Gateway](gateway/) 根据模型、显存和节点负载选择后端。Redis Lua 脚本负责预扣与结算，网关将用量写入 PostgreSQL。SSE 断连时优先采用已成功刷新的累计用量，缺少统计时优先数输出 Token ID，最后才按非空增量估算。见 [A100 断连与双副本恢复测试](benchmark/README.md#A100-计量与故障恢复)。
- [Controller](controller/) 根据 KEDA 的扩容信号和 Kueue 的调度结果切换 GPU 用途。`Slot-Bridge`（`SlotLease`）是同步 Kubernetes 调度与远端节点状态的 External Resource Reconciler。
- [Benchmark](benchmark/) 记录单卡吞吐、首 Token 延迟、前缀缓存、故障转移和断连计费的实验结果。

---

## 项目环境与准备

### 1. 基础环境要求

- **控制面（Kubernetes `v1.30+`）**：Go `1.23+`、Python `3.10+`、`uv`、`kubectl`、`helm`、Redis `7.4`、PostgreSQL `16`、Kueue `v0.10.4`、KEDA `v2.16.1`、Prometheus / Grafana（`kube-prometheus-stack`）。
- **推理节点**：
  - 沐曦曦云 C500 64GB（`mx-smi` + `vLLM-MACA`，支持单卡按显存配额划分常驻与弹性两套应用层逻辑容量槽位 `Slot-0` / `Slot-1`，不涉及 MIG/vGPU 硬件切分）。
  - NVIDIA A100 40GB（`nvidia-smi` / `pynvml` + `vLLM`）。
  - 无 GPU 本地开发：可直接使用 `hetero-node-agent` 的 `mock` 模式运行网关与控制面端到端流程。

### 2. 环境配置与部署

所有节点地址、宿主机挂载路径、代理与端点统一通过 [config.env.example](config.env.example) 与 K8s `ConfigMap` 配置：

```bash
# 1. 复制配置模板并填写实际环境与 POSTGRES_PASSWORD
cp config.env.example config.env

# 2. 安装控制面工具链（Go / uv / Python venv）
bash deploy/scripts/setup_dev_toolchain.sh

# 3. 自动创建 postgres-secret 并部署 Redis / PostgreSQL / Kueue / KEDA / Mock GPU Agents / ServiceMonitor
bash deploy/scripts/deploy_runtime_k8s.sh
bash deploy/scripts/verify_runtime.sh

# 4. 编译并部署 Go AI Gateway，运行 E2E 校验
bash deploy/scripts/deploy_gateway.sh
bash deploy/scripts/verify_gateway.sh

# 5. 编译并部署 Slot-Bridge Controller、KEDA ScaledObject、Kueue 离线作业模板
cd controller && CGO_ENABLED=0 go build -o ../bin/controller ./cmd/controller
kubectl apply -f deploy/k8s/05-controller.yaml
kubectl apply -f deploy/keda/01-scaledobject.yaml
kubectl create -f deploy/kueue/02-offline-batch-job.yaml
```

### 3. 测试与集群验证

Python 测试依赖可用 `python -m pip install -r agent/requirements.txt pytest requests` 安装。Linux 上设置 `TEST_REDIS_SERVER` 为 Redis 7.4 可执行文件的绝对路径，才能运行 AOF 进程恢复测试。CI 固定使用 Redis 7.4.12。

```bash
make lint         # Go vet + Python 语法检查
make test-unit    # Agent、实验脚本、网关与控制器单元测试
python benchmark/verify_a100_results.py  # 核对归档清单与可离线验证的结果
make test-race    # Go -race 竞态检测（GitHub Actions CI 自动执行）
make verify-mock  # K8s 集群端到端 Mock 校验（需集群）
make test-chaos   # 慢节点防误熔断 + 切槽窗口竞态探针（需集群）
make bench-plot   # 重新生成 benchmark 图表
```

---

## 仓库目录

```text
kube-hetero-ai/
├── agent/                  # Python: hetero-node-agent（Mock / NVIDIA / MetaX 指标归一化与 vLLM 代理）
├── gateway/                # Go: OpenAI 兼容网关、多因子路由、Redis Lua 原子配额、SSE 计费
├── controller/             # Surge Job 是用于触发 Kueue 抢占的高优先级占位任务（Preemption Placeholder）
├── deploy/                 # K8s 运行时、Kueue、KEDA、Grafana 看板与部署/校验脚本
├── benchmark/              # E2E 验证、真机压测脚本与原始 JSON 结果（benchmark/results/）
├── docs/charts/            # 实验可视化对比图
├── docs/grafana/           # 真机端到端 Grafana 实测截图
├── .github/workflows/      # GitHub Actions CI（lint + test-unit + test-race）
├── Makefile                # 统一测试、集群校验与图表/打包入口
└── config.env.example      # 统一环境变量配置模板
```

---

## 项目实验与实测结果

[实验数据](benchmark/results/)（有效性分类与历史记录说明见[归档索引](benchmark/results/ARCHIVE.md)）包含单卡测试、Mock 集群测试和跨节点测试。下文用 p 表示输入 Token 数，c 表示并发数，TTFT 表示首 Token 延迟，TPOT 表示每个输出 Token 的平均生成时间。

### 实验 1：异构单卡推理性能对比（MetaX C500 64GB vs NVIDIA A100 40GB）

- **测试对象**：`Qwen3.5-9B`（`BF16`）与 `Qwen3.5-4B`（小模型对照），`max_tokens=64`。
- **关键实测数据**：
  - **短文本高并发（`p=181, c=16`）**：C500 输出吞吐 `539.07 tok/s`（TTFT P50 `233.52 ms`、按 `$1.20/hr` 折算成本 `$0.6183/1M Out`）。A100-40GB 吞吐 **`686.04 tok/s`**（TTFT P50 `234.45 ms`、P99 `282.22 ms`、按 `$2.40/hr` 折算 `$0.9718/1M Out`）。
  - **长上下文（`p=3637, c=4`）**：A100-40GB TTFT P50 **`141.36 ms`**、吞吐 **`253.98 tok/s`**（相比 C500 `251.43 ms` / `191.06 tok/s`，首包延迟降 `43.8%`、吞吐高 `32.9%`）。
  - **小模型（`Qwen3.5-4B` on A100-40GB）**：`p=181, c=16` 输出吞吐达 **`1003.00 tok/s`**（TPOT `9.67 ms`，`$0.6647/1M Out`）。
  - **27B 模型的显存占用与吞吐（`Qwen3.8-27B` BF16 vs W8A8 on C500 64GB）**（[real_c500_27b_w8a8.json](benchmark/results/real_c500_27b_w8a8.json)、[real_c500_27b_bf16.json](benchmark/results/real_c500_27b_bf16.json)）：
    - `BF16` 原版权重直接占用 **`50.22 GiB`**，在 `gpu_util=0.95`、`max_model_len=8192/4096` 下均因剩余显存不足以分配 KV/Mamba 状态页而初始化失败。
    - `W8A8` 量化版权重仅占 **`32.8 GiB`**（总显存占 `58,362 / 65,536 MiB`，冷启动 `324.8 s`），`p=219, c=1` TTFT P50 `94.55 ms` / TPOT `30.48 ms`（`31.74 tok/s`）。`p=219, c=4` 输出吞吐 **`102.84 tok/s`**（TTFT P50 `282.98 ms`，`$3.2414/1M Out`）。`p=1263, c=4` 吞吐 `74.40 tok/s`（GPU `89%`, `268 W`）。`p=3675, c=2` 吞吐 `32.90 tok/s`（A100 80GB BF16 已留存旧版初测 [real_a100_80g_qwen38_27b_bf16_e1.json](benchmark/results/real_a100_80g_qwen38_27b_bf16_e1.json)，因缺逐笔实测长度且部分长上下文失败，归档在 [ARCHIVE.md](benchmark/results/ARCHIVE.md) 待按新版脚本重跑）。

![Exp 1 C500 vs A100](docs/charts/exp1_c500_vs_a100.png)

### 实验 2：Prefix Cache 加速与网关策略验证

[双卡实测](benchmark/README.md#c500-与-a100-双节点探测复测requires_cluster)中，网关与 A100 同机，C500 经 SSH 转发。自动路由的 30 个请求均发往 A100。当时 KV 指标名不兼容，不能据此判断 KV 惩罚是否有效。独立控制面的五项消融须按[真机验收条件](benchmark/README.md#真机路由消融的验收条件)重测。

- **Prefix Cache 实测（`Qwen3.5-9B` 首次与重复输入，目标长度 256–6144，p 为实际长度）**：
  - **A100-40GB（经 `hetero-node-agent` 代理）**：`p=199` `61.38 -> 55.11 ms`（`-10.22%`）。`p=1243` `122.76 -> 55.80 ms`（`-54.55%`）。`p=2449` `212.86 -> 60.34 ms`（`-71.65%`）。`p=3655` `294.20 -> 64.85 ms`（**`-77.96%`**）。
  - **C500-64GB（[real_c500_prefill_prefix.json](benchmark/results/real_c500_prefill_prefix.json)）**：`p=205` `45.67 -> 44.38 ms`（`-2.81%`）。`p=1250` `161.74 -> 47.35 ms`（`-70.73%`）。`p=2456` `294.35 -> 60.13 ms`（`-79.57%`）。`p=3662` `403.52 -> 78.72 ms`（**`-80.49%`**）。
- **Gateway E2E 策略校验**（[test_gateway_e2e.py](benchmark/test_gateway_e2e.py)）：双节点 Mock 测试把一个节点的 KV 缓存使用率设为 92%，排队请求数设为 15，检查新请求是否转到另一节点。另一个用例检查网关是否按 27B 模型的量化格式筛选显存。
- **3 节点 C500 真机异构集群联调（1×64GB + 2×32GB）**（[real_3c500_cluster.json](benchmark/results/real_3c500_cluster.json)）：
  - **HA 双副本故障切换**：`2×C500-32GB` 均运行 `Qwen3.5-9B`，中途模拟 `moark-c500-32g-2` 节点故障下线后，`18/18` 请求 **100% 成功**，故障后 `13` 笔请求均自动路由至 `moark-c500-32g-1`。
  - **按显存筛选节点**：混合并发发送 `Qwen3.5-9B`（10 笔）与 `Qwen3.8-27B-W8A8`（6 笔），Gateway 依据 `31.25 GiB` vs `64 GiB` 实时上报显存将 `27B-W8A8` 100% 路由至 `moark-c500-64g`，`9B` 路由至 `32G` 节点，测试期间未发生显存不足错误。

![Exp 2 Prefix Cache](docs/charts/exp2_prefill_prefix_cache.png)

### 实验 3：单卡在离线混部隔离与弹性抢占切换（C500 64GB）

- **对比实验**（[real_c500_exp3_baseline.json](benchmark/results/real_c500_exp3_baseline.json)、[real_c500_exp3_colocation.json](benchmark/results/real_c500_exp3_colocation.json)）：
  - 单实例混跑无隔离：在线 TTFT P99 **`965.59 ms`**（GPU 利用率 `68%`，功耗 `193 W`）。
  - 显存配额隔离（常驻在线实例 `Slot-0` + 离线实例 `Slot-1`）：在线 TTFT P99 降至 **`225.23 ms`**（**降幅 `76.67%`**），总吞吐 `247.6 tok/s`，GPU 利用率提升至 **`87%`**（`54.1/64 GiB`，`211 W`）。
  - 模拟流量高峰抢占回收弹性槽位（`Slot-1`）：切换耗时 **`1.52 s`**，在线吞吐提升至 `229.65 tok/s`。

下图只展示上述 C500 历史负载。显存配额不隔离计算单元。A100 上的旧混部脚本漏计离线收尾时间，相关吞吐数据[已归档待重测](benchmark/results/ARCHIVE.md)。

![Exp 3 Colocation Isolation](docs/charts/exp3_colocation_isolation.png)

### 实验 4：并发配额防透支、流式断连计费与 Spot 故障转移

- **配额预扣与断连结算**（[real_c500_exp4_finops.json](benchmark/results/real_c500_exp4_finops.json)）：50 个并发请求中，19 个成功，31 个返回 HTTP 429。测试结束时余额为 498，已用 1002，冻结额度为 0。另一次测试中，10 条 vLLM SSE 连接有 3 条中途断开，网关为每条断开的连接估算了 4 个输出 Token。
- **Spot 抢占与节点故障转移**（[real_a100_spot_failover.json](benchmark/results/real_a100_spot_failover.json)）：对 A100 上解码中的 `vLLM` 发送 `SIGKILL` 后，主动 `/v1/models` 探测在 **`161.52 ms`** 内检出 `ConnectError`，4 路在途 SSE 在收到 `21` 个 chunk 后于 `475.56–483.92 ms` 内报错中止，杀进程后显存快照由 `33506 MiB` 降至 `6 MiB`。

![Exp 4 Quota and Spot Failover](docs/charts/exp4_quota_and_failover.png)

### 实验 5：K8s 集群故障注入与跨厂商节点故障切换

- **K8s 集群 E2E 与故障注入验证**（`make verify-mock` + `make test-chaos`）：100 个并发请求结束后的配额（`balance=512, used=1488, frozen=0`）、网关在 3 秒内停止向故障 Spot 节点分配请求。慢节点 3 次客户端超时断连均记为 `499 + disconnected=t`（`slow-node` 保持健康、`0 failures`）。`probe_switchover_race.sh` 3 轮抢占切换后均进入 `Online`（`reproduced: false`）。
- **C500 单卡真机端到端验证（`c500-real-0`）**：`vllm-metax 0.26.0`（`Qwen3.5-9B`）经 K8s Gateway 完成 96 次流式并发 + 2 次 SSE 断连（`TTFT P50=164.8 ms`、`P99=412.4 ms`），PG `usage_records` 写入 `109` 条正常（`26269` tokens）+ `2` 条断连（`1207` tokens），Grafana 显示了 6 项指标。
- **MetaX C500 + NVIDIA A100 跨厂商节点故障切换（`c500-real-0` + `a100-real-0`）**：两个节点同时处理推理请求，随后将 `c500-real-0` 置为 `offline`，后续 6 个请求均由 `a100-real-0` 处理（`TTFT 455.9–866.8 ms`），PostgreSQL 按节点和状态记录请求（`a100-real-0` `24` 条、`c500-real-0` `12` 条），Grafana 看板记录双卡监控曲线。

![Grafana C500+A100 Dual Real GPU](docs/grafana/c500-a100-dual-real-2026-12-02.png)

### 补充验证：前缀路由与控制器恢复

[小模型功能回归](benchmark/README.md#A100-图片用量和前缀缓存)覆盖前缀缓存和图片计量。单卡双进程测试验证路由行为，不能推算两张独立显卡的吞吐。

[控制器重启测试](benchmark/results/k3d_kueue_restart.json)使用 k3s 1.31.5 和 Kueue 0.10.2。手动扩容触发抢占，在离线 Pod 尚未退出时终止并重启控制器。控制器沿用原占位 Job，等离线 Pod 退出后才切换上线，抢占次数为 1。缩容后，占位 Job 和 Workload 均已清理，离线 Pod 重新运行。远端 Agent 和网关接口使用 Mock，容器只执行等待命令。该测试未覆盖 KEDA 触发和真实 GPU 释放。

### 实验 6：Qwen4-35B-A3B 在 A100 上的推理性能和 SSE 断连计费

- **测试对象与数据**（[real_a100_qwen4_v2_ablation.json](benchmark/results/real_a100_qwen4_v2_ablation.json)、[real_a100_qwen4_v2_ablation.csv](benchmark/results/real_a100_qwen4_v2_ablation.csv)）：在单张 `NVIDIA A100-SXM4-40GB`（`83 GiB` 宿主机内存）上对比 `vLLM AWQ-W4A16`（`35.5 GiB` 显存，Engram CPU 卸载）、`llama.cpp Q4_K_M`（`24.3 GiB` 显存）与 `llama.cpp BF16`（`31.5 GiB` 显存，`--n-cpu-moe 25` 将部分专家计算卸载到 CPU）。

#### 准确率与吞吐量

同一引擎的配对比较只覆盖 OCRBench 和 GSM8K 各 50 题。llama.cpp Q4_K_M 与 BF16 各答对 100 题中的 90 题，其中各有 1 题只有该配置答对（McNemar 双侧精确检验 p = 1.0000）。这组结果不足以证明量化前后等效，ChartQA 与 MathVista 也缺少 Q4_K_M 对照。

跨引擎比较增加 ChartQA 和 MathVista 各 50 题。vLLM AWQ 答对 173/200，llama.cpp BF16 答对 169/200，其中7 题仅 AWQ 答对，3 题仅 BF16 答对（p = 0.3438）。推理引擎和卸载方式同时变化，无法单独归因于量化。

vLLM AWQ 输入 1024、输出 256，关闭前缀缓存。表中 TTFT 为首 Token 延迟。

| 请求发送速率（请求/s） | 分块配置 | 完成数 | 完成速率（请求/s） | 输出（Token/s） | TTFT P99（ms） |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 默认 | 60 | 0.958 | 245.13 | 446.49 |
| 2 | 默认 | 100 | 1.884 | 482.31 | 512.77 |
| 4 | 1024 | 160 | 3.171 | 811.71 | 8127.30 |
| 4 | 默认 | 160 | 3.645 | 933.18 | 1999.39 |
| 8 | 默认 | 200 | 4.384 | 1122.34 | 16332.74 |

最高输出吞吐对应的完成速率仅为请求发送速率的约 55%。缺少持续运行时的队列变化和延迟目标，不能据此确定可持续服务容量。

#### 长上下文与故障注入

- vLLM AWQ 的 4K 和 16K 档实测平均输入分别为 7774.7 和 30594.3 Token，各命中 3/3。29.5K 档命中 0/3，输入、耗时和吞吐均记为零。汇总文件没有逐次错误原因，该档无法用于性能比较。
- [A100 80GB 独立复测](benchmark/results/real_a100_awq_context.json)按分词结果调整输入。29500 和 30208 Token 各命中 3/3，56000 Token 的 3 次请求均超过 32768 的上下文上限。复测使用文本补全接口，旧实验失败原因仍未知。
- llama.cpp BF16 的 4K 档命中 2/3，最长一档平均输入 44668 Token，命中 2/2。最长一档只有两次试验，无法估计长期失败率。
- 故障注入排错任务中，两种部署各通过 5/5，平均耗时分别为 8.83 s 和 226.59 s，平均生成量分别为 7917.6 和 11015 Token。

#### 网关与计量

32 GB 模拟节点未收到 35B 请求。10 组 4K 前缀的冷、热 TTFT 中位数分别为 690.15 ms 和 259.02 ms。按两项中位数计算降幅约为 62.47%，汇总字段记录 61.51%。缺少逐组样本，待核对聚合方法。

45 笔请求含推理阶段和正文阶段断连各 15 笔。Redis 已用量与 PostgreSQL 用量合计均为 14753 Token，冻结余额为零，A100 最终健康。断连输出按非空增量估算，单个增量可能含多个 Token。两处汇总相同只能证明本次总量一致，无法验证逐笔计量精度或后续版本的故障恢复能力。

![Qwen4 在不同推理配置下的准确率、输入长度和预填充速度](docs/charts/qwen4_v2_ablation_a100.png)

#### 早期单卡测试

[AWQ 吞吐与答题结果](docs/charts/qwen4_awq_a100_benchmark.png)和[BF16 单请求速度与答题对照](docs/charts/qwen4_4bit_vs_bf16_a100.png)使用较小的样本集，每项答题测试只有 5 或 10 题。两张图与上面的配对实验使用不同批次的数据。

在仓库根目录运行 `python benchmark/plot_qwen4.py`，即可从 [AWQ](benchmark/results/real_a100_qwen4_awq_w4a16.json)、[BF16](benchmark/results/real_a100_qwen4_bf16_llamacpp.json) 和 [V2](benchmark/results/real_a100_qwen4_v2_ablation.json) 的 JSON 汇总文件重新生成三张图。脚本依赖 Matplotlib 和 NumPy。
