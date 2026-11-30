# KubeHetero-AI

面向 **MetaX C500 与 NVIDIA A100** 异构算力的 Kubernetes 推理网关、单卡混部调度原型与 FinOps 计量实验项目。

本项目聚焦验证四个具体工程问题：

1. **异构节点统一接入（`agent/`）**：通过轻量 `hetero-node-agent` 统一采集 MetaX `mx-smi` 与 NVIDIA `pynvml` 指标，反向代理 `vLLM` OpenAI SSE 接口（支持无卡 `mock` 联调）。
2. **智能路由与 Token 级防超卖计量（`gateway/`）**：基于 Go + Redis Lua + PostgreSQL 验证硬件规格/量化亲和过滤、多因子打分路由、并发配额原子预扣与 SSE 断连按实发 Token 结算。
3. **单卡双槽位混部与 K8s 弹性抢占（`controller/` + `deploy/`）**：在 Kubernetes 上结合 `Kueue + KEDA + Slot-Bridge Controller` 编排离线批处理作业与在线槽位扩缩抢占。
4. **单卡真机基准与故障观测（`benchmark/`）**：在 MoArk C500（64GB）与 Colab A100（40GB）上完成单卡对照压测、Prefix Cache 收益测量与进程强杀观测。

---

## 项目环境与准备

### 1. 基础环境要求

- **控制面（Kubernetes `v1.30+`）**：Go `1.23+`、Python `3.10+`、`uv`、`kubectl`、`helm`、Redis `7.4`、PostgreSQL `16`、Kueue `v0.10.4`、KEDA `v2.16.1`、Prometheus / Grafana（`kube-prometheus-stack`）。
- **推理节点**：
  - 沐曦曦云 C500 64GB（`mx-smi` + `vLLM-MACA`，支持单卡划分逻辑双槽位）。
  - NVIDIA A100 40GB（`nvidia-smi` / `pynvml` + `vLLM`）。
  - 无 GPU 本地开发：可直接使用 `hetero-node-agent` 的 `mock` 模式跑通控制面全链路。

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

### 3. 本地单元测试与绘图

```bash
cd gateway && go test -v ./...
cd controller && go test -v ./...
uv run --with matplotlib python benchmark/plot_charts.py
```

---

## 仓库目录

```text
kube-hetero-ai/
├── agent/                  # Python: hetero-node-agent（Mock / NVIDIA / MetaX 指标归一化与 vLLM 代理）
├── gateway/                # Go: OpenAI 兼容网关、多因子路由、Redis Lua 防超卖、SSE 计量
├── controller/             # Go: Slot-Bridge Controller（衔接 KEDA ScaledObject / Kueue Job 与 Slot-1）
├── deploy/                 # K8s 运行时、Kueue、KEDA、Grafana 看板与自动化部署脚本
├── benchmark/              # E2E 验证、真机压测脚本与原始 JSON 结果（benchmark/results/）
├── docs/charts/            # 实验可视化对比图
└── config.env.example      # 统一环境变量配置模板
```

---

## 项目实验与实测结果

以下结果均基于控制面 K8s 联调及 MoArk C500 64GB / Colab A100 40GB 单卡真机实测（原始数据见 [benchmark/results/](benchmark/results/)）：

### 实验 1：异构单卡推理画像（MetaX C500 64GB vs NVIDIA A100 40GB）

- **测试对象**：`Qwen3.5-9B`（`BF16`）与 `Qwen3.5-4B`（分级轻量模型对照），`max_tokens=64`。
- **关键实测数据**：
  - **短文本高并发（`p=256, c=16`）**：C500 输出吞吐 `539.07 tok/s`（TTFT P50 `233.52 ms`、按 `$1.20/hr` 折算成本 `$0.6183/1M Out`）；A100-40GB 吞吐 **`686.04 tok/s`**（TTFT P50 `234.45 ms`、P99 `282.22 ms`、按 `$2.40/hr` 折算 `$0.9718/1M Out`）。
  - **长上下文（`p=6144, c=4`）**：A100-40GB TTFT P50 **`141.36 ms`**、吞吐 **`253.98 tok/s`**（相比 C500 `251.43 ms` / `191.06 tok/s`，首包延迟降 `43.8%`、吞吐高 `32.9%`）。
  - **分级小模型（`Qwen3.5-4B` on A100-40GB）**：`p=256, c=16` 输出吞吐达 **`1003.00 tok/s`**（TPOT `9.67 ms`，`$0.6647/1M Out`）。
  - **大参数量化亲和（`Qwen3.8-27B` BF16 vs W8A8 on C500 64GB）**（[real_c500_27b_w8a8.json](benchmark/results/real_c500_27b_w8a8.json)、[real_c500_27b_bf16.json](benchmark/results/real_c500_27b_bf16.json)）：
    - `BF16` 原版权重直接占用 **`50.22 GiB`**，在 `gpu_util=0.95`、`max_model_len=8192/4096` 下均因剩余显存不足以分配 KV/Mamba 状态页而初始化失败；
    - `W8A8` 量化版权重仅占 **`32.8 GiB`**（总显存占 `58,362 / 65,536 MiB`，冷启动 `324.8 s`），`p=256, c=1` TTFT P50 `94.55 ms` / TPOT `30.48 ms`（`31.74 tok/s`）；甜点并发 `p=256, c=4` 输出吞吐 **`102.84 tok/s`**（TTFT P50 `282.98 ms`，`$3.2414/1M Out`）；`p=2048, c=4` 吞吐 `74.40 tok/s`（GPU `89%`, `268 W`）；`p=6144, c=2` 吞吐 `32.90 tok/s`（Colab A100 80GB 待补测 BF16 对照）。

![Exp 1 C500 vs A100](docs/charts/exp1_c500_vs_a100.png)

### 实验 2：Prefix Cache 加速与网关策略验证

- **Prefix Cache 实测（`Qwen3.5-9B` 冷/热对比，`p=256–6144`）**：
  - **A100-40GB（经 `hetero-node-agent` 代理）**：`p=256` `61.38 -> 55.11 ms`（`-10.22%`）；`p=2048` `122.76 -> 55.80 ms`（`-54.55%`）；`p=4096` `212.86 -> 60.34 ms`（`-71.65%`）；`p=6144` `294.20 -> 64.85 ms`（**`-77.96%`**）。
  - **C500-64GB（[real_c500_prefill_prefix.json](benchmark/results/real_c500_prefill_prefix.json)）**：`p=256` `45.67 -> 44.38 ms`（`-2.81%`）；`p=2048` `161.74 -> 47.35 ms`（`-70.73%`）；`p=4096` `294.35 -> 60.13 ms`（`-79.57%`）；`p=6144` `403.52 -> 78.72 ms`（**`-80.49%`**）。
- **Gateway E2E 策略校验**（[test_gateway_e2e.py](benchmark/test_gateway_e2e.py)）：在 Mock 双节点上验证了 KV 高水位溢出路由（`0.92` 触发切流）与 27B 模型显存/量化亲和过滤。
- **3 节点 C500 真机异构集群联调（1×64GB + 2×32GB）**（[real_3c500_cluster.json](benchmark/results/real_3c500_cluster.json)）：
  - **HA 双副本无感切流**：`2×C500-32GB` 同跑 `Qwen3.5-9B`，中途强杀 `moark-c500-32g-2` 后，`18/18` 请求 **100% 成功**，故障后 `13` 笔请求全部秒级无缝切流至 `moark-c500-32g-1`。
  - **64G vs 32G 显存分级亲和**：混合并发发送 `Qwen3.5-9B`（10 笔）与 `Qwen3.8-27B-W8A8`（6 笔），Gateway 依据 `31.25 GiB` vs `64 GiB` 实时上报显存将 `27B-W8A8` 100% 路由至 `moark-c500-64g`，`9B` 路由至 `32G` 节点，零 OOM。

![Exp 2 Prefix Cache](docs/charts/exp2_prefill_prefix_cache.png)

### 实验 3：单卡双槽位混部隔离与弹性让渡（C500 64GB）

- **对比实验**（[real_c500_exp3_baseline.json](benchmark/results/real_c500_exp3_baseline.json)、[real_c500_exp3_colocation.json](benchmark/results/real_c500_exp3_colocation.json)）：
  - 单槽混跑无隔离：在线 TTFT P99 **`965.59 ms`**（GPU 利用率 `68%`，功耗 `193 W`）。
  - 双槽显存隔离（`Slot-0` 在线 + `Slot-1` 离线）：在线 TTFT P99 降至 **`225.23 ms`**（**降幅 `76.67%`**），总吞吐 `247.6 tok/s`，GPU 利用率提升至 **`87%`**（`54.1/64 GiB`，`211 W`）。
  - 模拟潮汐高峰回收 `Slot-1`：切换耗时 **`1.52 s`**，在线吞吐提升至 `229.65 tok/s`。

### 实验 4：Token 防超卖、流式断连计量与进程强杀观测

- **防超卖与断连结算**（[real_c500_exp4_finops.json](benchmark/results/real_c500_exp4_finops.json)）：50 并发紧配额压测下 `19` 成功 / `31` 拦截（`429`），**余额超卖误差 `0`**；10 路真实 `vLLM` SSE 流 30% 中途断连均按实发 Token（`[4, 4, 4]`）精准结算。
- **Spot 强杀容灾观测**（[real_a100_spot_failover.json](benchmark/results/real_a100_spot_failover.json)）：对 A100 上解码中的 `vLLM` 发送 `SIGKILL` 后，主动 `/v1/models` 探测在 **`161.52 ms`** 内检出 `ConnectError`，4 路在途 SSE 在收到 `21` 个 chunk 后于 `475.56–483.92 ms` 内干净收敛，显存 `33506 -> 6 MiB` 秒级释放。
