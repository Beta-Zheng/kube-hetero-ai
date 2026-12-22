# KubeHetero-AI

从旧集群升级前请先阅读[接口、资源与账单列迁移说明](deploy/migrations/README.md)。

## 项目说明

KubeHetero-AI 是一个基于 Kubernetes 的异构 GPU 推理调度与计量项目，面向以下三个工程场景：

1. **异构节点路由**：统一采集 MetaX C500 与 NVIDIA A100 的设备及 vLLM 运行指标；网关按模型显存门槛过滤候选节点，再综合 RTT、队列深度、KV Cache 使用率、前缀亲和与卡型单价打分选路。
2. **在离线混部与弹性抢占**：常驻后端服务在线请求，弹性后端按需参与在线推理；负载上升时由 KEDA 调高 `online-capacity` Deployment 的期望副本数，`GPUAllocation` 控制器响应扩容需求，通过 Kueue 暂停离线 Job 并在 Pod 退出后允许远端后端接收在线请求，缩容时先排空在途请求。启用 Agent 托管模式后，控制器还需确认显存释放才能归还配额。详见[推理引擎生命周期管理](controller/README.md#推理引擎生命周期管理)。
3. **并发配额控制与 SSE 断连计费**：使用 Redis Lua 脚本完成 Token 预扣与结算并异步写入 PostgreSQL，避免并发超扣；客户端主动断连记为 HTTP `499`、在独立后台上下文完成退费结算，且不计入上游节点故障。

### 核心模块

- [Agent](agent/)：通过 `mx-smi` / `pynvml` 采集 GPU 和 vLLM 指标并暴露统一格式的 `/metrics`，代理 OpenAI 兼容接口。外部推理服务模式下，Agent 探测并转发请求。Agent 托管模式下，Agent 还负责启动、预热和停止本地推理引擎。无真实 GPU 时可使用 Mock 模式。
- [Gateway](gateway/)：OpenAI 兼容推理网关，通过 Kubernetes Watch 同步 `GPUAllocation` 弹性节点；内置多因子路由评分、Redis Lua 配额计费与 SSE 断连结算（优先取已返回的累计用量，缺失时按输出 Token ID 计数，最后回退到非空增量估算，见 [A100 计量与故障恢复](benchmark/README.md#A100-计量与故障恢复)）。
- [Controller](controller/)：`GPUAllocation` 控制器（External Resource Reconciler），协调 KEDA 扩缩容、Kueue 抢占与远端节点在线/离线状态切换，并检查所有就绪 Gateway 副本状态一致。
- [Benchmark](benchmark/)：单卡基准、路由策略对照、混部抢占、故障转移与断连计费的压测脚本、实验记录校验工具及原始数据。

### 仓库目录

```text
kube-hetero-ai/
├── agent/                  # Python: 异构节点 Agent（Mock / NVIDIA / MetaX 指标采集与 vLLM 代理）
├── gateway/                # Go: 推理网关（多因子路由、Redis Lua 配额、SSE 断连计费、Watch 同步）
├── controller/             # Go: GPUAllocation 控制器（KEDA/Kueue 抢占编排与多副本状态同步检查）
├── deploy/                 # K8s 运行时、Kueue、KEDA、Grafana 看板与部署/校验脚本
├── benchmark/              # 压测脚本（runners/）、绘图脚本（plot/）、离线校验与原始数据（results/）
├── docs/experiments/       # 按专题拆分的实验记录
├── docs/charts/            # 实验图表
├── docs/grafana/           # Grafana 监控截图
├── .github/workflows/      # GitHub Actions CI（lint + test-unit + test-race + 结果校验）
├── Makefile                # 测试、集群校验与绘图入口
└── config.env.example      # 环境变量模板
```

---

## 环境准备

### 1. 基础依赖

- **控制面（Kubernetes `v1.30+`）**：Go `1.23+`、Python `3.10+`、`uv`、`kubectl`、`helm`、Redis `7.4`、PostgreSQL `16`、Kueue `v0.10.4`、KEDA `v2.16.1`、Prometheus / Grafana（`kube-prometheus-stack`）。
- **推理节点**：
  - MetaX C500 64GB / 32GB（`mx-smi` + `vLLM-MACA`，实验中的常驻与弹性后端是两个服务实例，Controller 不划分显存或算力）。
  - NVIDIA A100 40GB / 80GB（`nvidia-smi` / `pynvml` + `vLLM`）。
  - 本地无 GPU 开发：使用 `hetero-node-agent` 的 `mock` 模式即可运行网关与控制面端到端流程。

### 2. 配置与部署

节点地址、挂载路径、代理、压测密钥与路由策略参数统一通过 [config.env.example](config.env.example) 与 K8s `ConfigMap` 配置：

```bash
# 1. 复制模板并填写环境参数与 POSTGRES_PASSWORD
cp config.env.example config.env

# 2. 安装控制面工具链（Go / uv / Python venv）
bash deploy/scripts/setup_dev_toolchain.sh

# 3. 部署 Redis / PostgreSQL / Kueue / KEDA / Mock Agents / ServiceMonitor
bash deploy/scripts/deploy_runtime_k8s.sh
bash deploy/scripts/verify_runtime.sh

# 4. 编译并部署 Gateway，运行端到端校验
bash deploy/scripts/deploy_gateway.sh
bash deploy/scripts/verify_gateway.sh

# 5. 编译并部署 GPUAllocation Controller、KEDA ScaledObject 与 Kueue 离线作业模板
cd controller && CGO_ENABLED=0 go build -o ../bin/controller ./cmd/controller
kubectl apply -f deploy/k8s/05-controller.yaml
kubectl apply -f deploy/keda/01-scaledobject.yaml
kubectl create -f deploy/kueue/02-offline-batch-job.yaml
```

### 3. 本地测试与集群校验

Python 测试依赖：`python -m pip install -r agent/requirements.txt pytest requests`。Linux 环境下设置 `TEST_REDIS_SERVER` 为 Redis 7.4 可执行文件绝对路径即可执行 AOF 进程恢复测试（CI 固定使用 Redis 7.4.12）。

```bash
make lint                                # Go vet + Python 语法检查
make test-unit                           # Agent、Benchmark、Gateway 与 Controller 单测
python benchmark/verify_results.py       # 实验记录校验（核对归档索引与核心实验结果）
make test-race                           # Go -race 竞态检测（CI 自动执行）
make verify-mock                         # K8s 集群端到端 Mock 校验（需集群）
make test-chaos                          # 慢节点防误熔断与状态切换竞态测试（需集群）
make bench-plot                          # 从 benchmark/results/ 重新生成图表
```

---

## 实验记录

实验详情按专题拆分至 `docs/experiments/`，原始数据状态见 [实验结果归档索引](benchmark/results/ARCHIVE.md)，A100 计量与路由测试记录见 [benchmark/README.md](benchmark/README.md)。

| 专题文档 | 实验范围 | 环境 | 主要结论 |
| :--- | :--- | :--- | :--- |
| [异构单卡性能与路由](docs/experiments/01-hetero-inference-and-routing.md) | 实验 1–2：C500 vs A100、Prefix Cache、3 节点 C500 联调 | 真机（C500、A100）+ Mock | `Qwen3.5-9B` 短文本高并发 A100 `686.04` vs C500 `539.07 tok/s`；长前缀缓存降 TTFT `77.96%–80.49%`；3 节点按显存过滤 `27B-W8A8` 零 OOM，故障切换 `18/18` 成功 |
| [混部、计量与故障注入](docs/experiments/02-colocation-metering-and-chaos.md) | 实验 3–5：在离线混部、并发配额控制、Spot 抢占、集群故障注入与控制器恢复 | 真机（C500、A100）+ K8s | 显存隔离使在线 TTFT P99 降 `76.67%`，抢占切换 `1.52 s`；高并发配额冻结归零；Spot `SIGKILL` `161.52 ms` 检出；C500 下线后流量全切 A100 |
| [Qwen4-35B-A3B 单卡部署对比](docs/experiments/03-qwen4-a100-ablation.md) | 实验 6：AWQ / llama.cpp 准确率、吞吐、长上下文与断连计费 | 真机（A100 40GB / 80GB） | 对比 `vLLM AWQ` 与 `llama.cpp Q4_K_M/BF16`；45 笔含断连请求 Redis 与 PG 账单总量一致（`14753 Token`，冻结归零） |
| [A100 计量与路由测试](benchmark/README.md) | SSE 累计用量对照、4 并发断连、图片分词、双进程路由、PG 停库恢复 | 真机（A100 40GB / 80GB） | 开启 `continuous_usage` 后断连账单与客户端末次统计一致；轮询修复后严格交替；PG 停库+双网关重启后 16 笔账单零丢失 |
