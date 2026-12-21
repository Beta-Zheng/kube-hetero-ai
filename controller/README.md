# GPUAllocation Controller (`controller/`)

`GPUAllocation` Reconciler 是同步 Kubernetes 调度与远端节点状态的 External Resource Reconciler。高优先级占位任务（Preemption Placeholder，即 Surge Job）用于触发 Kueue 抢占。`Preempting` 阶段等待 Kueue 准入（`PendingAdmission`）和离线 Pod 退出。

```text
KEDA 扩 online-slot-lease 1 -> 2
  └─ Reconciler(GPUAllocation) 观察到扩容需求
       └─ 创建高优先级占位 Job（suspended，带 kueue.x-k8s.io/queue-name / priority-class 标签，
          申请 1 个 hetero.ai/elastic-gpu）
            └─ Kueue 准入占位 Job，抢占 offline-batch-low（WorkloadPriorityClass 100 < 1000），
               把离线 Job 的 spec.suspend 置为 true
                 └─ 当前占位 Job 已准入，未结束的离线 Job 均已挂起，活跃离线 Pod 为零
                      └─ agent /admin/slot_state -> online，并向所有就绪 gateway 副本注册
                           └─ phase=Online，SurgeReady=False，等待读回 Agent 和全部就绪 Gateway 副本
KEDA 缩 2 -> 1
  └─ Agent offline 拒绝新请求 -> 等待在途请求归零 -> 后台删除占位 Job 并清理 Workload
```

控制器只将 `Complete=True` 或 `Failed=True` 视为 Job 终态。失败重试间隙和并行任务部分完成时，即使没有活跃 Pod，也要等待所有未结束的离线 Job 显式设置 `spec.suspend=true`。`FailureTarget` 和 `SuccessCriteriaMet` 不能替代终态条件。控制器单独统计匹配标签且未进入 Succeeded 或 Failed 的 Pod，包括正在删除的 Pod。

控制器不改写离线 Job 的 `suspend`。控制器用当前占位 Job 的 UID 匹配同命名空间的唯一 Workload，检查队列、准入和撤销状态。失去准入时先请求 Agent 下线，再等待重新准入。控制器监听 Workload、Pod、Job 和扩缩容 Deployment 的变化。

## 升级和排空

1. 先升级单进程 Agent，确认 `/health` 始终返回 200，正文包含 `slot_mode`、`ready` 和 `inflight_requests`。更新 Gateway 后再应用 Controller RBAC 和新控制器。
2. 在线容量同时要求 `phase=Online` 和当前 generation 的 `SurgeReady=True`。控制器核对 Agent 就绪、Gateway 中的 NodeID 和地址、在线状态、健康状态及熔断状态。只完成注册时原因是 `Verifying`。地址不一致时重新注册，下次读回再确认。离线时该 Condition 表示期望的离线状态已达成。
3. 缩容时 `Draining` 表示 Agent 已收到停止接流请求，控制器仍在等待回读确认 offline、ready=false 且在途计数存在并为零。删除 `GPUAllocation` 时，`hetero.ai/gpuallocation-cleanup` 使用相同的排空与清理流程。旧 Agent 缺少计数或 Agent 不可达时保留占位资源，先恢复 Agent 和网络，再等待重试。
4. 计数覆盖经过该 Agent 的模拟和代理请求，持续至 ASGI 响应结束或取消清理。它无法证明绕过 Agent 的请求已停止、上游已卸载模型或显存已释放。共享真实 GPU 前还需验证引擎资源释放或独立隔离机制。

`REQUIRES_CLUSTER` 使用独立的测试后端验证未准入、准入撤销、长 SSE 缩容和带 Finalizer 删除。记录 Workload UID、Agent 在途数、Gateway 路由状态及占位 Job 删除时间。请求未结束时不得由控制器提前删除占位 Job。

## CRD：`GPUAllocation`（`hetero.ai/v1alpha1`）

| 字段 | 作用 |
|---|---|
| `spec.leaseDeployment` / `spec.surgeReplicas` | KEDA 扩缩的 Deployment 及触发阈值（默认 2） |
| `spec.offlineJobLabel` | 选择占用该弹性 GPU 的离线 Job（`key=value`） |
| `spec.queueName` | 离线 Job 与占位 Job 共用的 Kueue LocalQueue |
| `spec.gpuResource` | 代表弹性 GPU 的扩展资源（如 `hetero.ai/elastic-gpu`），ClusterQueue 配额须与弹性 GPU 数量匹配才会真正争抢 |
| `spec.node` | 远端 agent 地址 + 向网关注册的节点信息 |
| `spec.surgeJob` | 占位 Job 镜像与网关地址 |
| `status.phase` | `Offline` / `Preempting` / `Online` / `Draining` |
| `status.preemptions` / `status.lastSwitchoverMs` | 抢占次数与最近一次切换耗时 |

状态全部落在 CRD `status` 中（而不是进程内存），Pod 重启或 leader 切换后直接从 API server 恢复。

## 运行特性

- **Leader election**：`--leader-elect=true`（默认），Lease `slot-bridge-controller.hetero.ai`，Deployment 跑 2 副本。
- **健康探针**：`--health-probe-bind-address=:8091`（`/healthz`、`/readyz`）。
- **指标**：`--metrics-bind-address=:8090`，`hetero_slot_bridge_online_slots`、`hetero_slot_bridge_preemptions`、`hetero_slot_bridge_switchover_ms`、`hetero_slot_bridge_gateway_replicas_*`、`hetero_slot_bridge_gateway_convergence_ms`（带 `gpu_allocation` 标签）。
- **RBAC**：由 `//+kubebuilder:rbac` 标记生成（`config/rbac/role.yaml`），同步到 `deploy/k8s/05-controller.yaml`。

## 生成与测试

```bash
# CRD / deepcopy / RBAC（controller-gen v0.16.5；中文路径下请用精确包路径而不是 ./...）
controller-gen object:headerFile="hack/boilerplate.go.txt" paths="./api/v1alpha1"
controller-gen crd:allowDangerousTypes=true paths="./api/v1alpha1" output:crd:artifacts:config=config/crd/bases
controller-gen rbac:roleName=slot-bridge-controller-role paths="./internal/controller" output:artifacts:config=config/rbac

go vet ./... && go test ./...
```

测试使用 controller-runtime 的 fake client，覆盖：稳态无副作用 → 创建 Kueue 托管的高优先级占位 Job → 等待未结束的离线 Job 挂起 → 切换 online 并记录切换耗时 → 缩容释放并删除占位 Job → 抢占中途取消 → 忽略已完成/已挂起的离线 Job → agent / gateway 调用失败不计数且保持 Preempting → 占位 Job 被误删后自愈 → 多副本 Gateway 收敛校验 → Deployment/Job 事件到 GPUAllocation 的 watch 映射。

## 推理引擎生命周期管理

- **外部推理服务模式**。配置 `UPSTREAM_VLLM_URL`，不设置 `ENGINE_GPU_UUID` 和 `spec.node.deviceUUID`。外部服务负责引擎启停，Agent 负责探测和请求转发。停止接流后，模型仍可能占用显存。
- **Agent 托管模式**。控制器协调资源交接，Agent 启动本地推理引擎并预热模型。请求排空后，Agent 停止引擎并检查显存，控制器核验结果后归还配额。该模式仅适用于 Linux 单机、单进程 Agent、独占 NVIDIA 整卡和单个本地推理模型。

### Agent 托管模式的部署条件

`REQUIRES_CLUSTER` 先更新 [GPUAllocation CRD](../deploy/crd/hetero.ai_gpuallocations.yaml) 和控制器，再新建指定设备 UUID 的 GPUAllocation。已有对象不能原地切换绑定。为每个设备指定唯一的 Agent 地址，令 `spec.node.agentURL` 和 `spec.node.registration.url` 相同。控制器在命名空间内检查重复 UUID，Agent 按设备加主机文件锁并核对指定的资源名。

- 将实际整卡 UUID 同时写入 `spec.node.deviceUUID` 和 Agent 的 `ENGINE_GPU_UUID`。在节点执行 `nvidia-smi --query-gpu=uuid,memory.used --format=csv` 核对。Agent 需要访问相同的主机 PID 视图、设备和共享锁目录 `/run/lock`。使用独立可信节点，避免授予不可信容器主机进程访问权限。
- 将 `ENGINE_ALLOCATION` 设为 `命名空间/GPUAllocation名称`。给控制器和 Agent 注入相同的 `ENGINE_CONTROL_TOKEN`，使用 Secret 管理。限制管理接口的网络访问，使用可信加密通道。控制请求携带消息签名和一次性版本，健康响应依赖传输通道的可信性。
- Agent 配置 `AGENT_MODE=nvidia`、`DEFAULT_SLOT_MODE=offline`、`SERVED_MODELS` 单一模型名及 `UPSTREAM_VLLM_URL=http://127.0.0.1:8181`。示例端口须与实际引擎匹配。弹性 Agent 的 Service 不使用 `/ready`。
- `ENGINE_ARGV` 为本地固定的 JSON 参数数组，例如 `["vllm","serve","/models/model","--served-model-name","model","--host","127.0.0.1","--port","8181"]`。Agent 直接启动子进程，设置 `CUDA_VISIBLE_DEVICES`，不接受远程传入命令。需另行提供兼容的引擎、模型、驱动和 nvidia-smi，仓库的轻量 Agent 镜像不包含这些依赖。
- 实测设备空闲基线后配置 `ENGINE_IDLE_MAX_MIB`。加载前与释放时均需连续三次读到显存不超过上限且没有计算进程，间隔 0.5 秒。阶段超时 `ENGINE_TIMEOUT_SECONDS` 默认为 600 秒。Agent 停止引擎时只向自己启动的进程组发送 SIGTERM。进程残留、采样失败或超时会阻止正常交接，需检查 Agent 日志和设备进程。
- Kueue 扩展资源仍负责配额，离线任务必须由部署侧绑定同一物理设备。控制器不会自动为离线 Pod 注入 UUID。真实集群须验证设备映射、异常退出、抢占撤销和在途 SSE 排空。外部强制删除占位任务或撤销准入可能使配额提前失效。

### 验证与观测

`/health` 报告 `device_uuid`、`engine_phase`、`engine_used_mib`、`engine_idle_max_mib`。显存值是阶段采样，不能替代连续监控。GPUAllocation 状态保存 `observedDeviceUUID` 和 `enginePhase`。收到 Released 后，控制器检查显存读数、空闲上限、接流状态和在途数。Idle 仅表示 Agent 初始状态。

Prometheus 直方图 `agent_engine_stage_seconds` 按 `stage=loading|warming|releasing` 与 `result=success|error` 区分。加载含设备空闲等待、进程启动和模型可用检查，预热含一次实际推理和 GPU 进程组校验，释放含进程退出与连续显存采样。请求排空发生在释放计时之前。

本地运行 `make test-unit` 和 `make test-race`。控制器测试模拟 Kueue 和 Agent 状态，Python 测试用 CPU 子进程模拟推理接口，另行注入显存和进程组样本。测试不代表真机显存已经释放。
