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
