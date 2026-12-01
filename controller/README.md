# Slot-Bridge Controller (`controller/`)

基于 **controller-runtime** 的 Kubernetes 控制器，把 **Kueue** 的在线/离线抢占决策翻译成远端 GPU 槽位（`Slot-1`）的状态切换：

```text
KEDA 扩 online-slot-lease 1 -> 2
  └─ Reconciler(SlotLease) 观察到 surge
       └─ 创建高优先级 surge Job（suspended，带 kueue.x-k8s.io/queue-name / priority-class 标签，
          申请 1 个 hetero.ai/gpu-slot）
            └─ Kueue 准入 surge，抢占 offline-batch-low（WorkloadPriorityClass 100 < 1000），
               把离线 Job 的 spec.suspend 置为 true
                 └─ Reconciler 看到全部离线 Job 已挂起
                      └─ agent /admin/slot_state -> online，gateway /admin/nodes/register
                           └─ SlotLease.status: phase=Online，记录 switchover 耗时与抢占次数
KEDA 缩 2 -> 1
  └─ Reconciler 删除 surge Job -> Kueue 自动重新准入离线 Job；agent 切回 offline
```

**控制器不直接 patch 离线 Job 的 `suspend`**——抢占与恢复都由 Kueue 完成，控制器只读取 Kueue 的结果（离线 Job 是否已挂起）并驱动 agent / gateway。这样 Kueue 的配额、优先级和抢占策略始终是唯一事实来源。

## CRD：`SlotLease`（`hetero.ai/v1alpha1`）

| 字段 | 作用 |
|---|---|
| `spec.leaseDeployment` / `spec.surgeReplicas` | KEDA 扩缩的 Deployment 及触发阈值（默认 2） |
| `spec.offlineJobLabel` | 选择占用该槽位的离线 Job（`key=value`） |
| `spec.queueName` | 离线 Job 与 surge Job 共用的 Kueue LocalQueue |
| `spec.slotResource` | 代表弹性槽位的扩展资源（如 `hetero.ai/gpu-slot`），ClusterQueue 配额须为 **1** 才会真正争抢 |
| `spec.node` | 远端 agent 地址 + 向网关注册的节点信息 |
| `spec.surgeJob` | surge Job 镜像与网关地址 |
| `status.phase` | `Offline` / `Surging` / `Online` |
| `status.preemptions` / `status.lastSwitchoverMs` | 抢占次数与最近一次切换耗时 |

状态全部落在 CRD `status` 中（而不是进程内存），Pod 重启或 leader 切换后直接从 API server 恢复。

## 运行特性

- **Leader election**：`--leader-elect=true`（默认），Lease `slot-bridge-controller.hetero.ai`，Deployment 跑 2 副本。
- **健康探针**：`--health-probe-bind-address=:8091`（`/healthz`、`/readyz`）。
- **指标**：`--metrics-bind-address=:8090`，`hetero_slot_bridge_online_slots`、`hetero_slot_bridge_preemptions_total`、`hetero_slot_bridge_switchover_ms`（带 `slot_lease` 标签）。
- **RBAC**：由 `//+kubebuilder:rbac` 标记生成（`config/rbac/role.yaml`），同步到 `deploy/k8s/05-controller.yaml`。

## 生成与测试

```bash
# CRD / deepcopy / RBAC（controller-gen v0.16.5；中文路径下请用精确包路径而不是 ./...）
controller-gen object:headerFile="hack/boilerplate.go.txt" paths="./api/v1alpha1"
controller-gen crd:allowDangerousTypes=true paths="./api/v1alpha1" output:crd:artifacts:config=config/crd/bases
controller-gen rbac:roleName=slot-bridge-controller-role paths="./internal/controller" output:artifacts:config=config/rbac

go vet ./... && go test ./...
```

测试使用 controller-runtime 的 fake client，覆盖：稳态无副作用 → surge 创建 Kueue 托管的高优先级 Job → Kueue 挂起全部离线 Job 前不切槽位 → 切换 online 并记录 1500ms 耗时 → 缩容释放并删除 surge Job → 抢占中途取消 → 忽略已完成/已挂起的离线 Job → agent / gateway 调用失败不计数且保持 Surging → surge Job 被误删后自愈 → Deployment/Job 事件到 SlotLease 的 watch 映射。
