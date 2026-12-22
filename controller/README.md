# GPUAllocation Controller (`controller/`)

`GPUAllocation` Reconciler 是同步 Kubernetes 调度与远端节点状态的 External Resource Reconciler。高优先级占位任务（Preemption Placeholder，即 Surge Job）用于触发 Kueue 抢占。`Preempting` 阶段等待 Kueue 准入（`PendingAdmission`）和离线 Pod 退出。

```text
KEDA 扩 online-capacity 1 -> 2
  └─ Reconciler(GPUAllocation) 观察到扩容需求
       └─ 创建高优先级占位 Job（suspended，带 kueue.x-k8s.io/queue-name / priority-class 标签，
          申请 1 个 hetero.ai/elastic-gpu）
            └─ Kueue 准入占位 Job，抢占 offline-batch-low（WorkloadPriorityClass 100 < 1000），
               把离线 Job 的 spec.suspend 置为 true
                 └─ 当前占位 Job 已准入，未结束的离线 Job 均已挂起，活跃离线 Pod 为零
                      └─ agent /admin/backend_state -> online，并向所有就绪 gateway 副本注册
                           └─ phase=Online，SurgeReady=False，等待读回 Agent 和全部就绪 Gateway 副本
KEDA 缩 2 -> 1
  └─ Agent offline 拒绝新请求 -> 等待在途请求归零 -> 后台删除占位 Job 并清理 Workload
```

控制器只将 `Complete=True` 或 `Failed=True` 视为 Job 终态。失败重试间隙和并行任务部分完成时，即使没有活跃 Pod，也要等待所有未结束的离线 Job 显式设置 `spec.suspend=true`。`FailureTarget` 和 `SuccessCriteriaMet` 不能替代终态条件。控制器单独统计匹配标签且未进入 Succeeded 或 Failed 的 Pod，包括正在删除的 Pod。

控制器不改写离线 Job 的 `suspend`。控制器用当前占位 Job 的 UID 匹配同命名空间的唯一 Workload，检查队列、准入和撤销状态。失去准入时先请求 Agent 下线，再等待重新准入。控制器监听 Workload、Pod、Job 和扩缩容 Deployment 的变化。

## 升级和排空

1. 先升级单进程 Agent，确认 `/health` 始终返回 200，正文包含 `serving_mode`、`ready` 和 `inflight_requests`。更新 Gateway 后再应用 Controller RBAC 和新控制器。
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

- **Leader election**：`--leader-elect=true`（默认），Lease `gpu-allocation-controller.hetero.ai`，Deployment 跑 2 副本。
- **健康探针**：`--health-probe-bind-address=:8091`（`/healthz`、`/readyz`）。
- **指标**：`--metrics-bind-address=:8090`，`hetero_controller_online_backends`、`hetero_controller_preemptions`、`hetero_controller_switchover_ms`、`hetero_controller_gateway_replicas_*`、`hetero_controller_gateway_convergence_ms`（带 `gpu_allocation` 标签）。
- **RBAC**：由 `//+kubebuilder:rbac` 标记生成（`config/rbac/role.yaml`），同步到 `deploy/k8s/05-controller.yaml`。

## 生成与测试

```bash
# CRD / deepcopy / RBAC（controller-gen v0.16.5；中文路径下请用精确包路径而不是 ./...）
controller-gen object:headerFile="hack/boilerplate.go.txt" paths="./api/v1alpha1"
controller-gen crd:allowDangerousTypes=true paths="./api/v1alpha1" output:crd:artifacts:config=config/crd/bases
controller-gen rbac:roleName=gpu-allocation-controller-role paths="./internal/controller" output:artifacts:config=config/rbac

go vet ./... && go test ./...
```

测试使用 controller-runtime 的 fake client，覆盖：稳态无副作用 → 创建 Kueue 托管的高优先级占位 Job → 等待未结束的离线 Job 挂起 → 切换 online 并记录切换耗时 → 缩容释放并删除占位 Job → 抢占中途取消 → 忽略已完成/已挂起的离线 Job → agent / gateway 调用失败不计数且保持 Preempting → 占位 Job 被误删后自愈 → 多副本 Gateway 收敛校验 → Deployment/Job 事件到 GPUAllocation 的 watch 映射。

## 推理引擎生命周期管理

- **外部推理服务模式**。配置 `UPSTREAM_VLLM_URL`，不设置 `ENGINE_GPU_UUID` 和 `spec.node.deviceUUID`。外部服务负责引擎启停，Agent 负责探测和请求转发。停止接流后，模型仍可能占用显存。
- **Agent 托管模式**。控制器协调资源交接，Agent 启动本地推理引擎并预热模型。请求排空后，Agent 停止引擎并检查显存，控制器核验结果后归还配额。该模式仅适用于 Linux 单机、单进程 Agent、独占整卡和单个在线模型。

### Agent 托管模式的部署条件

`REQUIRES_CLUSTER` 先更新 [GPUAllocation CRD](../deploy/crd/hetero.ai_gpuallocations.yaml) 和控制器，再新建指定设备 UUID 的 GPUAllocation。已有对象不能原地切换绑定。为每个设备指定唯一的 Agent 地址，令 `spec.node.agentURL` 和 `spec.node.registration.url` 相同。控制器跨命名空间检查重复 UUID，Agent 按设备加主机文件锁并核对指定的资源名。

- 将实际整卡 UUID 同时写入 `spec.node.deviceUUID` 和 Agent 的 `ENGINE_GPU_UUID`。在节点执行 `nvidia-smi --query-gpu=uuid,memory.used --format=csv` 核对。Agent 需要访问相同的主机 PID 视图、设备和共享锁目录 `/run/lock`。使用独立可信节点，避免授予不可信容器主机进程访问权限。
- 将 `ENGINE_ALLOCATION` 设为 `命名空间/GPUAllocation名称`。给控制器和 Agent 注入相同的 `ENGINE_CONTROL_TOKEN`，使用 Secret 管理。限制管理接口的网络访问，使用可信加密通道。控制请求携带消息签名和一次性版本，健康响应依赖传输通道的可信性。
- Agent 配置 `AGENT_MODE=nvidia`、`DEFAULT_SERVING_MODE=offline`、`SERVED_MODELS` 单一模型名及 `UPSTREAM_VLLM_URL=http://127.0.0.1:8181`。示例端口须与实际引擎匹配。弹性 Agent 的 Service 不使用 `/ready`。
- `ENGINE_ARGV` 为本地固定的 JSON 参数数组，例如 `["vllm","serve","/models/model","--served-model-name","model","--host","127.0.0.1","--port","8181"]`。Agent 直接启动子进程，在 NVIDIA 模式设置 `CUDA_VISIBLE_DEVICES`，不接受远程传入命令。需另行提供兼容的引擎、模型、驱动和 nvidia-smi，仓库的轻量 Agent 镜像不包含这些依赖。
- 实测设备空闲基线后配置 `ENGINE_IDLE_MAX_MIB`。加载前与释放时均需连续三次读到显存不超过上限且没有计算进程，间隔 0.5 秒。阶段超时 `ENGINE_TIMEOUT_SECONDS` 默认为 600 秒。Agent 停止引擎时只向自己启动的进程组发送 SIGTERM。进程残留、采样失败或超时会阻止正常交接，需检查 Agent 日志和设备进程。
- Kueue 扩展资源仍负责配额，离线任务必须由部署侧绑定同一物理设备。控制器不会自动为离线 Pod 注入 UUID。真实集群须验证设备映射、异常退出、抢占撤销和在途 SSE 排空。外部强制删除占位任务或撤销准入可能使配额提前失效。

### 设备绑定和容量选择

配置了 deviceUUID 的对象必须使用 `hetero.ai/<小写设备 UUID>`。已有设备若仍请求通用资源，需先排空并按新资源重建。先应用 [Controller RBAC](../deploy/k8s/05-controller.yaml) 中的集群级 GPUAllocation list 权限。Controller 用 APIReader 检查跨命名空间重复声明。重复 CR 可以写入 API Server，冲突时拒绝启动新引擎。设备标识、Agent 地址、队列、资源和离线选择器在绑定后不可变。

每台独占设备使用独立队列和配额 1。Controller 核对 Job UID、队列、未撤销的 Workload 准入、单容器资源请求与限制，以及 podSetAssignments 中的设备用量和 flavor。离线推理还要求 Running Pod 属于当前 Job。请限制谁能创建 Workload、修改状态、使用批任务密钥和访问 Agent。Pod UID 用于区分任务实例，不能替代身份认证。

同一命名空间、同一 leaseDeployment 的弹性节点可以设置正整数 `spec.capacityUnits`。统一 surgeReplicas，取同一模型、SLO 和输入分布下可持续吞吐量，除以一份副本对应的吞吐量后向下取整。不能满足一份时重新选择单位。KEDA 的目标值与最大副本数需按相同单位设置。未设置容量的对象继续独立按阈值触发，建议分开使用不同 Deployment。

额外需求为 replicas − surgeReplicas + 1。非正时不新增在线容量。选择顺序为在线、抢占中、有历史数据、无历史数据。有历史的候选按 lastReadyMs 除以容量升序，再按容量降序、名称升序，依次选择到满足需求。各对象按快照独立计算，状态传播期间可能短暂多选，未提供跨命名空间统一调度或全局事务。

### 离线引擎与 MetaX

`spec.batchEngine: true` 启用离线引擎。控制器为获得准入的离线 Pod 发送带签名的 batch 命令。Agent 在启动前检查设备，启动后核对进程组。在线请求到来前先撤销离线接流、停止离线进程组，再验证显存。Controller 停止续约时，Agent 在 45 秒有效期后拒绝离线推理。退出或显存验证失败时保留绑定，排查进程后再恢复。详见[实验配置](../benchmark/runners/cluster/four_gpu/README.md)。

C500 使用 `AGENT_MODE=metax`，禁止休眠。默认使用 [metax_probe.py](../agent/metax_probe.py)，通过 mx-smi -L 读取物理 UUID，归一为 MX- 前缀，通过 mx-smi sgpu --show-mode 和 mx-smi 检查整卡模式、显存和进程表。先在容器内执行 `python metax_probe.py --external` 查看身份。只有供应方确认单卡独占且进程可见时才设置 ENGINE_METAX_EXCLUSIVE=1，执行 `python metax_probe.py "$ENGINE_GPU_UUID"` 核验。标志本身无法证明物理隔离。管理模式拒绝 sGPU、多个可见设备、未知进程行和不匹配的 UUID。厂商输出格式仍需真机复核。参考[沐曦 mx-smi 手册](https://developer.metax-tech.com/api/client/document/preview/549/C500_mxsmiManual_CN.html)。

兼容既有 ENGINE_METAX_PROBE 可执行文件。配置时优先调用该程序，唯一参数为设备 UUID。标准输出为 JSON，包含 uuid、布尔值 exclusive、整数 used_mib 和 total_mib、完整计算进程 ID 数组 pids。设备身份必须来自独立硬件查询。共享容器仅使用外部推理模式。

### 运行隔离联调

`REQUIRES_CLUSTER` 在 controller 目录执行 `KHA_TEST_DEVICE_QUEUE=isolated go test -count=1 -v ./internal/controller -run '^TestLiveDeviceQueue$'`。需已有 GPUAllocation CRD、Kueue、flavor-elastic-gpu 和两种优先级。用例创建临时命名空间和 ClusterQueue，不修改节点资源，使用真实 Kueue、模拟 Agent 和 Gateway。测试结束时请求删除临时对象。

### 可选休眠和缩容等待

默认退出引擎。启用休眠需同时设置 spec.sleepOnScaleDown 为 true、在 ENGINE_ARGV 加入 --enable-sleep-mode 和 --host 127.0.0.1，并按实测设置 ENGINE_SLEEP_MAX_MIB。Agent 为该子进程打开 VLLM_SERVER_DEV_MODE。仅在可信隔离环境使用，参见 [vLLM Sleep Mode](https://docs.vllm.ai/en/stable/features/sleep_mode/)。一级休眠允许保留本进程组，连续三次显存达标后报告 Sleeping。唤醒前再次检查，随后验证模型和预热。休眠失败后下一次下线命令尝试释放。删除资源仍要求退出引擎。

spec.maxScaleDownDelaySeconds 默认为零。启用后，在线节点首次收到缩容信号时记录 status.scaleDownSinceMs，等待时间取上次就绪耗时和配置上限中的较小值。需求恢复时取消，准入丢失时进入排空。此项不做跨节点选优。见[四容器实验](../benchmark/runners/cluster/four_gpu/README.md)。

### 验证与观测

`/health` 报告 `device_uuid`、`engine_phase`、`engine_used_mib`、`engine_idle_max_mib`。显存值是阶段采样，不能替代连续监控。GPUAllocation 状态保存 `observedDeviceUUID` 和 `enginePhase`。收到 Released 后，控制器检查显存读数、空闲上限、接流状态和在途数。Idle 仅表示 Agent 初始状态。

Prometheus 直方图 `agent_engine_stage_seconds` 按 `stage=loading|warming|releasing|suspending|waking` 与 `result=success|error` 区分。加载含设备空闲等待、进程启动和模型可用检查，预热含一次实际推理和 GPU 进程组校验，释放含进程退出与连续显存采样。请求排空发生在释放计时之前。

本地运行 `make test-unit` 和 `make test-race`。控制器测试模拟 Kueue 和 Agent 状态，Python 测试用 CPU 子进程模拟推理接口，另行注入显存和进程组样本。测试不代表真机显存已经释放。
