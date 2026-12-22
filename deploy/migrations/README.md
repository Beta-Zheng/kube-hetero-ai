# 后端接流与 GPUAllocation Controller 改名

从 627eac3 升级时安排维护窗口。新旧控制器使用不同选主 Lease，不能同时管理同一组 GPUAllocation。旧 Agent 与新客户端的状态接口不兼容。全新环境直接使用当前清单。

| 原标识 | 新标识 |
|---|---|
| slot-bridge-controller | gpu-allocation-controller |
| slot-bridge-controller.hetero.ai | gpu-allocation-controller.hetero.ai |
| /admin/slot_state | /admin/backend_state |
| slot_mode、slot_count | serving_mode、instance_count |
| DEFAULT_SLOT_MODE、SLOT_COUNT | DEFAULT_SERVING_MODE、INSTANCE_COUNT |
| status.observedSlotMode | status.observedServingMode |
| SlotDriftCorrected | BackendDriftCorrected |
| hetero_slot_bridge_online_slots | hetero_controller_online_backends |
| 其余 hetero_slot_bridge_* | hetero_controller_* |
| usage_records.target_slot | usage_records.target_node |
| online-slot-lease、c500-online-slot-scaler | online-capacity、c500-online-scaler |
| c500-slot-1、mock-c500-slot1、moark-c500-slot1 | c500-elastic-1、mock-c500-elastic-1、moark-c500-elastic-1 |
| flavor-virtual-slot | flavor-elastic-gpu |
| advertise_gpu_slot.sh | advertise_gpu_resource.sh |
| SLOT_RESOURCE、SLOT_CAPACITY、SLOT_NODE | GPU_RESOURCE、GPU_CAPACITY、GPU_NODE |
| SLOT0_URL、SLOT1_URL | BASE_AGENT_URL、ELASTIC_AGENT_URL |

原示例中的 SLOT1_AGENT_URL 没有仓库内调用方，已移除。控制器从 GPUAllocation.spec.node.agentURL 获取集群内地址。

## 已有环境（REQUIRES_CLUSTER）

1. 备份数据库、部署清单、Service、队列、ScaledObject 和 GPUAllocation。核对集群上下文。暂停扩缩容，停止新增流量，用旧控制器完成排空，核对在途数、离线 Job、显存与账单积压。若要移除旧示例 GPUAllocation，先让旧控制器完成 finalizer 清理。五后端池的 gpu-alloc-a100 和 gpu-alloc-c500 没有改名，保留其原绑定。
2. 停止旧 Gateway 和其他账本写入进程。将旧控制器 Deployment 缩到零，等 Pod 退出，运行 `bash deploy/migrations/check_controller.sh kube-hetero-ai`。使用 kubectl 直接应用清单时也要执行该检查。保留旧版本供回退，不要在旧进程仍在运行时覆盖其挂载目录。
3. 执行 `bash deploy/scripts/check_gateway_schema.sh --migrate`。该命令针对 kube-hetero-ai 的 postgres Deployment，在单个事务中执行 001 至 003，迁移后核对字段。用外部数据库时设置 DATABASE_URL 并传入 `--local --migrate`。003 重命名列并保留数据。新旧列同时存在或同时缺失时会报错。旧实例只更新 ConfigMap 无法迁移已有表。
4. 更新 Agent、Gateway、Controller 二进制与配置、CRD、RBAC、Kueue、KEDA、服务发现和监控查询。移除旧环境变量，弹性 Agent 显式配置 DEFAULT_SERVING_MODE=offline。按实际部署处理旧资源，kubectl apply 不会删除旧名对象。检查新旧 Service 和 ScaledObject 不会重复选中同一后端。只在使用示例拓扑时应用示例资源。
5. 先核对 Agent 的 /health 在离线时返回 200 且 serving_mode 为 offline、ready 为 false。随后核验 Gateway 各副本路由、Controller 选主、GPUAllocation 状态、Prometheus 和账单写入。运行匹配当前拓扑的 Mock 验证，再恢复扩缩容和业务流量。

回退时先停新版写入及控制器，确认副本退出。仅当升级前列名确为 target_slot 且未发生后续结构变更时，在事务内执行 `ALTER TABLE usage_records RENAME COLUMN target_node TO target_slot;`。恢复备份的清单、代码、环境变量和监控配置，核对路由与计费后再接流。

历史 benchmark/results 原样保留。绘图时只读兼容旧实验 JSON 键，不重写历史记录。
