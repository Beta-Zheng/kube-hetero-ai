# Slot-Bridge Controller (`controller/`)

Go 标准库实现的云原生槽位桥接控制器，衔接 **KEDA `ScaledObject`**、**Kueue 离线队列** 与 **远端 GPU 逻辑槽位（`Slot-1`）**：

- **在线高峰扩容（`online-slot-lease` `1 -> 2`）**：自动挂起带 `hetero.ai/workload=offline-batch` 标签的 Kueue 离线推理 Job（`spec.suspend=true`），将远端 `Slot-1` Agent 切换为 `online` 并向 Go AI 网关注册接入在线潮汐流量。
- **低谷缩容恢复（`2 -> 1`）**：先摘流排空 `Slot-1`（`slot_mode=offline`），再唤醒挂起的离线 Job（`spec.suspend=false`），由 Kueue 重新准入从 Checkpoint 断点续跑。
- **指标暴露（`:8090/metrics`）**：`hetero_slot_bridge_online_slots`、`hetero_slot_bridge_preemptions_total`、`hetero_slot_bridge_switchover_ms`。

## 本地测试

```bash
cd controller && go test -v ./...
```
