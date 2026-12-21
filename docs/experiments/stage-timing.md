# Gateway 与 Controller 阶段耗时

两个服务通过 /metrics 暴露 Prometheus 直方图，单位为秒。唯一业务标签 stage 使用固定值。失败调用也会计入已进入的阶段。每个阶段的样本数可能不同，不能把各阶段的分位数相加。

## Gateway

hetero_gateway_stage_duration_seconds 记录以下阶段。

| stage | 采样边界 |
| --- | --- |
| request | ChatCompletions 入口至返回，包含同步结算，包含提前返回的请求 |
| tenant | LookupTenant 调用 |
| prepare | 读取、校验请求，估算或调用 tokenizer 计数，计算预扣量 |
| reserve | 单次配额预扣调用 |
| route | SelectAndAcquire，包含 lock_wait 和 score |
| lock_wait / score | 等待注册表写锁 / 在锁内对候选节点评分排序 |
| upstream_headers | 每次 HTTP Client.Do，含连接、网络及上游发送响应头前的等待。重试单独计数 |
| response_body | 读取和转发响应体至关闭，含 SSE 生成等待与客户端背压 |
| settle | 一次同步结算流程，含可能的重试 |
| ledger_flush | 每批账单事务，含读取 Redis 余额。独立于请求生命周期 |

## Controller

hetero_controller_stage_duration_seconds 记录单次调用和跨调谐时间。GPUAllocation 是同步 Kubernetes 调度与远端节点状态的 External Resource Reconciler CRD。

| stage | 采样边界 |
| --- | --- |
| reconcile | 单次调谐，不包含下次入队前的等待 |
| ensure_job / admission | 确认或创建高优先级占位任务 / 检查当前 Workload 准入 |
| offline_jobs / offline_pods | 检查离线 Job 暂停和 Pod 退出情况 |
| agent_read / agent_set | 读取 Agent 状态 / 设置模式 |
| gateway_discovery / gateway_register / gateway_check | 解析副本地址 / 批量注册 / 批量检查 |
| drain_step / cleanup | 单次排空检查及可能的清理 / 删除占位资源 |
| surge_to_online / surge_to_ready | 自 SurgeRequestedAt 至切换完成 / 首次确认 Agent 与就绪 Gateway 副本可路由。状态写入成功后才采样 |

两个跨调谐阶段共享起点，排除扩容信号采集和首次创建占位任务的时间。完整排空应从首次停止接流计时至离线任务恢复，需要另采事件时间线。

## 实验采样（REQUIRES_CLUSTER）

在可使用 kubectl 且能访问 Pod IP 的集群主机上执行。脚本按 gateway:8080 和 slot-bridge-controller:8090 的就绪端点读取数据。实验期间保持副本集和进程稳定，采样前后等待后台结算完成。

```bash
python3 benchmark/runners/cluster/stage_metrics.py > before.json
# 在两个快照之间运行负载
python3 benchmark/runners/cluster/stage_metrics.py > after.json
python3 benchmark/runners/cluster/stage_metrics.py --diff before.json after.json
```

工具按进程计算计数器增量，再合并所有副本。mean_ms 按样本数加权，p95_upper_ms 等字段为累计直方图桶上界，超出最大有限桶返回 null。区间包含同一集群上的其他请求。Pod 替换、进程重启或计数器回退会使区间失效。

持续监控可在 Prometheus 对每条时间序列先取速率，再按阶段聚合。例如估算最近五分钟 Gateway P95（秒）：

```promql
histogram_quantile(0.95, sum by (stage, le) (rate(hetero_gateway_stage_duration_seconds_bucket[5m])))
```
