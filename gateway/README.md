# AI Routing & FinOps Gateway (`gateway/`)

Go 实现的 OpenAI 兼容智能路由与 FinOps 治理网关（已部署至 `kube-hetero-ai` 命名空间，NodePort `30080`）。

## 结算升级与核对

已有 PostgreSQL 实例须在升级网关前运行[迁移脚本](../deploy/migrations/001_usage_settlement.sql)。新库使用 [初始化清单](../deploy/k8s/02-postgres.yaml)。只更新 ConfigMap 不会修改已有表。网关启动时检查新列，缺列会退出。

`REQUIRES_CLUSTER` 在仓库根目录使用目标数据库连接执行以下命令。

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f deploy/migrations/001_usage_settlement.sql
```

升级前排空在途请求，避免新旧版本同时重置租户。核对时按租户和请求 ID 关联三类证据。

- Redis 的 `ZRANGE quota:<tenant>:pending 0 49 WITHSCORES` 列出最早的待结算 ID，分值为预扣时间的 Unix 毫秒。用 `HGETALL quota:<tenant>:req:<request>` 检查预扣和账户版本。新预扣不自动过期，成功结算后保留一小时。旧预扣沿用原有过期时间，未补建索引。
- PG 的 `total_tokens` 表示申报量，`charged_tokens` 表示确认扣款。余额不足时两者可能不同。`settlement_state = 'SETTLED'` 表示已确认，其他非空状态需要核对。历史行的新列为 NULL。成本仍按申报用量估算。
- Prometheus 的 `hetero_gateway_settlement_attempts_total` 按结果统计尝试次数，包含重试。日志保留请求 ID、申报量及失败原因。预扣失败且未转发的请求没有推理账单。

待核对索引包含仍在运行的请求。出现 ACCOUNT_CHANGED 时检查租户重置记录，禁止用旧请求扣减新账户。回滚前停止新预扣并排空在途请求，保留数据库新增列及 Redis 记录。未解决的请求需逐笔核对，当前版本不会自动清理或补偿。回滚到旧网关前还须确认 `XLEN ledger:usage:v1` 为零，旧版不会消费该流。

## 账本重放与背压

结算 Lua 脚本将请求用量、按结算时价格计算的成本和实际扣款写到共享 Redis Stream `ledger:usage:v1`。预扣失败且未转发时只尝试解冻。结算结果无法确认时，网关另行尝试写入待核对事件。Redis 持续不可写时只能检查日志和预扣记录。

消费者每批最多读取 64 条，PG 事务提交后按事件 ID 删除。数据库写入失败时从 200 ms 开始退避，最长 5 s。多个副本可能重复消费，PG 按请求 ID 去重，已确认扣款可覆盖未确认状态。消费者先按租户 ID 排序并锁定 PG 行，再读取 Redis 余额，防止消费副本间旧快照覆盖新值。

- 共享流积压达到 4096 条时，新请求在预扣前返回 503，已受理请求仍可写入。此阈值沿用原内存队列容量，尚未通过生产负载校准。
- 监控 `hetero_gateway_ledger_pending` 时跨副本取最大值，避免重复计数。结合 `hetero_gateway_ledger_flush_failures_total` 和日志定位失败。格式错误或余额缺失会阻塞当前批次，先核查异常记录，禁止直接清空流。
- 退出时先等待 HTTP 请求结束，再停止消费者并尝试排空。超时后保留已写入 Redis 的事件。进程在结算前退出、Redis 数据丢失、强制关闭时尚未完成结算的请求仍需核对。
- `REQUIRES_CLUSTER` 验证已有 Redis 使用 AOF、持久卷和 noeviction。暂停 PG 写入后恢复，再在提交和删除事件之间重启消费者，核对每个请求只有一行账单、扣款不重复、积压归零。

## 模块结构

- `cmd/gateway/main.go`：服务入口，初始化 Redis Lua 计量器、PostgreSQL 账本异步落库协程、后端探测注册中心与 Gin HTTP 路由
- `internal/config/config.go`：环境变量与后端节点列表加载
- `internal/router/discovery.go`：每 `1.2s` 并发探测 `/health` 与 `/metrics`，支持被动熔断与主动摘流
- `internal/router/scorer.go`：硬件/量化亲和过滤（防 OOM）、多因子异构路由打分（RTT / 队列 / KV 惩罚 / 单价 / Prefix 亲和），支持 `auto` / `round-robin` / `least-conn`
- `internal/meter/lua.go`：Redis Lua 原子预扣限流（RPM/TPM 滑动窗口 + 余额预冻结）与幂等实扣结算
- `internal/meter/ledger.go`：PostgreSQL 账单流水与租户余额异步批量落库
- `internal/proxy/handler.go`：OpenAI `/v1/chat/completions`（含 SSE `stream_options.include_usage` 注入与 `ctx.Done()` 断连估算结算）、`/v1/models`、`/admin/backends`、`/admin/nodes/register`、`/admin/tenants/:tenant_id/quota`

## 本地构建与验证

```bash
# 单元测试
cd gateway && go test -v ./...

# 远端集群编译部署与 E2E 校验
bash deploy/scripts/deploy_gateway.sh
bash deploy/scripts/verify_gateway.sh
```
