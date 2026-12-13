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

待核对索引包含仍在运行的请求。出现 ACCOUNT_CHANGED 时检查租户重置记录，禁止用旧请求扣减新账户。回滚前停止新预扣并排空在途请求，保留数据库新增列及 Redis 记录。未解决的请求需逐笔核对，当前版本不会自动清理或补偿。异步账本仍可能因队列满或刷盘失败丢失记录。

## 模块结构

- `cmd/gateway/main.go`：服务入口，初始化 Redis Lua 计量器、PostgreSQL 账本异步落库协程、后端探测注册中心与 Gin HTTP 路由
- `internal/config/config.go`：环境变量与后端节点列表加载
- `internal/router/discovery.go`：每 `1.2s` 并发探测 `/health` 与 `/metrics`，支持被动熔断与主动摘流
- `internal/router/scorer.go`：硬件/量化亲和过滤（防 OOM）、多因子异构路由打分（RTT / 队列 / KV 惩罚 / 单价 / Prefix 亲和），支持 `auto` / `round-robin` / `least-conn`
- `internal/meter/lua.go`：Redis Lua 原子预扣限流（RPM/TPM 滑动窗口 + 余额预冻结）与幂等实扣结算
- `internal/meter/ledger.go`：PostgreSQL 账单流水与租户余额异步批量落库
- `internal/proxy/handler.go`：OpenAI `/v1/chat/completions`（含 SSE `stream_options.include_usage` 注入与 `ctx.Done()` 断连实测结算）、`/v1/models`、`/admin/backends`、`/admin/nodes/register`、`/admin/tenants/:tenant_id/quota`

## 本地构建与验证

```bash
# 单元测试
cd gateway && go test -v ./...

# 远端集群编译部署与 E2E 校验
bash deploy/scripts/deploy_gateway.sh
bash deploy/scripts/verify_gateway.sh
```
