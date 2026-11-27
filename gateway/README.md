# AI Routing & FinOps Gateway (`gateway/`)

Go 实现的 OpenAI 兼容智能路由与 FinOps 治理网关（已部署至 `kube-hetero-ai` 命名空间，NodePort `30080`）。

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
