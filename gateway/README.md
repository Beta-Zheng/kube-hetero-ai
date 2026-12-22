# 推理网关

网关接受 OpenAI 兼容请求，按租户预扣 Token，选择推理节点，并记录本次请求的用量和扣款。集群部署使用 `kube-hetero-ai` 命名空间和 NodePort `30080`。

## 结算升级与核对

升级前先按[迁移说明](../deploy/migrations/README.md)停止旧版写入。升级已有 PostgreSQL 实例时，脚本在一个事务中执行[扣款迁移](../deploy/migrations/001_usage_settlement.sql)、[用量来源迁移](../deploy/migrations/002_usage_source.sql)和[目标节点列迁移](../deploy/migrations/003_usage_target_node.sql)，检查列后提交。任一步失败都会回滚。新库使用 [初始化清单](../deploy/k8s/02-postgres.yaml)。只更新 ConfigMap 不会修改已有表。网关启动时检查新列，缺列会退出。

直连已有数据库时，在仓库根目录设置 `DATABASE_URL` 后执行一次迁移。不加 `--migrate` 时只检查表结构。

```bash
bash deploy/scripts/check_gateway_schema.sh --local --migrate
```

仓库内的集群部署脚本默认只读检查列名、类型和可空性。检查失败会在替换二进制文件前退出。`REQUIRES_CLUSTER` 执行 `bash deploy/scripts/check_gateway_schema.sh --migrate` 可单独迁移并检查集群内的 PostgreSQL。`bash deploy/scripts/deploy_gateway.sh --migrate` 会在检查通过后继续部署。

升级前排空在途请求，避免新旧版本同时重置租户。核对时按租户和请求 ID 检查以下记录。

- Redis 的 `ZRANGE quota:<tenant>:pending 0 49 WITHSCORES` 列出最早的待结算 ID，分值为预扣时间的 Unix 毫秒。用 `HGETALL quota:<tenant>:req:<request>` 检查预扣和账户版本。新预扣不自动过期，成功结算后保留一小时。旧预扣沿用原有过期时间，未补建索引。
- PostgreSQL 的 `total_tokens` 表示申报量，`charged_tokens` 表示确认扣款。余额不足时两者可能不同。`settlement_state = 'SETTLED'` 表示已确认，其他非空状态需要核对。历史行的新列为 NULL。成本仍按申报用量估算。
- Prometheus 的 `hetero_gateway_settlement_attempts_total` 按结果统计尝试次数，包含重试。日志保留请求 ID、申报量及失败原因。预扣失败且未转发的请求没有推理账单。

重置租户时，网关将当前待结算索引移到 `quota:<tenant>:pending:archive:<重置前的账户版本>`，保留请求详情。未核对的归档和隔离记录不会自动删除。

在 `gateway/` 下设置指向目标实例的 `REDIS_URL`。`go run ./cmd/reconcile -tenant "$tenant"` 只读列出最早的 50 笔预扣及其时间。仅在核对日志并确认请求未转发后，才可执行 `go run ./cmd/reconcile -tenant "$tenant" -release-unforwarded "$request" -reserved-at-ms "$timestamp"`。此命令按零用量解冻，拒绝时间戳不匹配的预扣，不写推理账单。

核对完毕后，在 `gateway/` 下按记录类型选择一条命令。`retain` 是从核对时起算的保留时长，使用 Go 时长格式，例如 `720h`。保留期由操作人指定，最短一秒。命令不结算、不修改余额。

```bash
go run ./cmd/reconcile -resolve-dead "$dead_id" -retain "$retain"
go run ./cmd/reconcile -tenant "$tenant" -resolve-archive "$request" -epoch "$epoch" -retain "$retain"
```

`dead_id` 取隔离流中的事件 ID，勿使用原流的 `source_id`。核对后，事件移至 `ledger:usage:dead:v1:resolved:<dead_id>`。归档请求从旧索引移除，原请求 hash 标为 `archived`。Redis 在保留期结束后删除相应键。当前账户版本的请求不能按归档处理。

待结算列表包含仍在运行的请求。出现 `ACCOUNT_CHANGED` 时检查租户重置记录，禁止用旧请求扣减新账户。网关不会自动退还无法确认的扣款，需逐笔核对。

回滚前停止接收新请求，等待在途请求结束。旧网关不会读取账单流，须等 `XLEN ledger:usage:v1` 返回 0 后再切换版本。保留新增列和 Redis 记录。

## 账单重试与限流

结算 Lua 脚本将请求用量、按结算时价格计算的成本和实际扣款写到共享 Redis Stream `ledger:usage:v1`。预扣失败且未转发时只尝试解冻。结算结果无法确认时，网关另行尝试写入待核对事件。Redis 持续不可写时只能检查日志和预扣记录。

消费者每批最多读取 64 条，PostgreSQL 事务提交后按事件 ID 删除。数据库写入失败时从 200 ms 开始退避，最长 5 s。多个副本可能重复消费，PostgreSQL 按请求 ID 去重，已确认扣款可覆盖未确认状态。消费者先按租户 ID 排序并锁定 PostgreSQL 行，再读取 Redis 余额，防止消费副本间旧快照覆盖新值。

- 共享流积压达到 4096 条时，新请求在预扣前返回 503，已受理请求仍可写入。此阈值沿用原内存队列容量，尚未通过生产负载校准。
- 监控 `hetero_gateway_ledger_pending` 时跨副本取最大值，避免重复计数。结合 `hetero_gateway_ledger_flush_failures_total` 和日志定位失败。缺少账户或数据库不可用时，原批次仍会等待重试。
- `hetero_gateway_ledger_quarantined_total` 增长时，用 `XRANGE ledger:usage:dead:v1 - + COUNT 10` 查看原事件、`source_id` 和 `reason`。网关隔离格式错误、整数越界和部分 PostgreSQL 数据错误。按请求 ID 核对扣款和已入库记录，避免重复结算。隔离写入失败时保留原事件。
- 退出时先等待 HTTP 请求结束，再停止消费者并尝试排空。超时后保留已写入 Redis 的事件。进程在结算前退出、Redis 数据丢失、强制关闭时尚未完成结算的请求仍需核对。
- `REQUIRES_CLUSTER` 验证已有 Redis 使用 AOF、持久卷和 noeviction。暂停 PostgreSQL 写入后恢复，再在提交和删除事件之间重启消费者，核对每个请求只有一行账单、扣款不重复、积压归零。

## 请求处理

1. [HTTP 处理函数](internal/proxy/handler.go) 校验 API 密钥。[预扣脚本](internal/meter/lua.go) 在一次调用中检查每分钟请求数、Token 数和余额。额度不足返回 429，计量服务不可用返回 503。
2. [节点探测](internal/router/discovery.go) 定期读取 `/health` 和 `/metrics`。[路由器](internal/router/scorer.go) 先按健康状态、模型和已知显存筛选节点，再执行 `auto`、`round-robin` 或 `least-conn`。显存门槛由模型名估算，不能保证模型一定能加载。
3. 对 SSE 请求，网关设置 `stream_options.include_usage`。正常结束时优先使用上游的 `usage`。内置 Mock 节点还会逐事件报告累计用量。支持该选项的外部节点可在 `BACKEND_ENDPOINTS` JSON 或节点注册参数中设置 `"continuous_usage": true`，网关会向该节点发送 `stream_options.continuous_usage_stats=true`。
4. [账单消费者](internal/meter/outbox.go) 读取 Redis Stream。[PostgreSQL 写入逻辑](internal/meter/ledger.go) 在同一个事务中保存账单和租户余额。

## 路由状态与恢复

网关在选路时预占本地在途名额，转发前重新检查地址、模型、接流模式和熔断状态。等待首选节点期间失效的备用节点不占用转发次数。传输错误及 HTTP 502、503、504 可触发故障转移，其他 HTTP 错误按原状态交付。已交付的 SSE 不重放。每次尝试结束后释放名额，所有尝试共用一笔预扣和一次最终结算。

同一 NodeID 换址会清空健康、模型和遥测状态。地址版本隔离旧实例的失败与释放操作，探测版本阻止迟到的成功、失败和提前摘流写回。同地址注册保留状态，注册接口只探测目标节点。地址未改变的进程重启不会自动更新地址版本。

集群内运行时，网关默认通过 `client-go` Dynamic Informer 监听命名空间内的 `GPUAllocation` 对象。启动阶段先完成全量 `List` 重建弹性节点注册表，再开放流量；运行期收到新增、更新或删除事件时同步增删后端并在状态切换时触发即时探测，`/healthz` 返回 `gpuallocation_synced` 字段。

Agent 的节点级指标优先于模型标签，避免多个模型别名重复计算运行数。建议先更新 Agent。网关兼容旧指标，但旧代理模式下的重复总量无法可靠去重。代理缺失运行数或等待数时，网关将这次遥测标为无效。已在线节点可短时沿用此前样本。首次上线及摘流后恢复均要求完整探测。

| 环境变量 | 默认值 | 行为 |
| --- | --- | --- |
| `ROUTING_MAX_METRICS_AGE` | 3 个轮询间隔加 1.2 秒 | 超期后排除节点。设为 `0` 关闭年龄限制 |
| `ROUTING_STRICT_METRICS` | `false` | 开启后探测失败或缺失运行数、等待数、KV 样本即排除 |
| `CIRCUIT_COOLDOWN` | `0` | 被动熔断后等待指定时长，再由成功探测触发恢复 |
| `CIRCUIT_HALF_OPEN` | `false` | 开启后每个网关进程对每个半开节点只允许一笔在途试探。正常完成的 HTTP 200 解除熔断，客户端断连只释放名额 |
| `ROUTING_PREFIX_TTL` | `0` | 按最近一次成功记录计时。零值关闭时间淘汰，仍校验地址版本并按 LRU 限制为 4096 条 |
| `ROUTING_OMIT_FACTOR` | 空 | 设为 `local` 时只用 Agent 上报的运行数，保留在途计数供对照 |
| `ROUTING_TRACE` | `false` | 仅在隔离实验环境开启。日志包含请求 ID、候选分项、排除原因、上游尝试和最终状态 |
| `GPU_UNIT_PRICES` | 空 | JSON 对象，覆盖各 GPU 型号的相对单价（如 `{"MetaX-C500-32G":0.45,"H100-80G":2.0}`）；未列出型号回落为 `1.0` |
| `ROUTING_KV_THRESHOLD` | `0.75` | KV 缓存二次拥堵惩罚的起始阈值（开区间 `0..1`） |
| `GPU_ALLOCATION_WATCH_ENABLED` | 集群内自动开启 | 开启后通过 `client-go` Dynamic Informer 同步 `GPUAllocation` 声明；设为 `false` 关闭 |
| `GPU_ALLOCATION_NAMESPACE` | 当前 Pod 命名空间 | 监听 `GPUAllocation` 的命名空间，非集群环境回落为 `kube-hetero-ai` |

时长参数使用 Go 时长格式，如 `500ms`。默认遥测有效期是可调策略，尚未用真机负载校准。健康探测耗时包含 Agent 的上游检查，只有 `tcp_info` 表示直接连接的 TCP RTT。追踪中分别记录 `health_probe_ms`、`tcp_rtt_ms` 和评分使用的 `rtt_source`。

### 本地验证

在 `gateway/` 运行以下命令。突发测试固定两台同配置节点的遥测，保持全部请求在途，检查 `auto` 和 `least-conn` 是否使用 `max(observed_running, local_inflight)`。该测试只验证分配，不测推理延迟。

```bash
go test -race -count=20 -run 'Test(DiscardStaleProbe|InstanceIsolation|MetricsAndRecovery|SkipStaleFallback|DelayedFailureAfterReplacement)' ./internal/router ./internal/proxy
go test -v -count=1 -run TestBurstAdmission ./internal/router
go test -run '^$' -bench BenchmarkSelectAndAcquire -benchmem ./internal/router
```

`REQUIRES_CLUSTER` 按[真机路由实验](../benchmark/README.md#真机路由消融的验收条件)固定负载，先运行完整评分，再设置 `ROUTING_OMIT_FACTOR=local` 重启实验网关，脚本增加 `--omit local`。两组均使用 `--policy auto --require-trace --require-telemetry`。严格对照要求统一 RTT 来源，并要求基准组至少一次因本地在途数提高评分使用的运行数。校准前保留原始模型参数、逐请求报告和异常样本。

## 请求限制和流式响应

请求可指定 `max_tokens` 或 `max_completion_tokens`，两者同时指定或上限非正时返回 400。省略时，网关向上游显式发送 `max_tokens=256`。网关将两种字段统一转为 `max_tokens`，按输入估算量加 `n × max_tokens` 预扣，默认 `n=1`。

[转发代码](internal/proxy/upstream.go) 最多尝试两个候选节点。构造请求失败时记录节点 ID 和错误，继续尝试下一个候选。收到可转发的上游响应后，不再换节点重试。

| 场景 | 客户端看到的结果 | 账单和节点状态 |
| --- | --- | --- |
| 请求体超过 32 MiB，包括未声明长度的分块请求 | 413 | 不预扣，不请求上游 |
| 非流式响应超过 32 MiB，或流式请求的错误响应超过 1 MiB | 502，不转发截断内容 | 按零用量结算，日志记录请求 ID 供核对，不标记节点故障 |
| 客户端取消请求或写回失败 | 连接已断开 | 记 499 和 `disconnected=true`，不标记节点故障 |
| 上游读取超时 | 首个事件写出前返回 504，之后结束流 | 记 504，标记节点不可用 |
| SSE 缺少完整的 `[DONE]`、事件数据损坏或上游返回错误事件 | 首个事件写出前返回 502，之后结束流 | 记 502，标记节点不可用 |
| 单个 SSE 事件超过 4 MiB | 首个事件写出前返回 502，之后结束流 | 记 502，记录请求 ID 供核对，不标记节点故障 |

网关以空行识别完整事件。响应头发出后，HTTP 状态码保持 200。流中断时，网关不会补发 `[DONE]` 或在流尾追加 JSON 错误。客户端应检查结束事件，运维人员可按 `X-Request-ID` 查询账本中的 `status_code` 和 `disconnected`。

上游返回完整的 `usage` 且之后没有新内容时，按上游统计结算，`usage_source` 为 `upstream_reported`。缺少 `[DONE]` 仍记为上游异常。客户端断开时只统计写入和刷新均成功的事件。已有累计用量但后续增量缺少统计时，只估算新增部分，记为 `mixed_stream`。缺少累计用量时，网关统计每个候选回复的 `token_ids`，记为 `stream_token_ids`。没有 ID 时按非空增量估算，记为 `estimated_stream`。估算时每个候选回复的正文、推理内容或工具调用在同一事件内合计一次，单个增量可能含多个 Token。写入成功不能证明客户端收到全部内容。

可设置 `TOKENIZER_URLS='{"qwen":"http://127.0.0.1:18000/tokenize"}'`。配置的服务会收到消息、工具和模板参数，只能使用可信地址，模型与模板必须与推理端一致。网关在预扣前调用该服务，超时为 3 秒，不跟随重定向。调用失败或计数无效时返回 503。未配置的模型仍按内容估算，配置 JSON 解析失败会记录日志并使用估算。

使用分词结果且没有上游用量时，账单按输出来源分别记为 `tokenized_prompt_stream_ids`、`tokenized_prompt_estimated_stream` 或 `tokenized_prompt`。客户端可在兼容的 vLLM 请求中设置 `return_token_ids: true`。首个事件可能带上所有输入 ID，慢客户端读完它之前，网关可能已刷新更多输出。

非流式成功响应缺少统计时只估算输入量，记为 `estimated_prompt`。没有可用统计或估算时记为 `unknown`，按零用量结算。历史记录的来源可为 NULL。`upstream_prompt_tokens` 和 `upstream_completion_tokens` 保存有效的上游统计，便于核对断连时的差额。

## 构建与验证

从仓库根目录执行单测。

```bash
(cd gateway && go test -v ./...)
```

`REQUIRES_CLUSTER` 部署网关并执行集群测试。

```bash
bash deploy/scripts/deploy_gateway.sh
bash deploy/scripts/verify_gateway.sh
```

## 流式首字延迟

`hetero_gateway_ttft_seconds` 从开始转发计时，到首个正文、推理或工具调用增量刷新成功为止。工具调用只有名称或非空参数才算有效增量。一个候选回复在同一事件中包含多个字段时只估算一次。

`hetero_gateway_first_delta_seconds` 用 `kind="reasoning"` 和 `kind="content"` 分别记录首次推理内容和首次正文的延迟，起点与 TTFT 相同。同一请求每类最多记录一次。推理阶段断连且未写出正文时，没有正文样本。

## 多模态预扣

`auto` 按模型、首条消息的角色和完整文本记录最近一次成功处理的节点。首条消息按每两个字符约一个 Token 估算，最多计入本次输入量。前缀奖励取预填充代价和原有奖励上限中的较小值。短系统提示后面的长消息不会增加奖励。节点匹配不能证明引擎缓存命中。

`round-robin` 先按节点 ID 排序，再用进程内的原子计数器选择起点。节点集合不变时，发现服务返回顺序不会影响轮询。不同网关进程的计数器互相独立。

`IMAGE_TOKENS_PER_MODEL` 接受模型名到单张图片预扣量的 JSON 映射，例如 `{"vision":512}`。示例数值仅用于说明配置格式。未匹配模型、非正数或配置解析失败时沿用每张 1024 Token。多图逐张累加。网关不下载图片，不按 Base64 长度计费。未知内容块没有单独的 Token 估算。图片或未知内容块会禁用该请求的文本前缀亲和。总预扣超出账单整数范围时，在预扣前返回 400。

## 节点显存要求

在 Agent 上将 `MODEL_DEPLOYMENTS` 设置为按服务别名索引的 JSON 对象。例如，以下配置用于说明字段格式，显存要求应按节点上的实际部署填写。

```json
{"vision":{"required_vram_gb":28,"quantization":"Q4","offload":"cpu"}}
```

Agent 在 `/health` 的 `model_deployments` 中只返回 `served_models` 已列出的别名。网关按请求模型名精确查找，比较 `required_vram_gb` 与节点总显存。量化和卸载方式仅供核对，不再重复扣减显存要求。配置不会为推理引擎添加别名或改写请求模型名。

未配置或配置无效时，网关按名称中的完整规格估算。35B-A3B 按 35B 筛选，35B-INT8 与 35B-FP8 使用相同门槛。13B 不再误匹配 3B，未单独配置时沿用未知规格的 8 GB 默认值。旧节点未上报总显存时仍跳过显存比较。名称估算无法确认模型能否装入显存，建议为每个实际部署填写要求。
