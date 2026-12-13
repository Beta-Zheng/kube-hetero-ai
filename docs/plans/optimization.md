# 网关计量、路由与调度改进计划

2026-12-13 更新。P0.1 至 P0.7 已通过本地单测与 Mock 测试。真实 Redis、PostgreSQL 和 Kubernetes 故障测试尚未执行。下一步校验 SSE 断连和多模态请求的 Token 估算。

## P0.1 已实现的预扣与结算规则

[网关](../../gateway/internal/proxy/handler.go) 为每次 HTTP 请求生成一个 UUID。[Redis 脚本](../../gateway/internal/meter/lua.go) 按租户和请求 ID 识别重试。客户端重新提交 HTTP 请求会得到新的 ID，不能依赖此机制去重。

| 场景 | 当前行为 |
| --- | --- |
| 同一 ID、相同预扣量 | 返回已有预扣结果，不再冻结额度或增加 RPM、TPM 计数 |
| 同一 ID、不同预扣量 | 拒绝本次预扣。已有记录不变 |
| 预扣响应丢失且请求还没转发 | 网关用原 ID 尝试按零用量结算。找不到预扣记录时保留日志，不改余额 |
| 结算时连接中断 | 网关最多重试一次。两次调用共享独立的 3 秒超时，不受客户端取消影响 |
| 余额不足以支付全部用量 | 分别记录申报量和实际扣款，扣款后余额不低于零 |
| 租户已重置 | 旧请求不能扣减新账户的冻结额度。按请求 ID 核对旧记录 |

新预扣记录在结算前不会自动过期。结算成功后保留一小时，便于识别重复请求。没有充值或重置时，同一租户的可用余额、冻结额度和累计扣款之和应保持不变。

回归测试见 [lua_test.go](../../gateway/internal/meter/lua_test.go) 和 [handler_test.go](../../gateway/internal/proxy/handler_test.go)。

## P0.2 已实现的账单写入与故障恢复

旧版网关在内存队列满时丢弃账单，数据库写入失败时也会清空当前批次。提交 `0176b4a` 将队列改为 [Redis Stream](../../gateway/internal/meter/outbox.go)。

1. 结算脚本将用量、实际扣款和按当时单价计算的成本写入 Redis。积压达到 4096 条时，新请求在预扣前返回 503。已受理的请求仍可结算。
2. [账单写入协程](../../gateway/internal/meter/ledger.go) 按租户 ID 排序后锁定 PostgreSQL 中的租户行，再从 Redis 读取余额。事务提交后才删除对应事件。若提交成功但删除失败，下次写入时数据库按请求 ID 去重。
3. [网关退出时](../../gateway/cmd/gateway/main.go) 先等待 HTTP 请求结束，最多等 5 秒。然后停止后台消费，再用最多 5 秒处理剩余事件。已写入 Redis 的未确认事件可在下次启动时重试。

[本地测试](../../gateway/internal/meter/ledger_test.go) 模拟了写入失败、提交后确认失败和队列积压。仍需在集群验证重启恢复、多个副本同时写入以及停机时最后一笔 SSE 账单。Redis 持续不可写或进程在结算前退出时，需要人工核对。升级与回滚步骤见[网关说明](../../gateway/README.md)。

## P0.3 已实现的请求限制与断连处理

[网关](../../gateway/internal/proxy/handler.go) 在预扣前检查请求体大小。[转发代码](../../gateway/internal/proxy/upstream.go) 按完整 SSE 事件写入客户端，分别处理客户端断开、上游超时和缺少结束事件。HTTP 状态与账本状态的对应关系见[网关说明](../../gateway/README.md#请求限制和流式响应)。

- [边界测试](../../gateway/internal/proxy/upstream_test.go) 覆盖已知长度和分块请求、响应超限、无效地址、首个事件前后超时及写入和刷新失败。
- [代理测试](../../gateway/internal/proxy/handler_test.go) 检查空流、损坏事件和不完整的 `[DONE]`，断连时验证账单状态与节点健康状态。
- [探测测试](../../gateway/internal/router/discovery_test.go) 检查无效地址和指标接口错误。探测失败不再用空指标更新节点。
- `REQUIRES_CLUSTER` 运行 `make verify-mock` 和 `make test-chaos`。核对每个请求只有一条账单，客户端取消时节点故障次数不增加，已开始的流不向其他节点重发。

## P0.4 至 P0.7 账单核对与部署

- P0.4 [异常事件测试](../../gateway/internal/meter/outbox_test.go) 检查错误记录与正常记录混排、重复隔离和隔离写入失败。数据库连接失败时保留批次。
- P0.5 重置账户时归档旧索引。[核对工具](../../gateway/cmd/reconcile/main.go) 默认只读，仅对已确认未转发的请求按预扣时间核对后解冻。
- P0.6 [部署检查](../../deploy/scripts/check_gateway_schema.sh) 在替换网关前检查账单列。Shell Mock 只验证脚本分支和错误返回。`REQUIRES_CLUSTER` 用旧库验证迁移、重复执行和类型不匹配时停止部署。
- P0.7 上游报告完整用量后断流时，按报告值结算并保留异常状态。客户端断开时优先采用已刷新事件的累计用量。字段和操作步骤见[网关说明](../../gateway/README.md)。

[保留期测试](../../gateway/internal/meter/retention_test.go) 使用模拟时间验证只有已核对的记录到期删除。[断连测试](../../gateway/internal/proxy/upstream_test.go) 验证失败事件的累计用量不计入扣款。数据库迁移和列检查共用一个事务，仍需在真实旧库验证回滚。

## P1 计量精度与路由

1. 优先使用上游返回的完整 `usage`。已支持逐事件累计统计和多个候选回复。无统计时仍需校验估算误差。后续区分首次返回推理内容和首次返回可见正文的时间。补充单个事件包含多个字段和空工具参数的测试。网关写成功不能证明客户端已收到。
2. 当前每张图片预扣 1024 Token。后续按模型配置估算值，分别覆盖远程 URL、Base64、多图和未知内容类型。用实测 usage 检查偏差。含图请求不再仅凭文本相同就优先选择上次的节点，避免同文异图被误判。禁止将图片、提示词或密钥写入日志。
3. 当前路由器按模型名为 35B 模型设置 36、56 或 80 GB 显存门槛，无法判断 CPU 卸载方式。改为由节点声明模型别名、量化、卸载方式和部署所需显存。已知配置优先，旧节点按模型名中的完整规格匹配。测试 35B-A3B、3B、13B、32B、INT8、FP8、Q4 与显存未知。保留模型、健康状态和在线状态检查。`Snapshot()` 必须深拷贝 `ServedModels`，读写前缀表时必须持锁。
4. 对同一请求轨迹比较 auto、round-robin、least-conn。固定模型、引擎、输入输出长度、到达率、并发与缓存冷热，记录 TTFT 分位数、输出吞吐、失败率、每百万输出 Token 成本和样本量。分别统计同前缀请求被分配到同一节点的次数和推理引擎实际命中缓存的次数。缺少同条件对照时保留原权重。

## P1 调度与故障恢复

[SlotLease 控制器](../../controller/internal/controller/slotlease_controller.go) 是同步 K8s 调度与远端节点状态的 External Resource Reconciler。现有测试已覆盖等待离线 Pod 退出和按 Job UID 清理 Workload。还需测试控制器在以下时刻重启后的行为。

- 分别在 Job 暂停后、Pod 退出前、远端上线后状态写回前重建控制器。只有离线 Job 全部暂停且活跃 Pod 为零才允许上线。对同一状态多次执行 Reconcile 时，只应有一个高优先级占位任务。
- 抢占中撤销扩容，后台删除占位 Job，清理对应 Workload，保留同名不同 UID 的新任务。模拟状态冲突和空时间指针，使用 `client.MergeFrom(orig)` 写回。
- 槽位为 `offline` 时，`/health` 仍返回 200，网关根据 `ready` 和 `slot_mode` 排除节点。弹性实例的 Service 不使用 `/ready` 作为就绪探针。

## 验证顺序

| 范围 | 执行方式 |
| --- | --- |
| 本地 | make lint、make test-unit、make test-race，或分别在两个 Go 模块执行 go vet ./...、go test ./...、go test -race -count=1 ./...，并运行 Python 语法检查与 Agent pytest |
| REQUIRES_CLUSTER | make verify-mock、make test-chaos，补充 Redis/PG 中断、消费者重启、Kueue 切换和控制器重启 |
| REQUIRES_CLUSTER 真机 | 固定部署条件回放路由负载，依次记录 KEDA 指标、Job 暂停、最后一个 Pod 退出、Agent 就绪和首次成功推理。分别报告单卡与集群的切换耗时 |

## A100 实验还缺哪些数据

[实验 6 的汇总文件](../../benchmark/results/real_a100_qwen4_v2_ablation.json)来自提交 `d1677de`。下一次运行时保留以下数据。

- 长上下文测试逐次记录输入长度、耗时、返回状态和异常原因。AWQ 29.5K 组有 3 次失败，现有记录无法判断失败原因。
- 前缀缓存测试保存每对冷、热请求的 TTFT。分别计算每组降幅的中位数和两组中位数的相对差，注明图表使用哪一种。
- 断连测试按请求 ID 比较上游用量、网关估算、Redis 扣款和 PostgreSQL 账单。分别统计正常结束、推理时断连和正文输出时断连的误差。
