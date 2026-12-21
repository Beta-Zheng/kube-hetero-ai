# 网关计量、路由与调度改进计划

2026-12-14 更新。Redis AOF 进程恢复、双网关账单重放和 Kueue 控制器重启已有独立测试。各实验环境和限制见[归档索引](../../benchmark/results/ARCHIVE.md)。尚未完成真实 GPU 的 KEDA 自动触发与抢占恢复验证。

下一轮按以下顺序执行（`REQUIRES_CLUSTER`）。

1. 两端部署新版 Agent，核对硬件采集来源与 KV 样本。独立网关按[真机消融条件](../../benchmark/README.md#真机路由消融的验收条件)复测完整评分与五个单项对照。此前单次基准因后端断开未通过校验。
2. A100 重新运行在线独占、单实例混部、双实例显存配额三组测试。记录收尾耗时、实际输入输出长度与 GPU 采样。
3. 分别验证 KEDA 抢占和离线作业恢复、含预热的 31 笔计费核对、非计划故障切换。已有计划下线记录仅覆盖主动切换。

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

1. 优先使用上游返回的完整 `usage`。已支持逐事件累计统计和多个候选回复。[A100 四并发测试](../../benchmark/README.md)发现长输入按字符估算为 11096 Token，模型实际报告 4200 或 4204。启用模型分词服务后，两类输入的预扣输入量与上游一致。输出可按事件中的 Token ID 计数。慢读对照中，8 笔断连请求比客户端最后读到的累计用量多 9 到 13 个 Token。网关按推理和正文分别记录首字延迟，已覆盖同一事件包含多个字段和空工具参数。网关写成功不能证明客户端已收到。
2. 已支持按模型配置图片预扣量，未配置时每张预扣 1024 Token。已覆盖远程 URL、Base64、多图和未知内容类型。[Qwen2.5-VL 实测](../../benchmark/README.md#A100-图片用量和前缀缓存)中，固定额度对 1344×1344 单图少估 1285 Token，分词服务在六组输入上与模型报告一致。含图请求不再仅凭文本相同就优先选择上次的节点，避免同文异图被误判。禁止将图片、提示词或密钥写入日志。
3. Agent 已通过 `MODEL_DEPLOYMENTS` 按服务别名上报量化、卸载方式和所需显存。网关优先采用节点声明，旧节点按模型名中的完整规格匹配。单测覆盖 35B-A3B、3B、13B、32B、INT8、FP8、Q4 与显存未知。保留模型、健康状态和在线状态检查。`Snapshot()` 必须深拷贝 `ServedModels`，读写前缀表时必须持锁。
4. [路由对照脚本](../../benchmark/run_routing_comparison.py) 已通过 Mock 测试。另用[单卡双进程](../../benchmark/results/real_a100_routing_fixed.json)核对策略、账单和引擎缓存计数。`REQUIRES_CLUSTER` 在至少两个独立 GPU 后端上用同一请求轨迹比较 auto、round-robin、least-conn。固定模型、引擎、输入输出长度、到达率、并发与缓存冷热，记录 TTFT 分位数、输出吞吐、失败率、每百万输出 Token 成本和样本量。分别统计同前缀请求被分配到同一节点的次数和推理引擎实际命中缓存的次数。缺少同条件对照时保留原权重。

## P1 调度与故障恢复

[GPUAllocation 控制器](../../controller/internal/controller/gpuallocation_controller.go) 是同步 K8s 调度与远端节点状态的 External Resource Reconciler。[本地测试](../../controller/internal/controller/gpuallocation_controller_test.go) 用新控制器读取保留的 API 对象和远端状态，覆盖以下重试场景。[k3d 实测](../../benchmark/results/k3d_kueue_restart.json)已覆盖控制器进程重启、Kueue 抢占和回收。远端接口使用 Mock，扩缩容由手动修改副本数触发。

- Job 已暂停但 Pod 尚未退出时继续等待。远端上线后若状态写回冲突，下一次调谐可能重复调用远端接口，但只累计一次抢占。在线实例数在状态写入成功后更新。只有离线 Job 全部暂停且活跃 Pod 为零才允许上线。对同一状态多次执行 Reconcile 时，只应有一个高优先级占位任务。
- 撤销扩容时按 `status.surgeJobUID` 区分同名任务，后台删除本轮占位 Job 并清理对应 Workload。旧状态缺少扩容时间时不计算切换和就绪耗时，记录为 0。状态使用 `client.MergeFrom(orig)` 写回。
- `REQUIRES_CLUSTER` 先更新 [GPUAllocation CRD](../../deploy/crd/hetero.ai_gpuallocations.yaml)，再升级控制器。旧 CRD 可能丢弃新增的 UID 字段。核对取消扩容时同名新 Job 和其他实例的 Pod 仍在。
- 接流模式为 `offline` 时，`/health` 仍返回 200，网关根据 `ready` 和 `slot_mode` 排除节点。弹性实例的 Service 不使用 `/ready` 作为就绪探针。

[双副本网关测试](../../benchmark/README.md#A100-计量与故障恢复)已覆盖 PostgreSQL 停机、网关进程退出和重启。两轮共 32 笔请求，恢复后逐笔对账通过。测试时 Redis 始终可用。

## 验证顺序

| 范围 | 执行方式 |
| --- | --- |
| 本地 | make lint、make test-unit、make test-race，或分别在两个 Go 模块执行 go vet ./...、go test ./...、go test -race -count=1 ./...，并运行 Python 语法检查与 Agent pytest |
| REQUIRES_CLUSTER | make verify-mock、make test-chaos，补充 Redis/PG 中断、消费者重启、Kueue 切换和控制器重启 |
| REQUIRES_CLUSTER 真机 | 固定部署条件回放路由负载，依次记录 KEDA 指标、Job 暂停、最后一个 Pod 退出、Agent 就绪和首次成功推理。分别报告单卡与集群的切换耗时 |

## A100 实验还缺哪些数据

[实验 6 的汇总文件](../../benchmark/results/real_a100_qwen4_v2_ablation.json)来自提交 `d1677de`。[Qwen3-4B 单卡复测](../../benchmark/README.md#A100-图片用量和前缀缓存)已保留 18 对冷、热请求和逐笔断连账单。[Qwen4 AWQ 复测](../../benchmark/results/real_a100_awq_context.json)已单独保存输入长度、返回码、耗时和错误信息。后续复测沿用以下记录方式。

- 长上下文测试逐次记录输入长度、耗时、返回状态和异常原因。早期 AWQ 29.5K 组有 3 次失败，未记录原因。后续单独复测 3 次均成功，不能据此推断早期失败原因。
- 前缀缓存测试保存每对冷、热请求的 TTFT。分别计算每组降幅的中位数和两组中位数的相对差，注明图表使用哪一种。
- 断连测试按请求 ID 比较上游用量、网关估算、Redis 扣款和 PostgreSQL 账单。分别统计正常结束、推理时断连和正文输出时断连的误差。
