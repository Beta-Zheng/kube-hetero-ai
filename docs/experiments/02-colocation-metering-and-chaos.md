# 在离线混部、并发配额计量与集群故障注入

所有原始 JSON 文件与有效性说明见 [实验结果归档索引](../../benchmark/results/ARCHIVE.md)。

## 实验 3：单卡在离线混部显存隔离与弹性抢占（C500 64GB）

数据来源：[real_c500_exp3_baseline.json](../../benchmark/results/real_c500_exp3_baseline.json)、[real_c500_exp3_colocation.json](../../benchmark/results/real_c500_exp3_colocation.json)。

- **单实例混跑基线**：在线 TTFT P99 `965.59 ms`（P50 `120.61 ms`），在线吞吐 `142.80 tok/s`，离线吞吐 `177.71 tok/s`（GPU 利用率 `68%`，功耗 `193 W`）。
- **双实例并发（常驻后端接在线流量，弹性后端处理批请求）**：在线 TTFT P99 降至 `225.23 ms`（降幅 `76.67%`），在线吞吐 `152.14 tok/s`，离线吞吐 `95.46 tok/s`（合计 `247.60 tok/s`），GPU 利用率 `87%`（显存 `54.1 / 64 GiB`，功耗 `211 W`）。
- **已预热的弹性后端加入在线路由**：注册与一次网关探测请求合计耗时 `1.52 s`（`1518.76 ms`），双实例在线合计吞吐为 `229.65 tok/s`（TTFT P99 `368.54 ms`）。

> 说明：下图仅反映上述 C500 负载。计时前批请求已经结束，探测经网关轮询，单次请求不能证明命中新增后端。该耗时不含 Kueue 抢占、显存释放或模型加载。参见[分时复用实验](gpu-time-sharing.md)。双实例仍共享计算单元，高算力争抢场景下仍会存在 SM/计算核心干扰。

![Exp 3 Colocation Isolation](../charts/exp3_colocation_isolation.png)

## 实验 4：并发配额防透支、流式断连计费与 Spot 故障转移

- **并发预扣与断连结算**（[real_c500_exp4_finops.json](../../benchmark/results/real_c500_exp4_finops.json)）：50 路并发请求中 19 笔成功、31 笔因余额不足返回 HTTP 429，结束后账户余额 `498`、已用 `1002`、冻结 `0`。另一组 10 条 vLLM SSE 请求中 3 条中途断连，网关按非空增量估算每条断连为 `4` 个输出 Token，账户冻结归零。
- **Spot 节点故障检测与摘流**（[real_a100_spot_failover.json](../../benchmark/results/real_a100_spot_failover.json)）：对 A100 40GB 上解码中的 `vLLM` 发送 `SIGKILL` 后，`/v1/models` 探测在 `161.52 ms` 内检出 `ConnectError`；4 条在途 SSE 流在收到 `21` 个 chunk 后于 `475.56–483.92 ms` 内返回 `RemoteProtocolError` 并关闭；杀进程后显存占用由 `33506 MiB` 降至 `6 MiB`。

![Exp 4 Quota and Spot Failover](../charts/exp4_quota_and_failover.png)

## 实验 5：K8s 集群故障注入与跨厂商故障切换

- **集群 Mock 校验与故障注入**（`make verify-mock`、`make test-chaos`）：100 路并发结束后配额守恒（`balance=512, used=1488, frozen=0`）；Spot 节点故障后 3 秒内完成摘流；慢节点 3 次客户端超时断连均记为 `499`（`disconnected=t`），节点保持健康（`0 failures`）；`probe_switchover_race.sh` 连续 3 轮上线均稳定进入 `Online`（`reproduced: false`）。
- **C500 单卡真机端到端（`c500-real-0`）**：`vllm-metax 0.26.0`（`Qwen3.5-9B`）经 K8s Gateway 完成 96 笔流式并发与 2 笔 SSE 断连（TTFT P50 `164.8 ms`、P99 `412.4 ms`），PostgreSQL `usage_records` 写入 109 条正常记录（`26269` Token）和 2 条断连记录（`1207` Token）。
- **C500 + A100 跨厂商切换（`c500-real-0` + `a100-real-0`）**：双节点并发服务期间将 `c500-real-0` 置为 `offline`，后续 6 笔请求全部切往 `a100-real-0`（TTFT `455.9–866.8 ms`），PostgreSQL 按节点记录全部账单（`a100-real-0` 24 条、`c500-real-0` 12 条）。

![Grafana C500+A100 Dual Real GPU](../grafana/c500-a100-dual-real-2026-12-02.png)

## 补充验证：小模型功能回归与控制器重启恢复

- **前缀缓存与图片计量**：详见 [A100 图片用量和前缀缓存](../../benchmark/README.md#A100-图片用量和前缀缓存)。单卡双进程仅用于验证路由策略逻辑，不能外推多卡吞吐。
- **控制器重启恢复**（[k3d_kueue_restart.json](../../benchmark/results/k3d_kueue_restart.json)）：在 k3s `1.31.5` + Kueue `0.10.2` 环境下手动扩容触发抢占，在离线 Pod 尚未退出时终止并重启 Controller。重启后控制器复用原占位 Job，待离线 Pod 完全退出后再允许远端后端接收在线请求（抢占次数为 1）；缩容后占位 Job 与对应 Workload 均已清理，离线 Pod 恢复运行。本测试中 Agent 与网关接口为 Mock，离线容器仅执行等待命令，未覆盖 KEDA 触发与真实显存释放。
