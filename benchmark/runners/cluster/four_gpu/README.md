# 四容器分时复用实验（REQUIRES_CLUSTER）

四台同时使用约 4 小时，预算上限 16 卡时。以下均为计划。先验证三台在线节点能否在低负载时满足业务目标，再测把第四台交给离线任务能多完成多少工作，以及恢复在线容量需要多久。

接手任务请先读 [neon 交接文档](HANDOFF.md)，确认工作区版本、实验命名空间和真机前置条件。

## 自动重放入口

提前把本目录放到能直接访问 Gateway Pod IP 和 SSH 转发的 Linux 中转机。需要 Python 3.10+、httpx、kubectl 和节点时钟同步。先运行以下演练，使用全新输出目录。

```sh
python campaign.py mock --out drill-01
```

mock 使用进程内 HTTP、模拟 Kubernetes 对象和内存 SQLite，重放 SSE、批任务中断恢复、模拟休眠与释放、两个顺序相反的对照轮次及复位。模拟夹具提供合成的设备证据，所有报告标记为 Mock。禁止用其耗时推算 GPU 性能。

### 真机启动前（REQUIRES_CLUSTER）

1. 更新四个容器的 Agent 和 metax_probe.py，设置 EXPERIMENT_DEVICE_CHECK=1，仅向实验私网开放 /experiment/device。容器必须各自只看到一张目标卡。C500 先运行 `python metax_probe.py --external`，保存 mx-smi、mx-smi -L、mx-smi sgpu --show-mode 原始输出。sGPU 允许作为前三台中的外部推理节点，按父卡去重，报告 shared=true。功耗可能是父卡功耗，不可据此归因到子设备。
2. 准备专用命名空间、独立 Gateway 池、独立副本信号 Deployment 和离线 Job。按下文准备资源，第四台必须是可做显存交接的 A100。启用 Agent 休眠能力，GPUAllocation 初始关闭 sleepOnScaleDown、maxScaleDownDelaySeconds 和 capacityUnits，surgeReplicas 设为 2。初始信号为 1，离线任务已运行并有持续输入。按整个窗口准备充足的固定长度同分布批输入，使用同一个 Job 和数据库，按时间区间统计，任务完成后不能继续试验。
3. 给实验对象加标签 `kubectl -n "$NS" label gpuallocation "$ALLOC" hetero.ai/experiment=four-gpu`。暂停该对象的 KEDA，确认没有 HPA 写同一 Deployment。脚本直接调整副本信号来固定切换时刻，Kueue、Controller、Agent 仍负责真实交接。不要对现有五节点模拟池执行真机命令。
4. kubectl 需要读取 GPUAllocation、Deployment、HPA、ScaledObject、Pod、Job，能 patch 实验 GPUAllocation、调整 Deployment scale 和在批任务 Pod 执行只读 SQLite 查询。设置 GATEWAY_KEY 为专用实验租户密钥，预留所有重放、校准和冒烟请求的额度。不要把密钥放进命令行或输出目录。
5. 提前准备在线输入 JSON 字符串数组。END 固定为 GPU 供应商的实际到期时间，含 UTC 偏移，如 YYYY-MM-DDTHH:MM:SS+08:00。LOW、HIGH 为校准候选请求每秒，SLO_MS 是预先约定的 TTFT 上限，均需实验者提供。下面使用 Bash。

```bash
args=(--model "$MODEL" --namespace "$NS" --allocation "$ALLOC" --end "$END"
      --prompts prompts.json --low "$LOW" --high "$HIGH" --slo-ms "$SLO_MS"
      --seconds 180 --tokens 64)
python campaign.py check "${args[@]}" --out preflight-01 &&
python campaign.py run "${args[@]}" --out real-01
```

check 读取四个 Agent 和实时设备信息，检查模型、物理 UUID、显存、采样新鲜度和控制对象，核验批任务 UID、时钟、SQLite 进度和各 Gateway 的路由及 SSE。check 会产生真实计费请求，不切换副本。run 重做预检，再对三台和四台各执行两档负载，试休眠、唤醒和卸载，随后重放 ABCD 和 DCBA。每个试次三个等长阶段，C/D 在第二阶段开始请求上线，第三阶段开始交回批任务。D 先预热再休眠，C 要求完整卸载。以实际切换时刻和工作量为准。脚本不自动选择业务 SLO 或声称已找到饱和点。

每次试验最多 15 分钟，校准最多 15 分钟，最后预留 15 分钟（复位最多 10 分钟）。完成内置预检时至少还需 90 分钟才开始第一轮，建议预留 150 分钟以上跑完两轮。第二轮剩余预算不足时整体跳过。切换超过单阶段、命令报错或遥测失真会停止并尝试恢复副本 1、关闭休眠。复位失败时查看 events.jsonl 的 restore_failed，恢复连接后核对 Deployment、副本状态、实际进程和 batch_ready。SIGKILL 或中转机失联时需要人工恢复，不能靠本机 finally。复位不会删除长期运行的离线 Job，也不会停止 GPU 容器。

保存 plan.json、trace.json、calibration.json、逐请求 JSONL、events.jsonl 和 results.json。核对每组 valid、trace_sha256、每节点计数、三级负载的完成率与达标率、派发延迟、批任务唯一提交数和硬件样本。valid 表示流程完成且关键路由发生，业务 SLO 需另行判断。输入和设备证据仅在受控目录留存。后面的额外双峰、故障注入、账本核对是独立可选实验，不包含在 campaign.py 中。

## 申请前

沿用 SSH 隧道。保留原 C500 和 A100 的端口，新增各自的第二台。端口是运行脚本的机器看到的回环地址。

| Agent ID | 容器 | 本地端口 | 职责 |
|---|---|---|---|
| c500-real-0 | C500 32G | 18001 | 常驻 |
| c500-real-1 | C500 32G | 18002 | 常驻 |
| a100-real-0 | A100 40G | 18003 | 常驻 |
| a100-real-1 | A100 40G | 18004 | 唯一切换对象 |

1. 提前构建当前 Agent、Controller、Gateway，更新 CRD，隔离实验队列、租户和发现范围，排除 Mock 后端和旧 HPA。准备同一模型、权重散列、分词器、精度、上下文长度及兼容镜像。先尝试旧实验的 Qwen3.5-9B，按 32G 实机验证 KV 空间，无法容纳时四台统一换小模型并重新校准。
2. 将每个容器 Agent 的 8000 经原 SSH 通道转到中转机对应端口。若脚本在另一台机器上，沿用 SSH -L 将四个端口和 Gateway 的 30080 转到本机同号端口。使用原私网转发地址注册，逐个从 Gateway 和 Controller Pod 核验 /health 的 node_id，逐个 Gateway 核验路由表。Pod 内的 127.0.0.1 指向自身。限制管理端点访问，禁止公开引擎开发接口。
3. 保存 nvidia-smi、mx-smi 原始输出、容器设备映射、驱动、PID 视图与时间偏差。核对四个独立设备或记录实际共享限制。按 [Controller 配置](../../../../controller/README.md) 核验第四台 UUID、共享锁、进程组、空闲显存和鉴权。检查容器内可以解析设备工具报告的进程。C500 只测外部服务。无法确认设备、进程或独占交接时保留 A/B，跳过 C/D 物理交接结论。
4. 在本目录执行以下命令。check 校验四个 Agent 的身份、采集模式、真实采样、模型、代理与三个常驻节点就绪。另做每台的推理冒烟和 Gateway 实际请求，检查计费和路由，持续保存硬件原始采样。

```sh
python replay.py "$MODEL" check
docker build -t real-batch:local .
```

## 批任务

独立试跑使用外部批服务，自动交接按下文生成设备专用清单。prompts.json 是非空字符串数组。BATCH_URL 指向第四台独立离线推理进程的私网 API 根地址，密钥由 BATCH_KEY 提供。不要指向 Gateway 或停止接流的 Agent。独立试跑的每个实验轮次使用新的数据库，同轮抢占恢复保留文件、模型标识、输入顺序和生成上限。

```sh
python batch.py "$BATCH_URL" "$BATCH_MODEL" prompts.json "$RUN.db" --tokens "$TOKENS"
```

Kueue 联调前，将镜像导入执行节点或替换为可拉取的固定镜像。在实验命名空间（`$NS`）准备 batch-<ID> Secret（BATCH_URL、BATCH_KEY、MODEL、TOKENS）、real-prompts ConfigMap（prompts.json）和 real-checkpoints PVC（支持 SQLite 文件锁和持久写入，单写者）。按 Job UID 分库，重建 Job 会开始新一轮。SIGTERM 中止在途请求，未完成时退出码 143。用同一个 Job 恢复，检查 results.item 唯一性、输出及 tokens。数据库包含模型输出，归档时限制访问。

**自动交接配置（REQUIRES_CLUSTER）**

1. 为每台设备准备唯一的 DEVICE_UUID，令 ID 为设备 UUID 的小写形式。运行 `python device_queue.py "$DEVICE_UUID" --namespace "$NS" > device.yaml`，先执行 `kubectl create --dry-run=server -f device.yaml`。模板使用已有的 flavor-elastic-gpu 和两种优先级。核对 Job 的镜像、Secret、PVC 和命名空间。不要直接提交通用 job.yaml。
2. GPUAllocation 设置 node.deviceUUID 为原 UUID，gpuResource 为 hetero.ai/<ID>，queueName 为 ID，offlineJobLabel 为 hetero.ai/device=<ID>，batchEngine 为 true。资源和队列必须专用。只在一台执行节点上为该资源登记容量 1。可用仓库根目录的 `GPU_RESOURCE="hetero.ai/$ID" GPU_CAPACITY=1 bash deploy/scripts/advertise_gpu_resource.sh` 登记代理资源。登记操作只提供调度计数，仍要核对远端物理设备。
3. Agent 配置 ENGINE_BATCH_ARGV 为本地固定的离线引擎参数数组，结尾必须为 `["--host","127.0.0.1","--port","8182"]` 这四个参数。在线引擎使用独立端口。ENGINE_BATCH_TOKEN 与 batch-<ID> Secret 中的 BATCH_KEY 一致并独立于控制密钥。Secret 的 BATCH_URL 填写 Pod 可达的 Agent 私网根地址加 /batch，MODEL 填离线模型名。保护通道，限制 Secret 和 Agent 的访问权限。
4. 执行 `kubectl create -f device.yaml`。检查 /health 中的 batch_pod、batch_ready 和设备进程。Pod 在启动阶段收到 503 会重试同一样本。缩容恢复后使用相同 Job UID 和新 Pod UID，确认旧 Pod 无法继续推理。每次切换记录 Kueue 条件、进程组和连续显存样本。禁止在同一设备同时运行独立批服务和 Agent 启动的批服务。

## 对照和时间

| 组 | 第四台 | 目的 |
|---|---|---|
| A | 全程在线 | 测在线容量上限，离线产出为零 |
| B | 全程离线批推理 | 测固定三加一配置 |
| C | 低负载跑批，高负载上线，缩容退出在线进程 | 测完整卸载与冷启动 |
| D | 同 C，缩容改用一级休眠 | 测显存残留、主机内存和唤醒代价 |

A 开始时四台就绪，B/C/D 开始时第四台停止接流。C/D 主对照关闭额外缩容等待，固定同一扩缩容信号、队列、工作量和时间轴。D 从已验证休眠状态起跑，检查实际阶段；回退到 Released 单列。额外做 C 组等待开关配对，重放相同的短间隔双峰，统计节省的启动次数和损失的离线工作量。

| 分钟 | 操作 |
|---|---|
| 0–30 | 隧道、设备、模型与监控预检，记录空闲及休眠显存 |
| 30–55 | 确认预检并启动 campaign.py run，三台和四台阶梯加压，选择低负载及三台开始违反 SLO 而四台仍满足的峰值。无区间则如实记录 |
| 55–175 | 计划两轮 ABCD、DCBA，每组预算 15 分钟含切换。按校准结果缩短轨迹，超时保留完整轮次 |
| 175–205 | 缩容等待配对，检查短峰和持续低负载 |
| 205–225 | 长 SSE 排空、批任务抢占恢复、单条隧道故障与重新接入 |
| 225–240 | 导出日志、状态、计费和结果，校验文件，仅清理实验转发与实验资源 |

## 单独使用 replay.py 重放与判定

trace.json 为按相对秒排序的 JSON 数组，每项含 at、prompt 和 tokens。预生成低、高、低三个阶段，固定请求内容和到达时刻。使用同一份文件和提前登记的首个非空内容延迟目标。脚本只产生在线流量，扩缩容由实验环境控制，批任务独立运行。GATEWAY_KEY 从环境读取。

```sh
python replay.py "$MODEL" "$ARM" --trace trace.json --slo-ms "$SLO_MS" --out "$RUN.jsonl"
```

- 保存逐请求派发偏差、TTFT、完成耗时、节点和状态。核对 trace 散列、请求总数、固定观察窗口和时钟。派发积压、未知后端、Mock 回退、切换未发生的轮次单列。按阶段计算达标数除以计划请求总数，失败或缺少 [DONE] 均计未达标。单列完成请求的 P95 和每节点流量。
- 对齐 KEDA、Job suspend、Pod 退出、设备释放、引擎就绪与首个成功请求的时间。保留 Workload UID 和条件、GPUAllocation 状态及每张卡的显存、利用率、功耗。核对客户端断开时的结算、预扣差额与账本，排空后无新增请求，旧请求正常结束。
- 按同一墙钟区间筛选 results.finished，汇总有效唯一条数和输出 token。每卡时有效产出等于有效条数除以四倍观察小时数。核验输出质量、截断和重算，不能将重算计为新增产出。在满足同一在线 SLO 下比较 C/D 与 A/B 的绝对增量，基线为零时不计算百分比。逐轮报告配对差，样本少时不推断统计显著性。
