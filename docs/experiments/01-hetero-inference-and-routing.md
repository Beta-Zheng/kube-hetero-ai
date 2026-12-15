# 异构单卡性能、Prefix Cache 与多节点路由

所有原始 JSON 文件与有效性说明见 [实验结果归档索引](../../benchmark/results/ARCHIVE.md)。下文用 `p` 表示实际输入 Token 数，`c` 表示并发数，`TTFT` 表示首 Token 延迟，`TPOT` 表示每输出 Token 平均生成耗时。

## 实验 1：异构单卡推理性能对比（MetaX C500 64GB vs NVIDIA A100 40GB）

测试模型为 `Qwen3.5-9B`（`BF16`）与 `Qwen3.5-4B`（小模型对照），固定 `max_tokens=64`。文中美元成本按参考单价（C500 `$1.20/hr`、A100-40GB `$2.40/hr`）折算，仅作相对比较。

- **短文本高并发（`p=181, c=16`）**：
  - C500 64GB（[real_c500_exp1.json](../../benchmark/results/real_c500_exp1.json)）：输出吞吐 `539.07 tok/s`，TTFT P50 `233.52 ms`，折算 `$0.6183/1M Out`。
  - A100 40GB（[real_a100_exp1.json](../../benchmark/results/real_a100_exp1.json)）：输出吞吐 `686.04 tok/s`，TTFT P50 `234.45 ms` / P99 `282.22 ms`，折算 `$0.9718/1M Out`。
- **长上下文（`p=3637, c=4`）**：
  - A100 40GB TTFT P50 `141.36 ms`、输出吞吐 `253.98 tok/s`；C500 64GB TTFT P50 `251.43 ms`、输出吞吐 `191.06 tok/s`。该档下 A100 首 Token 延迟低 `43.8%`，吞吐高 `32.9%`。
- **小模型对照（`Qwen3.5-4B` on A100 40GB，[real_a100_qwen35_4b.json](../../benchmark/results/real_a100_qwen35_4b.json)）**：
  - `p=181, c=16` 输出吞吐 `1003.00 tok/s`，TPOT `9.67 ms`，折算 `$0.6647/1M Out`。
- **27B 模型显存占用与吞吐（`Qwen3.8-27B` on C500 64GB）**：
  - `BF16`（[real_c500_27b_bf16.json](../../benchmark/results/real_c500_27b_bf16.json)）：权重占用 `50.22 GiB`，在 `gpu_util=0.95`、`max_model_len=8192/4096` 下均因剩余显存不足以分配 KV/Mamba 状态页而初始化失败。
  - `W8A8`（[real_c500_27b_w8a8.json](../../benchmark/results/real_c500_27b_w8a8.json)）：权重占 `32.8 GiB`（总显存占 `58,362 / 65,536 MiB`，冷启动 `324.8 s`）。`p=219, c=1` TTFT P50 `94.55 ms`、TPOT `30.48 ms`（`31.74 tok/s`）；`p=219, c=4` 输出吞吐 `102.84 tok/s`（TTFT P50 `282.98 ms`，折算 `$3.2414/1M Out`）；`p=1263, c=4` 吞吐 `74.40 tok/s`（GPU `89%`、`268 W`）；`p=3675, c=2` 吞吐 `32.90 tok/s`。

![Exp 1 C500 vs A100](../charts/exp1_c500_vs_a100.png)

## 实验 2：Prefix Cache 加速与网关策略验证

- **Prefix Cache 实测（`Qwen3.5-9B`，冷/热请求对比，目标长度 256–6144，`p` 为实际输入 Token 数）**：
  - A100 40GB（经 `hetero-node-agent` 代理，[real_a100_prefill_agent.json](../../benchmark/results/real_a100_prefill_agent.json)）：`p=199` `61.38 -> 55.11 ms`（`-10.22%`）；`p=1243` `122.76 -> 55.80 ms`（`-54.55%`）；`p=2449` `212.86 -> 60.34 ms`（`-71.65%`）；`p=3655` `294.20 -> 64.85 ms`（`-77.96%`）。
  - C500 64GB（[real_c500_prefill_prefix.json](../../benchmark/results/real_c500_prefill_prefix.json)）：`p=205` `45.67 -> 44.38 ms`（`-2.81%`）；`p=1250` `161.74 -> 47.35 ms`（`-70.73%`）；`p=2456` `294.35 -> 60.13 ms`（`-79.57%`）；`p=3662` `403.52 -> 78.72 ms`（`-80.49%`）。
- **Gateway E2E 策略校验**（[test_gateway_e2e.py](../../benchmark/test_gateway_e2e.py)）：在双节点 Mock 环境下将节点 A 的 KV 缓存水位设为 92%、排队数设为 15，验证新请求路由至空闲节点；同时验证网关按 27B 量化格式的显存需求过滤低显存节点。
- **3 节点 C500 异构集群联调（1×64GB + 2×32GB，[real_3c500_cluster.json](../../benchmark/results/real_3c500_cluster.json)）**：
  - **故障切换**：2 张 C500-32GB 均部署 `Qwen3.5-9B`，中途下线 `moark-c500-32g-2` 后，18/18 请求全部成功，故障后 13 笔请求均路由至 `moark-c500-32g-1`。
  - **按显存过滤**：混合发送 `Qwen3.5-9B`（10 笔）与 `Qwen3.8-27B-W8A8`（6 笔），网关依据 `31.25 GiB` 与 `64 GiB` 实时显存上报将 `27B-W8A8` 全部路由至 `moark-c500-64g`，`9B` 路由至 `moark-c500-32g-1`，全程无 OOM。
- **双卡探测复测限制**：在 [C500 与 A100 双节点复测](../../benchmark/README.md#c500-与-a100-双节点探测复测requires_cluster) 中，网关与 A100 同机、C500 经 SSH 转发，`auto` 策略将 30/30 请求全部分配给 A100；且该次测试产于 KV 指标名兼容修复前，无法验证 KV 惩罚项。独立控制面的五因子消融需按 [真机路由消融的验收条件](../../benchmark/README.md#真机路由消融的验收条件) 重测。

![Exp 2 Prefix Cache](../charts/exp2_prefill_prefix_cache.png)
