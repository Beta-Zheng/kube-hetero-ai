# vLLM 0.36.0 vs SGLang 1.0.1 真机性能对比（NVIDIA L4 24G, Qwen3-8B BF16）

- **测试硬件**：NVIDIA L4 (`23034 MiB` VRAM, Driver `580.82.07`, 52 GiB RAM, 300 GB/s 显存带宽)
- **测试模型**：`Qwen/Qwen3-8B`（BF16，本地 SSD 加载，同一份权重与 `seed=42` 压测集）
- **调优配置**：
  - **vLLM 0.36.0**（`torch 2.14.0+cu130`）：`--dtype bfloat16 --gpu-memory-utilization 0.90 --max-model-len 8192 --enable-prefix-caching --enable-chunked-prefill --enable-sleep-mode`（`VLLM_SERVER_DEV_MODE=1`）
  - **SGLang 1.0.1**（`torch 2.15.0+cu132`）：`--dtype bfloat16 --mem-fraction-static 0.82 --context-length 8192 --chunked-prefill-size 8192 --schedule-policy lpm --attention-backend flashinfer --enable-memory-saver --admin-api-key ...`（注：L4 22.03 GiB 下 `--mem-fraction-static 0.90` 在 CUDA Graph 捕获阶段 OOM 差 384 MiB，调至 `0.82` 为 24G 卡最佳稳态值）

## 1. 并发阶梯性能（无前缀复用，max_tokens=128，成功率均 100%）

| 并发 | vLLM TTFT P95 (ms) | SGLang TTFT P95 (ms) | vLLM TPOT P50 (ms) | SGLang TPOT P50 (ms) | vLLM TPOT P95 (ms) | SGLang TPOT P95 (ms) | vLLM Out tok/s | SGLang Out tok/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **180.17** | 183.99 | 60.10 | **60.05** | 60.14 | **60.10** | 16.40 | 16.40 |
| 4 | 575.14 | **569.71** | **64.02** | 64.15 | **66.60** | 66.94 | **58.89** | 58.79 |
| 8 | 1091.27 | **1066.18** | 67.32 | **65.58** | **71.48** | 72.29 | **109.10** | 109.04 |
| 16 | **2112.67** | 2133.50 | 73.02 | **68.48** | **81.44** | 83.43 | **189.73** | 189.10 |
| 32 | 4157.76 | **4070.82** | **88.65** | 90.67 | 101.28 | **90.68** | **290.62** | 289.42 |

## 2. 2K 共享前缀缓存（vLLM APC vs SGLang RadixAttention + LPM, c=8）

| 指标 | vLLM 0.36.0 | SGLang 1.0.1 | 差异 |
| :--- | ---: | ---: | :--- |
| Cold TTFT (ms) | 476.56 | **448.00** | SGLang 快 6.0% |
| Warm TTFT P50 (ms) | 305.06 | **194.86** | **SGLang 低 36.1%** |
| Warm TTFT P95 (ms) | 343.76 | **199.45** | **SGLang 低 42.0%** |
| Prefix Speedup (Cold / Warm P50) | 1.56x | **2.30x** | SGLang 优势显著 |
| Warm Total Throughput (tok/s) | 1521.84 | **1565.99** | SGLang 高 2.9% |

## 3. 分时复用生命周期代价（Sleep Mode vs Memory Saver）

| 指标 | vLLM Sleep Mode (Level-1) | SGLang Memory Saver | 说明 |
| :--- | ---: | ---: | :--- |
| 冷启动耗时 (s) | 198.76 | **107.08** | SGLang 快 46.1%（FlashInfer JIT 缓存就绪后） |
| 休眠 / 释放耗时 (s) | 8.73 | **0.252** | SGLang 仅 252 ms |
| 唤醒 / 恢复耗时 (s) | 1.779 | **0.021** | SGLang 仅 21 ms（vLLM 1.78s 也比冷启动快 112x） |
| 唤醒后首条 TTFT (ms) | **73.71** | 76.07 | 两者均恢复即达正常首字延迟 |
| 休眠前 VRAM (MiB) | 20,258 | 21,559 | — |
| 休眠态 VRAM 残留 (MiB) | **868** | 2,579 | **vLLM 残留少 1.7 GB**（释放 19.4 GB vs 19.0 GB） |
| 唤醒后 VRAM (MiB) | 19,996 | 21,005 | — |

> 注：vLLM Level-1 Sleep 会将权重拷贝 offload 至主机 CPU RAM（因此耗时 `8.73s`，休眠态显存残留仅 `868 MiB`）；SGLang `torch-memory-saver` 通过 CUDA VMM 解除显存映射（耗时 `252ms`，恢复 `21ms`，需搭配 `--admin-api-key` 认证），在多进程显存覆写场景需确认 CPU backup 一致性。

## 4. 离线批处理满载吞吐（32 条固定样本，c=16，stream=false）

| 指标 | vLLM 0.36.0 | SGLang 1.0.1 |
| :--- | ---: | ---: |
| 吞吐（items/min） | **94.03** | 93.68 |
| 输出吞吐（out tok/s） | **200.59** | 199.84 |
| E2E P95 (ms) | 10285.15 | **10257.13** |
| GPU 利用率 / 功耗 | 81.0% / 69.24 W | 100.0% / 72.08 W |

## 5. 核心结论与选型建议
1. **纯带宽受限的常规吞吐打平**：在 L4（300 GB/s）上两引擎满载吞吐几乎一致（`c=32` 约 `290 tok/s`，批处理约 `94 items/min`），但 SGLang 在高并发尾延迟（`c=32` TPOT P95 `90.7 ms` vs `101.3 ms`）更稳。
2. **共享前缀场景 SGLang 明显胜出**：RadixAttention + LPM 将 2K 共享前缀的 Warm TTFT P95 压低 **42%**（`199.5 ms` vs `343.8 ms`），与本项目 Gateway 的前缀亲和路由（`Scorer.prefixMap`）高度互补。
3. **分时复用休眠各有所长**：SGLang 冷启动快 **46%**、休眠/唤醒达到毫秒级；vLLM Level-1 Sleep 显存残留更低（`868 MiB` vs `2,579 MiB`），在 24G 紧显存卡上给离线任务腾出的空间更充裕（且支持显式 `/is_sleeping` 状态自检）。
