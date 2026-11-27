"""Real-hardware Exp 1 + Prefix Cache benchmark for Colab NVIDIA A100-40GB."""

from __future__ import annotations

import asyncio
import json
import os
import statistics
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

import httpx

VLLM_URL = os.environ.get("VLLM_URL", "http://127.0.0.1:8000")
MODEL_NAME = os.environ.get("MODEL_NAME", "Qwen3.5-9B")
HOURLY_PRICE_USD = float(os.environ.get("HOURLY_PRICE_USD", "2.40"))
WARMUP_JSON = Path("/tmp/a100_warmup.json")
OUT_JSON = Path(os.environ.get("OUT_JSON", "/tmp/real_a100_exp1.json"))


def make_prompt(approx_tokens: int, salt: str = "") -> str:
    """Build deterministic prompt matching benchmark/run_real_experiments.py."""
    unit = "Kubernetes heterogeneous GPU compute network scheduling with MetaX C500 and KV cache reuse. "
    target_chars = max(64, approx_tokens * 3)
    repeats = max(1, target_chars // len(unit))
    prefix = f"[session-id:{salt}] " if salt else ""
    return prefix + (unit * repeats)[:target_chars] + "\nSummarize the key scheduling principles concisely."


def percentile(values: List[float], pct: float) -> float:
    """Compute linear-interpolated percentile."""
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    if f == c:
        return s[f]
    return s[f] + (s[c] - s[f]) * (k - f)


def sample_nvidia_smi() -> Dict[str, Any]:
    """Query live A100 utilization, VRAM used/total, and power draw."""
    try:
        out = subprocess.check_output(
            [
                "nvidia-smi",
                "--query-gpu=name,utilization.gpu,memory.used,memory.total,power.draw",
                "--format=csv,noheader,nounits",
            ],
            text=True,
        ).strip()
        parts = [p.strip() for p in out.splitlines()[0].split(",")]
        return {
            "gpu_name": parts[0],
            "gpu_util_pct": float(parts[1]),
            "mem_used_mib": float(parts[2]),
            "mem_total_mib": float(parts[3]),
            "power_watts": float(parts[4]),
        }
    except Exception as exc:
        return {"error": str(exc)}


async def stream_request(
    client: httpx.AsyncClient,
    prompt_text: str,
    max_tokens: int = 64,
) -> Dict[str, Any]:
    """Send streaming chat completion request with include_usage=True."""
    t_start = time.perf_counter()
    ttft_ms = 0.0
    comp_chunks = 0
    prompt_tokens = 0
    completion_tokens = 0

    payload = {
        "model": MODEL_NAME,
        "messages": [
            {"role": "system", "content": "You are a concise cloud-native systems assistant."},
            {"role": "user", "content": prompt_text},
        ],
        "max_tokens": max_tokens,
        "temperature": 0.2,
        "stream": True,
        "stream_options": {"include_usage": True},
    }

    async with client.stream("POST", f"{VLLM_URL}/v1/chat/completions", json=payload) as resp:
        resp.raise_for_status()
        async for line in resp.aiter_lines():
            if not line.startswith("data:"):
                continue
            raw = line[5:].strip()
            if not raw or raw == "[DONE]":
                continue
            data = json.loads(raw)
            choices = data.get("choices") or []
            if choices:
                delta = choices[0].get("delta") or {}
                if delta.get("content") or delta.get("reasoning_content"):
                    if ttft_ms == 0.0:
                        ttft_ms = (time.perf_counter() - t_start) * 1000.0
                    comp_chunks += 1
            if data.get("usage"):
                prompt_tokens = int(data["usage"].get("prompt_tokens", 0))
                completion_tokens = int(data["usage"].get("completion_tokens", 0))

    total_ms = (time.perf_counter() - t_start) * 1000.0
    if completion_tokens == 0:
        completion_tokens = comp_chunks
    tpot_ms = (total_ms - ttft_ms) / max(1, completion_tokens - 1) if completion_tokens > 1 else 0.0
    return {
        "ttft_ms": ttft_ms,
        "total_ms": total_ms,
        "tpot_ms": tpot_ms,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
    }


async def run_profile_case(
    client: httpx.AsyncClient,
    prompt_target: int,
    concurrency: int,
    num_requests: int,
    max_tokens: int = 64,
) -> Dict[str, Any]:
    """Run one (prompt_len, concurrency, num_requests) benchmark cell."""
    prompt_text = make_prompt(prompt_target)
    sem = asyncio.Semaphore(concurrency)

    async def worker() -> Dict[str, Any]:
        async with sem:
            return await stream_request(client, prompt_text, max_tokens=max_tokens)

    snap_holder: Dict[str, Any] = {}

    async def sample_midrun() -> None:
        await asyncio.sleep(min(1.5, max(0.3, num_requests * 0.08)))
        snap_holder.update(sample_nvidia_smi())

    t0 = time.perf_counter()
    sampler = asyncio.create_task(sample_midrun())
    results = await asyncio.gather(*(worker() for _ in range(num_requests)))
    await sampler
    wall_s = time.perf_counter() - t0

    ttfts = [r["ttft_ms"] for r in results]
    tpots = [r["tpot_ms"] for r in results if r["tpot_ms"] > 0]
    total_comp = sum(r["completion_tokens"] for r in results)
    total_prompt = sum(r["prompt_tokens"] for r in results)
    out_tps = total_comp / wall_s
    total_tps = (total_comp + total_prompt) / wall_s
    cost_per_1m_out = (HOURLY_PRICE_USD / 3600.0) / max(1e-6, out_tps) * 1_000_000.0
    cost_per_1m_total = (HOURLY_PRICE_USD / 3600.0) / max(1e-6, total_tps) * 1_000_000.0

    return {
        "prompt_target": prompt_target,
        "avg_prompt_tokens": round(statistics.mean(r["prompt_tokens"] for r in results), 1),
        "concurrency": concurrency,
        "num_requests": num_requests,
        "wall_seconds": round(wall_s, 3),
        "ttft_p50_ms": round(percentile(ttfts, 50), 2),
        "ttft_p99_ms": round(percentile(ttfts, 99), 2),
        "tpot_p50_ms": round(percentile(tpots, 50), 2) if tpots else 0.0,
        "output_throughput_tps": round(out_tps, 2),
        "total_throughput_tps": round(total_tps, 2),
        "cost_per_1m_output_usd": round(cost_per_1m_out, 4),
        "cost_per_1m_total_usd": round(cost_per_1m_total, 4),
        "midrun_gpu_snapshot": snap_holder,
    }


async def run_prefix_cache_probe(client: httpx.AsyncClient) -> Dict[str, Any]:
    """Measure cold vs warm Prefix Cache hit TTFT on a unique p=6144 prompt."""
    salt = f"prefix-{int(time.time())}"
    prompt = make_prompt(6144, salt=salt)
    cold = await stream_request(client, prompt, max_tokens=64)
    warm = await stream_request(client, prompt, max_tokens=64)
    speedup_pct = ((cold["ttft_ms"] - warm["ttft_ms"]) / cold["ttft_ms"] * 100.0) if cold["ttft_ms"] > 0 else 0.0
    return {
        "prompt_tokens": cold["prompt_tokens"],
        "cold_ttft_ms": round(cold["ttft_ms"], 2),
        "warm_ttft_ms": round(warm["ttft_ms"], 2),
        "ttft_reduction_pct": round(speedup_pct, 2),
    }


async def main() -> None:
    cases: List[Tuple[int, int, int]] = [
        (256, 1, 6),
        (256, 4, 12),
        (256, 8, 16),
        (256, 16, 24),
        (2048, 1, 6),
        (2048, 4, 12),
        (2048, 8, 16),
        (6144, 1, 4),
        (6144, 4, 8),
    ]

    async with httpx.AsyncClient(timeout=180.0) as client:
        warm = await stream_request(client, make_prompt(128), max_tokens=32)
        print(f"[Warmup] model={MODEL_NAME} ttft={warm['ttft_ms']:.1f}ms", flush=True)

        summaries = []
        for p_len, conc, n_req in cases:
            res = await run_profile_case(client, p_len, conc, n_req)
            summaries.append(res)
            print(
                f"[Exp1 p={p_len} c={conc}] avg_p={res['avg_prompt_tokens']} "
                f"TTFT_P50={res['ttft_p50_ms']}ms TTFT_P99={res['ttft_p99_ms']}ms "
                f"TPOT_P50={res['tpot_p50_ms']}ms OutTPS={res['output_throughput_tps']} tok/s "
                f"Cost/1M_Out=${res['cost_per_1m_output_usd']}",
                flush=True,
            )

        prefix_probe = await run_prefix_cache_probe(client)
        print(f"[PrefixCache p=6144] {json.dumps(prefix_probe)}", flush=True)

    warmup_meta = {}
    if WARMUP_JSON.exists():
        warmup_meta = json.loads(WARMUP_JSON.read_text(encoding="utf-8"))

    report = {
        "model": MODEL_NAME,
        "hardware": "NVIDIA A100-SXM4-40GB",
        "hourly_price_usd": HOURLY_PRICE_USD,
        "warmup_and_env": warmup_meta,
        "hardware_snapshot": sample_nvidia_smi(),
        "cases": summaries,
        "prefix_cache_probe_6144": prefix_probe,
    }
    OUT_JSON.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Saved {OUT_JSON}", flush=True)


if __name__ == "__main__":
    try:
        asyncio.get_running_loop()
        import concurrent.futures

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(asyncio.run, main()).result()
    except RuntimeError:
        asyncio.run(main())
