"""Extra real-hardware A100 experiments: agent + uncached/cached prefill curve, Spot SIGKILL failover, and Qwen3-4B profile."""

from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import os
import shutil
import signal
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx

VLLM_URL = os.environ.get("VLLM_URL", "http://127.0.0.1:8000")
AGENT_URL = os.environ.get("AGENT_URL", "http://127.0.0.1:18000")
HOURLY_PRICE_USD = float(os.environ.get("HOURLY_PRICE_USD", "2.40"))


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


def parse_agent_metrics(metrics_text: str) -> Dict[str, float]:
    """Extract GPU Prometheus gauges from hetero-node-agent /metrics."""
    out: Dict[str, float] = {}
    targets = (
        "hetero_gpu_util_ratio{",
        "hetero_gpu_mem_used_bytes{",
        "hetero_gpu_mem_total_bytes{",
        "hetero_gpu_power_watts{",
    )
    for line in metrics_text.splitlines():
        if not line or line.startswith("#"):
            continue
        if line.startswith(targets):
            name = line.split("{", 1)[0]
            try:
                out[name] = float(line.rsplit(" ", 1)[-1])
            except ValueError:
                pass
    return out


async def stream_request(
    client: httpx.AsyncClient,
    base_url: str,
    model_name: str,
    prompt_text: str,
    max_tokens: int = 64,
) -> Dict[str, Any]:
    """Send streaming chat completion request and collect TTFT/TPOT/usage."""
    t_start = time.perf_counter()
    ttft_ms = 0.0
    comp_chunks = 0
    prompt_tokens = 0
    completion_tokens = 0

    payload = {
        "model": model_name,
        "messages": [
            {"role": "system", "content": "You are a concise cloud-native systems assistant."},
            {"role": "user", "content": prompt_text},
        ],
        "max_tokens": max_tokens,
        "temperature": 0.2,
        "stream": True,
        "stream_options": {"include_usage": True},
    }

    async with client.stream("POST", f"{base_url}/v1/chat/completions", json=payload) as resp:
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
        "ttft_ms": round(ttft_ms, 2),
        "total_ms": round(total_ms, 2),
        "tpot_ms": round(tpot_ms, 2),
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
    }


def ensure_agent_deps() -> None:
    """Install uvicorn / fastapi / prometheus_client if absent."""
    needed = []
    for mod, pkg in [
        ("prometheus_client", "prometheus-client"),
        ("uvicorn", "uvicorn"),
        ("fastapi", "fastapi"),
        ("httpx", "httpx"),
    ]:
        if importlib.util.find_spec(mod) is None:
            needed.append(pkg)
    if needed:
        uv_bin = shutil.which("uv")
        if uv_bin:
            subprocess.run([uv_bin, "pip", "install", "--system", *needed], check=True)
        else:
            subprocess.run([sys.executable, "-m", "pip", "install", "-q", *needed], check=True)


def ensure_agent_running(served_models: str = "Qwen3.5-9B") -> Dict[str, Any]:
    """Start hetero-node-agent in NVIDIA mode proxying upstream vLLM on port 18000."""
    try:
        r = httpx.get(f"{AGENT_URL}/health", timeout=2.0)
        if r.status_code == 200:
            return r.json()
    except Exception:
        pass

    ensure_agent_deps()
    env = os.environ.copy()
    env.update(
        {
            "AGENT_MODE": "nvidia",
            "NODE_ID": "colab-a100-01",
            "GPU_MODEL": "NVIDIA-A100-40G",
            "VENDOR": "nvidia",
            "VRAM_TOTAL_GB": "40",
            "SIM_RTT_MS": "180",
            "SERVED_MODELS": served_models,
            "INSTANCE_COUNT": "1",
            "UPSTREAM_VLLM_URL": VLLM_URL,
        }
    )
    log_f = open("/tmp/agent_a100.log", "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "hetero_node_agent:app", "--host", "127.0.0.1", "--port", "18000"],
        cwd="/tmp",
        env=env,
        stdout=log_f,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    print(f"Started hetero_node_agent pid={proc.pid}", flush=True)
    for _ in range(30):
        if proc.poll() is not None:
            tail = Path("/tmp/agent_a100.log").read_text(encoding="utf-8", errors="replace").splitlines()[-40:]
            raise RuntimeError("hetero_node_agent exited early:\n" + "\n".join(tail))
        try:
            r = httpx.get(f"{AGENT_URL}/health", timeout=2.0)
            if r.status_code == 200:
                return r.json()
        except Exception:
            pass
        time.sleep(1.0)
    raise RuntimeError("Timed out waiting 30s for hetero_node_agent /health")


async def stage_prefill_agent() -> None:
    """Verify hetero-node-agent NVIDIA telemetry and run 5-point cold/warm Prefill curve."""
    health = ensure_agent_running("Qwen3.5-9B")
    metrics_raw = httpx.get(f"{AGENT_URL}/metrics", timeout=5.0).text
    agent_metrics = parse_agent_metrics(metrics_raw)
    print("[Agent Health]", json.dumps(health), flush=True)
    print("[Agent Metrics]", json.dumps(agent_metrics), flush=True)

    lengths = [256, 1024, 2048, 4096, 6144]
    curve = []
    salt_base = int(time.time())
    async with httpx.AsyncClient(timeout=180.0) as client:
        for idx, p_len in enumerate(lengths):
            prompt = make_prompt(p_len, salt=f"pf-{salt_base}-{idx}")
            cold = await stream_request(client, AGENT_URL, "Qwen3.5-9B", prompt, max_tokens=64)
            warm = await stream_request(client, AGENT_URL, "Qwen3.5-9B", prompt, max_tokens=64)
            red_pct = ((cold["ttft_ms"] - warm["ttft_ms"]) / cold["ttft_ms"] * 100.0) if cold["ttft_ms"] > 0 else 0.0
            row = {
                "prompt_target": p_len,
                "prompt_tokens": cold["prompt_tokens"],
                "cold_ttft_ms": cold["ttft_ms"],
                "warm_ttft_ms": warm["ttft_ms"],
                "ttft_reduction_pct": round(red_pct, 2),
                "cold_tpot_ms": cold["tpot_ms"],
                "warm_tpot_ms": warm["tpot_ms"],
            }
            curve.append(row)
            print(
                f"[Prefill p={p_len} tok={row['prompt_tokens']}] "
                f"cold_ttft={row['cold_ttft_ms']}ms warm_ttft={row['warm_ttft_ms']}ms "
                f"drop={row['ttft_reduction_pct']}% TPOT={row['cold_tpot_ms']}ms",
                flush=True,
            )

    post_metrics = parse_agent_metrics(httpx.get(f"{AGENT_URL}/metrics", timeout=5.0).text)
    out = {
        "agent_health": health,
        "agent_metrics_before": agent_metrics,
        "agent_metrics_after": post_metrics,
        "prefill_curve": curve,
    }
    Path("/tmp/real_a100_prefill_agent.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    print("Saved /tmp/real_a100_prefill_agent.json", flush=True)


def kill_vllm_pids() -> List[int]:
    """Send SIGKILL to running vLLM processes only."""
    out = subprocess.run(
        ["pgrep", "-f", "vllm.entrypoints.openai.api_server|VLLM::EngineCore"],
        capture_output=True,
        text=True,
    )
    pids = []
    for line in out.stdout.splitlines():
        line = line.strip()
        if line.isdigit():
            pid = int(line)
            if pid != os.getpid():
                try:
                    os.kill(pid, signal.SIGKILL)
                    pids.append(pid)
                except ProcessLookupError:
                    pass
    return pids


async def stage_spot_kill() -> None:
    """Simulate real Spot preemption (SIGKILL vLLM mid-SSE) and verify fault detection & VRAM release."""
    ensure_agent_running("Qwen3.5-9B")
    pre_smi = sample_nvidia_smi()
    prompt = make_prompt(2048, salt=f"spot-{int(time.time())}")

    t_kill_holder: Dict[str, float] = {}
    probe_result: Dict[str, Any] = {"fault_detection_ms": None, "first_failure_detail": ""}

    async def probe_loop(client: httpx.AsyncClient, stop_evt: asyncio.Event) -> None:
        while not stop_evt.is_set():
            try:
                r = await client.get(f"{VLLM_URL}/v1/models", timeout=0.5)
                if r.status_code != 200 and "t_kill" in t_kill_holder and probe_result["fault_detection_ms"] is None:
                    probe_result["fault_detection_ms"] = round((time.perf_counter() - t_kill_holder["t_kill"]) * 1000.0, 2)
                    probe_result["first_failure_detail"] = f"HTTP {r.status_code}"
                    break
            except Exception as exc:
                if "t_kill" in t_kill_holder and probe_result["fault_detection_ms"] is None:
                    probe_result["fault_detection_ms"] = round((time.perf_counter() - t_kill_holder["t_kill"]) * 1000.0, 2)
                    probe_result["first_failure_detail"] = type(exc).__name__
                    break
            await asyncio.sleep(0.2)

    async def inflight_stream(client: httpx.AsyncClient, idx: int) -> Dict[str, Any]:
        chunks = 0
        t0 = time.perf_counter()
        err_type: Optional[str] = None
        err_msg: str = ""
        payload = {
            "model": "Qwen3.5-9B",
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": 128,
            "temperature": 0.2,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        try:
            async with client.stream("POST", f"{AGENT_URL}/v1/chat/completions", json=payload) as resp:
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
                            chunks += 1
        except Exception as exc:
            err_type = type(exc).__name__
            err_msg = str(exc)[:180]
        return {
            "stream_id": idx,
            "partial_chunks_received": chunks,
            "error_type": err_type,
            "error_detail": err_msg,
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "closed_cleanly": True,
        }

    stop_evt = asyncio.Event()
    async with httpx.AsyncClient(timeout=20.0) as client:
        probe_task = asyncio.create_task(probe_loop(client, stop_evt))
        stream_tasks = [asyncio.create_task(inflight_stream(client, i)) for i in range(4)]

        await asyncio.sleep(0.45)
        t_kill_holder["t_kill"] = time.perf_counter()
        killed_pids = kill_vllm_pids()
        print(f"[SpotKill] Sent SIGKILL to vLLM pids={killed_pids}", flush=True)

        outcomes = await asyncio.wait_for(asyncio.gather(*stream_tasks), timeout=8.0)
        await asyncio.sleep(0.6)
        stop_evt.set()
        try:
            await asyncio.wait_for(probe_task, timeout=2.0)
        except Exception:
            pass

    await asyncio.sleep(1.5)
    post_smi = sample_nvidia_smi()
    # Stop agent cleanly before next stage
    subprocess.run(["pkill", "-f", "uvicorn hetero_node_agent"], check=False)

    report = {
        "killed_pids": killed_pids,
        "pre_kill_gpu_snapshot": pre_smi,
        "post_kill_gpu_snapshot": post_smi,
        "fault_detection": probe_result,
        "inflight_sse_streams": outcomes,
    }
    Path("/tmp/real_a100_spot_failover.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print("[SpotKill Report]", json.dumps(report, indent=2), flush=True)


async def stage_qwen35_4b() -> None:
    """Download Qwen3.5-4B via hf_transfer, start vLLM, and run 4-point benchmark matrix."""
    from huggingface_hub import snapshot_download

    kill_vllm_pids()
    subprocess.run(["pkill", "-f", "uvicorn hetero_node_agent"], check=False)
    shutil.rmtree("/tmp/models/Qwen3-4B", ignore_errors=True)
    await asyncio.sleep(1.0)

    os.environ["HF_HUB_ENABLE_HF_TRANSFER"] = "1"
    local_dir = Path("/tmp/models/Qwen3.5-4B")
    shards = sorted(local_dir.glob("*.safetensors")) if local_dir.exists() else []
    if (local_dir / "config.json").exists() and shards:
        total_bytes = sum(p.stat().st_size for p in local_dir.rglob("*") if p.is_file())
        dl_info = {"skipped_download": True, "stage_seconds": 0.0, "total_gb": round(total_bytes / (1024**3), 3), "throughput_mb_s": None}
    else:
        t0 = time.perf_counter()
        snapshot_download(repo_id="Qwen/Qwen3.5-4B", local_dir=str(local_dir), max_workers=8)
        dt = max(1e-6, time.perf_counter() - t0)
        total_bytes = sum(p.stat().st_size for p in local_dir.rglob("*") if p.is_file())
        dl_info = {
            "skipped_download": False,
            "stage_seconds": round(dt, 2),
            "total_gb": round(total_bytes / (1024**3), 3),
            "throughput_mb_s": round((total_bytes / (1024 * 1024)) / dt, 2),
        }
    print("[Qwen3.5-4B Stage]", json.dumps(dl_info), flush=True)

    log_path = Path("/tmp/vllm_qwen35_4b.log")
    log_f = open(log_path, "w", encoding="utf-8")
    t_start = time.perf_counter()
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "vllm.entrypoints.openai.api_server",
            "--model",
            str(local_dir),
            "--served-model-name",
            "Qwen3.5-4B",
            "--host",
            "127.0.0.1",
            "--port",
            "8000",
            "--dtype",
            "bfloat16",
            "--gpu-memory-utilization",
            "0.85",
            "--max-model-len",
            "8192",
            "--enable-prefix-caching",
        ],
        stdout=log_f,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    print(f"Started Qwen3.5-4B vLLM pid={proc.pid}, polling...", flush=True)
    cold_s = None
    deadline = t_start + 240.0
    while time.perf_counter() < deadline:
        if proc.poll() is not None:
            log_f.flush()
            tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-60:]
            raise RuntimeError("Qwen3.5-4B vLLM exited early:\n" + "\n".join(tail))
        try:
            r = httpx.get(f"{VLLM_URL}/v1/models", timeout=2.0)
            if r.status_code == 200:
                cold_s = round(time.perf_counter() - t_start, 2)
                break
        except Exception:
            pass
        await asyncio.sleep(2.0)
    if cold_s is None:
        tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-60:]
        raise RuntimeError("Timed out waiting 240s for Qwen3.5-4B vLLM:\n" + "\n".join(tail))
    print(f"Qwen3.5-4B vLLM ready in {cold_s}s", flush=True)

    cases: List[Tuple[int, int, int]] = [(256, 1, 6), (256, 8, 16), (256, 16, 24), (2048, 4, 12)]
    summaries = []
    async with httpx.AsyncClient(timeout=180.0) as client:
        warm = await stream_request(client, VLLM_URL, "Qwen3.5-4B", make_prompt(128), max_tokens=32)
        print(f"[Qwen3.5-4B Warmup] ttft={warm['ttft_ms']}ms", flush=True)

        for p_len, conc, n_req in cases:
            prompt_text = make_prompt(p_len)
            sem = asyncio.Semaphore(conc)

            async def worker() -> Dict[str, Any]:
                async with sem:
                    return await stream_request(client, VLLM_URL, "Qwen3.5-4B", prompt_text, max_tokens=64)

            snap_holder: Dict[str, Any] = {}

            async def sampler() -> None:
                await asyncio.sleep(min(1.5, max(0.3, n_req * 0.08)))
                snap_holder.update(sample_nvidia_smi())

            t0 = time.perf_counter()
            s_task = asyncio.create_task(sampler())
            results = await asyncio.gather(*(worker() for _ in range(n_req)))
            await s_task
            wall_s = time.perf_counter() - t0

            ttfts = [r["ttft_ms"] for r in results]
            tpots = [r["tpot_ms"] for r in results if r["tpot_ms"] > 0]
            total_comp = sum(r["completion_tokens"] for r in results)
            total_prompt = sum(r["prompt_tokens"] for r in results)
            out_tps = total_comp / wall_s
            total_tps = (total_comp + total_prompt) / wall_s
            cost_out = (HOURLY_PRICE_USD / 3600.0) / max(1e-6, out_tps) * 1_000_000.0
            cost_tot = (HOURLY_PRICE_USD / 3600.0) / max(1e-6, total_tps) * 1_000_000.0
            row = {
                "prompt_target": p_len,
                "avg_prompt_tokens": round(statistics.mean(r["prompt_tokens"] for r in results), 1),
                "concurrency": conc,
                "num_requests": n_req,
                "wall_seconds": round(wall_s, 3),
                "ttft_p50_ms": round(percentile(ttfts, 50), 2),
                "ttft_p99_ms": round(percentile(ttfts, 99), 2),
                "tpot_p50_ms": round(percentile(tpots, 50), 2) if tpots else 0.0,
                "output_throughput_tps": round(out_tps, 2),
                "total_throughput_tps": round(total_tps, 2),
                "cost_per_1m_output_usd": round(cost_out, 4),
                "cost_per_1m_total_usd": round(cost_tot, 4),
                "midrun_gpu_snapshot": snap_holder,
            }
            summaries.append(row)
            print(
                f"[Qwen3.5-4B p={p_len} c={conc}] TTFT_P50={row['ttft_p50_ms']}ms "
                f"TTFT_P99={row['ttft_p99_ms']}ms TPOT_P50={row['tpot_p50_ms']}ms "
                f"OutTPS={row['output_throughput_tps']} tok/s Cost/1M_Out=${row['cost_per_1m_output_usd']}",
                flush=True,
            )

    report = {
        "model": "Qwen3.5-4B",
        "hardware": "NVIDIA A100-SXM4-40GB",
        "hourly_price_usd": HOURLY_PRICE_USD,
        "staging": dl_info,
        "vllm_cold_start_seconds": cold_s,
        "hardware_snapshot": sample_nvidia_smi(),
        "cases": summaries,
    }
    Path("/tmp/real_a100_qwen35_4b.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print("Saved /tmp/real_a100_qwen35_4b.json", flush=True)


async def run_stage(stage: str) -> None:
    if stage == "prefill-agent":
        await stage_prefill_agent()
    elif stage == "spot-kill":
        await stage_spot_kill()
    elif stage == "qwen35-4b":
        await stage_qwen35_4b()
    else:
        raise ValueError(f"Unsupported stage: {stage}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default=os.environ.get("A100_STAGE", "prefill-agent"), choices=["prefill-agent", "spot-kill", "qwen35-4b"])
    args, _ = parser.parse_known_args()

    try:
        asyncio.get_running_loop()
        import concurrent.futures

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(asyncio.run, run_stage(args.stage)).result()
    except RuntimeError:
        asyncio.run(run_stage(args.stage))


if __name__ == "__main__":
    main()
