"""Fair, reproducible vLLM vs SGLang benchmark suite (concurrency, prefix cache, sleep/wake lifecycle, batch).

Usage:
  # In-process mock verification (no GPU required):
  python compare_vllm_sglang.py mock --out /tmp/engine-compare-mock

  # Run against a live tuned engine (optionally spawning it to capture cold-start & sleep/wake):
  python compare_vllm_sglang.py run --engine vllm --model Qwen3-8B --url http://127.0.0.1:8102 --out run-vllm
  python compare_vllm_sglang.py run --engine sglang --model Qwen3-8B --url http://127.0.0.1:8102 --out run-sglang

  # Render side-by-side comparison report:
  python compare_vllm_sglang.py report --vllm run-vllm/results.json --sglang run-sglang/results.json --out report.md
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import random
import signal
import subprocess
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import threading

import httpx


def build_vllm_cmd(
    model_path: str,
    served_name: str,
    port: int = 8102,
    gpu_mem_util: float = 0.90,
    max_model_len: int = 8192,
    enable_sleep: bool = True,
) -> list[str]:
    """Return tuned vLLM V1 command for A100/H100 BF16 serving."""
    cmd = [
        sys.executable, "-m", "vllm.entrypoints.openai.api_server",
        "--model", model_path,
        "--served-model-name", served_name,
        "--host", "127.0.0.1",
        "--port", str(port),
        "--dtype", "bfloat16",
        "--gpu-memory-utilization", str(gpu_mem_util),
        "--max-model-len", str(max_model_len),
        "--enable-prefix-caching",
        "--enable-chunked-prefill",
    ]
    if enable_sleep:
        cmd.append("--enable-sleep-mode")
    return cmd


def build_sglang_cmd(
    model_path: str,
    served_name: str,
    port: int = 8102,
    mem_fraction: float = 0.90,
    context_length: int = 8192,
    attention_backend: str = "flashinfer",
    enable_memory_saver: bool = True,
) -> list[str]:
    """Return tuned SGLang command for A100/H100 BF16 serving."""
    cmd = [
        sys.executable, "-m", "sglang.launch_server",
        "--model-path", model_path,
        "--served-model-name", served_name,
        "--host", "127.0.0.1",
        "--port", str(port),
        "--dtype", "bfloat16",
        "--mem-fraction-static", str(mem_fraction),
        "--context-length", str(context_length),
        "--chunked-prefill-size", "8192",
        "--schedule-policy", "lpm",
        "--attention-backend", attention_backend,
    ]
    if enable_memory_saver:
        cmd.append("--enable-memory-saver")
    return cmd


def percentile(values: list[float], p: float) -> float:
    if not values:
        return math.nan
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(len(ordered) * p / 100.0) - 1))
    return ordered[idx]


def sample_gpu_metrics(gpu_index: int = 0) -> dict | None:
    """Query nvidia-smi once; returns None when running without NVIDIA GPU."""
    try:
        out = subprocess.check_output(
            [
                "nvidia-smi", "-i", str(gpu_index),
                "--query-gpu=name,memory.used,memory.total,utilization.gpu,power.draw",
                "--format=csv,noheader,nounits",
            ],
            text=True,
            timeout=5,
            stderr=subprocess.DEVNULL,
        ).strip()
        parts = [p.strip() for p in out.split(",")]
        return {
            "gpu_name": parts[0],
            "vram_used_mib": int(float(parts[1])),
            "vram_total_mib": int(float(parts[2])),
            "gpu_util_pct": float(parts[3]),
            "power_w": float(parts[4]) if parts[4] != "[N/A]" else None,
        }
    except Exception:
        return None


async def send_stream_request(
    client: httpx.AsyncClient,
    model: str,
    messages: list[dict],
    max_tokens: int,
) -> dict:
    """Send one streaming chat completion and measure TTFT, ITL/TPOT, E2E, and output tokens."""
    t0 = time.monotonic()
    ttft_ms = None
    chunk_times: list[float] = []
    out_tokens = 0
    prompt_tokens = 0
    done = False
    status = 0
    error = None

    payload = {
        "model": model,
        "messages": messages,
        "max_tokens": max_tokens,
        "temperature": 0.0,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    try:
        async with client.stream("POST", "/v1/chat/completions", json=payload) as resp:
            status = resp.status_code
            if status != 200:
                error = (await resp.aread()).decode("utf-8", errors="replace")[:200]
            else:
                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    raw = line[5:].strip()
                    if raw == "[DONE]":
                        done = True
                        break
                    try:
                        chunk = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
                    usage = chunk.get("usage")
                    if isinstance(usage, dict):
                        if usage.get("completion_tokens"):
                            out_tokens = int(usage["completion_tokens"])
                        if usage.get("prompt_tokens"):
                            prompt_tokens = int(usage["prompt_tokens"])
                    choices = chunk.get("choices") or []
                    if choices:
                        delta = choices[0].get("delta") or {}
                        text = delta.get("content") or delta.get("reasoning_content") or delta.get("reasoning") or ""
                        if text:
                            now = time.monotonic()
                            if ttft_ms is None:
                                ttft_ms = (now - t0) * 1000.0
                            chunk_times.append(now)
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"

    e2e_ms = (time.monotonic() - t0) * 1000.0
    if out_tokens == 0 and chunk_times:
        out_tokens = len(chunk_times)
    itls_ms = [(chunk_times[i] - chunk_times[i - 1]) * 1000.0 for i in range(1, len(chunk_times))]
    tpot_ms = None
    if ttft_ms is not None and out_tokens > 1:
        tpot_ms = max(0.0, e2e_ms - ttft_ms) / (out_tokens - 1)

    return {
        "ok": status == 200 and done and ttft_ms is not None,
        "status": status,
        "ttft_ms": ttft_ms,
        "tpot_ms": tpot_ms,
        "itl_p95_ms": percentile(itls_ms, 95) if itls_ms else None,
        "e2e_ms": e2e_ms,
        "prompt_tokens": prompt_tokens,
        "output_tokens": out_tokens,
        "error": error,
    }


def summarize_rows(rows: list[dict], wall_s: float) -> dict:
    ok_rows = [r for r in rows if r["ok"]]
    ttfts = [r["ttft_ms"] for r in ok_rows if r["ttft_ms"] is not None]
    tpots = [r["tpot_ms"] for r in ok_rows if r["tpot_ms"] is not None]
    e2es = [r["e2e_ms"] for r in ok_rows]
    total_out = sum(r["output_tokens"] for r in ok_rows)
    total_in = sum(r["prompt_tokens"] for r in ok_rows)
    return {
        "requests": len(rows),
        "completed": len(ok_rows),
        "success_rate": len(ok_rows) / len(rows) if rows else 0.0,
        "wall_s": round(wall_s, 3),
        "ttft_p50_ms": round(percentile(ttfts, 50), 2) if ttfts else None,
        "ttft_p95_ms": round(percentile(ttfts, 95), 2) if ttfts else None,
        "ttft_p99_ms": round(percentile(ttfts, 99), 2) if ttfts else None,
        "tpot_p50_ms": round(percentile(tpots, 50), 2) if tpots else None,
        "tpot_p95_ms": round(percentile(tpots, 95), 2) if tpots else None,
        "e2e_p50_ms": round(percentile(e2es, 50), 2) if e2es else None,
        "e2e_p95_ms": round(percentile(e2es, 95), 2) if e2es else None,
        "output_tokens": total_out,
        "output_tok_s": round(total_out / wall_s, 2) if wall_s > 0 else 0.0,
        "total_tok_s": round((total_in + total_out) / wall_s, 2) if wall_s > 0 else 0.0,
    }


def make_unique_prompt(seed: int, index: int, topic_words: int = 80) -> str:
    rng = random.Random(seed * 10000 + index)
    nonce = f"req-{seed}-{index}-{rng.randrange(10**9):09d}"
    body = " ".join(f"item{rng.randrange(5000)}" for _ in range(topic_words))
    return f"[{nonce}] Summarize the following cluster telemetry keys concisely: {body}"


def make_shared_system_prompt(approx_tokens: int = 2048) -> str:
    # Deterministic multi-paragraph system context (~4 chars/token) to test prefix cache hit rates.
    block = (
        "Kubernetes heterogeneous GPU scheduling policy: online serving nodes prioritize TTFT SLO "
        "while elastic nodes yield to offline batch jobs during low utilization windows. "
        "Admission control uses Kueue ClusterQueue preemption and verified GPU idle memory checks. "
    )
    repeats = max(1, (approx_tokens * 4) // len(block))
    return "\n".join(f"Section {i}: {block}" for i in range(repeats))


async def run_concurrency_suite(
    client: httpx.AsyncClient,
    model: str,
    levels: list[int],
    requests_per_level: int,
    max_tokens: int,
    seed: int,
) -> list[dict]:
    results = []
    for c in levels:
        sem = asyncio.Semaphore(c)
        total = max(c, requests_per_level)

        async def worker(idx: int) -> dict:
            async with sem:
                msg = [{"role": "user", "content": make_unique_prompt(seed + c, idx)}]
                return await send_stream_request(client, model, msg, max_tokens)

        t0 = time.monotonic()
        rows = await asyncio.gather(*(worker(i) for i in range(total)))
        wall = time.monotonic() - t0
        summary = summarize_rows(rows, wall)
        summary["concurrency"] = c
        results.append(summary)
    return results


async def run_prefix_suite(
    client: httpx.AsyncClient,
    model: str,
    prefix_tokens: int,
    requests: int,
    concurrency: int,
    max_tokens: int,
    seed: int,
) -> dict:
    sys_prompt = make_shared_system_prompt(prefix_tokens)
    # 1. Cold prefix request
    cold = await send_stream_request(
        client, model,
        [{"role": "system", "content": sys_prompt}, {"role": "user", "content": "Give a 1-sentence summary of Section 0."}],
        max_tokens,
    )
    # 2. Warm prefix requests sharing the exact system prompt
    sem = asyncio.Semaphore(concurrency)

    async def worker(idx: int) -> dict:
        async with sem:
            q = f"Question #{idx} (seed {seed}): What rule applies to Section {idx % 10}?"
            return await send_stream_request(
                client, model,
                [{"role": "system", "content": sys_prompt}, {"role": "user", "content": q}],
                max_tokens,
            )

    t0 = time.monotonic()
    warm_rows = await asyncio.gather(*(worker(i) for i in range(requests)))
    wall = time.monotonic() - t0
    warm = summarize_rows(warm_rows, wall)
    speedup = None
    if cold["ttft_ms"] and warm["ttft_p50_ms"] and warm["ttft_p50_ms"] > 0:
        speedup = round(cold["ttft_ms"] / warm["ttft_p50_ms"], 2)
    return {
        "prefix_tokens_approx": prefix_tokens,
        "concurrency": concurrency,
        "cold_ttft_ms": round(cold["ttft_ms"], 2) if cold["ttft_ms"] is not None else None,
        "warm": warm,
        "ttft_speedup_p50": speedup,
    }


async def run_batch_suite(
    client: httpx.AsyncClient,
    model: str,
    requests: int,
    concurrency: int,
    max_tokens: int,
    seed: int,
) -> dict:
    sem = asyncio.Semaphore(concurrency)

    async def worker(idx: int) -> dict:
        async with sem:
            payload = {
                "model": model,
                "messages": [{"role": "user", "content": make_unique_prompt(seed + 999, idx, topic_words=60)}],
                "max_tokens": max_tokens,
                "temperature": 0.0,
                "stream": False,
            }
            t0 = time.monotonic()
            try:
                resp = await client.post("/v1/chat/completions", json=payload)
                ok = resp.status_code == 200
                data = resp.json() if ok else {}
                usage = data.get("usage") or {}
                out_tok = int(usage.get("completion_tokens") or 0)
                return {"ok": ok, "e2e_ms": (time.monotonic() - t0) * 1000.0, "output_tokens": out_tok}
            except Exception:
                return {"ok": False, "e2e_ms": (time.monotonic() - t0) * 1000.0, "output_tokens": 0}

    t0 = time.monotonic()
    rows = await asyncio.gather(*(worker(i) for i in range(requests)))
    wall = time.monotonic() - t0
    ok_rows = [r for r in rows if r["ok"]]
    total_out = sum(r["output_tokens"] for r in ok_rows)
    return {
        "requests": requests,
        "completed": len(ok_rows),
        "concurrency": concurrency,
        "wall_s": round(wall, 3),
        "items_per_min": round(len(ok_rows) * 60.0 / wall, 2) if wall > 0 else 0.0,
        "output_tok_s": round(total_out / wall, 2) if wall > 0 else 0.0,
        "e2e_p95_ms": round(percentile([r["e2e_ms"] for r in ok_rows], 95), 2) if ok_rows else None,
        "gpu_sample": sample_gpu_metrics(),
    }


async def run_lifecycle_suite(
    client: httpx.AsyncClient,
    engine: str,
    model: str,
    cold_start_s: float | None = None,
    admin_api_key: str | None = None,
) -> dict:
    """Measure sleep/memory-release and wake/memory-resume latency plus post-wake TTFT."""
    before_gpu = sample_gpu_metrics()
    sg_headers = {"Authorization": f"Bearer {admin_api_key}"} if admin_api_key else None

    t_sleep = time.monotonic()
    if engine == "vllm":
        (await client.post("/sleep?level=1")).raise_for_status()
        status = (await client.get("/is_sleeping")).raise_for_status().json()
        sleep_confirmed = bool(status.get("is_sleeping"))
    else:
        (await client.post("/release_memory_occupation", json={}, headers=sg_headers)).raise_for_status()
        sleep_confirmed = True
    sleep_s = time.monotonic() - t_sleep
    sleeping_gpu = sample_gpu_metrics()

    t_wake = time.monotonic()
    if engine == "vllm":
        (await client.post("/wake_up")).raise_for_status()
    else:
        (await client.post("/resume_memory_occupation", json={}, headers=sg_headers)).raise_for_status()
    wake_s = time.monotonic() - t_wake

    first_req = await send_stream_request(
        client, model, [{"role": "user", "content": "Reply with OK."}], max_tokens=16
    )
    after_gpu = sample_gpu_metrics()

    return {
        "cold_start_s": round(cold_start_s, 3) if cold_start_s is not None else None,
        "sleep_s": round(sleep_s, 3),
        "sleep_confirmed": sleep_confirmed,
        "wake_s": round(wake_s, 3),
        "post_wake_ttft_ms": round(first_req["ttft_ms"], 2) if first_req["ttft_ms"] is not None else None,
        "post_wake_ok": first_req["ok"],
        "vram_before_mib": before_gpu["vram_used_mib"] if before_gpu else None,
        "vram_sleeping_mib": sleeping_gpu["vram_used_mib"] if sleeping_gpu else None,
        "vram_after_wake_mib": after_gpu["vram_used_mib"] if after_gpu else None,
    }


async def wait_for_ready(url: str, model: str, timeout_s: float = 600.0) -> float:
    t0 = time.monotonic()
    async with httpx.AsyncClient(base_url=url, timeout=15.0, trust_env=False) as client:
        while time.monotonic() - t0 < timeout_s:
            try:
                r = await client.get("/health")
                if r.status_code == 200:
                    m = (await client.get("/v1/models")).raise_for_status().json()
                    if any(item.get("id") == model for item in m.get("data", [])):
                        # Include first warmup request in cold-start readiness
                        w = await send_stream_request(client, model, [{"role": "user", "content": "Hi"}], 4)
                        if w["ok"]:
                            return time.monotonic() - t0
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.5)
    raise TimeoutError(f"engine at {url} did not become ready within {timeout_s}s")


def render_markdown_report(vllm: dict, sglang: dict) -> str:
    lines = [
        "# vLLM vs SGLang Performance Comparison",
        "",
        f"- Model: `{vllm.get('model')}` (mock={vllm.get('mock', False)})",
        f"- vLLM URL: `{vllm.get('url')}` | SGLang URL: `{sglang.get('url')}`",
        "",
        "## 1. Concurrency Scaling (Unique Prompts)",
        "",
        "| Concurrency | vLLM TTFT P95 (ms) | SGLang TTFT P95 (ms) | vLLM TPOT P50 (ms) | SGLang TPOT P50 (ms) | vLLM Out tok/s | SGLang Out tok/s |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    sg_by_c = {row["concurrency"]: row for row in sglang.get("concurrency", [])}
    for vr in vllm.get("concurrency", []):
        c = vr["concurrency"]
        sr = sg_by_c.get(c, {})
        lines.append(
            f"| {c} | {vr.get('ttft_p95_ms')} | {sr.get('ttft_p95_ms')} | "
            f"{vr.get('tpot_p50_ms')} | {sr.get('tpot_p50_ms')} | "
            f"{vr.get('output_tok_s')} | {sr.get('output_tok_s')} |"
        )

    vp, sp = vllm.get("prefix", {}), sglang.get("prefix", {})
    lines += [
        "",
        "## 2. Shared Prefix Cache (APC vs RadixAttention)",
        "",
        "| Metric | vLLM | SGLang |",
        "| :--- | ---: | ---: |",
        f"| Cold TTFT (ms) | {vp.get('cold_ttft_ms')} | {sp.get('cold_ttft_ms')} |",
        f"| Warm TTFT P50 (ms) | {(vp.get('warm') or {}).get('ttft_p50_ms')} | {(sp.get('warm') or {}).get('ttft_p50_ms')} |",
        f"| Warm TTFT P95 (ms) | {(vp.get('warm') or {}).get('ttft_p95_ms')} | {(sp.get('warm') or {}).get('ttft_p95_ms')} |",
        f"| Prefix Speedup (Cold / Warm P50) | {vp.get('ttft_speedup_p50')}x | {sp.get('ttft_speedup_p50')}x |",
    ]

    vl, sl = vllm.get("lifecycle") or {}, sglang.get("lifecycle") or {}
    lines += [
        "",
        "## 3. Time-Sharing Lifecycle (Sleep Mode vs Memory Saver)",
        "",
        "| Metric | vLLM | SGLang |",
        "| :--- | ---: | ---: |",
        f"| Cold Start (s) | {vl.get('cold_start_s')} | {sl.get('cold_start_s')} |",
        f"| Sleep / Release (s) | {vl.get('sleep_s')} | {sl.get('sleep_s')} |",
        f"| Wake / Resume (s) | {vl.get('wake_s')} | {sl.get('wake_s')} |",
        f"| Post-Wake First TTFT (ms) | {vl.get('post_wake_ttft_ms')} | {sl.get('post_wake_ttft_ms')} |",
        f"| Sleeping VRAM (MiB) | {vl.get('vram_sleeping_mib')} | {sl.get('vram_sleeping_mib')} |",
    ]

    vb, sb = vllm.get("batch", {}), sglang.get("batch", {})
    lines += [
        "",
        "## 4. Offline Batch Throughput",
        "",
        "| Metric | vLLM | SGLang |",
        "| :--- | ---: | ---: |",
        f"| Items / min | {vb.get('items_per_min')} | {sb.get('items_per_min')} |",
        f"| Output tok/s | {vb.get('output_tok_s')} | {sb.get('output_tok_s')} |",
        f"| E2E P95 (ms) | {vb.get('e2e_p95_ms')} | {sb.get('e2e_p95_ms')} |",
        "",
    ]
    return "\n".join(lines)


def _start_mock_server(engine: str, model: str) -> tuple[ThreadingHTTPServer, str]:
    state = {"sleeping": False, "seen_sys": set()}

    class MockHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/health":
                self._json(200, {"status": "ok"})
            elif self.path == "/v1/models":
                self._json(200, {"data": [{"id": model}]})
            elif self.path == "/is_sleeping":
                self._json(200, {"is_sleeping": state["sleeping"]})
            else:
                self._json(404, {"error": "not found"})

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length else b"{}"
            if self.path.startswith("/sleep") or self.path == "/release_memory_occupation":
                state["sleeping"] = True
                self._json(200, {"ok": True})
                return
            if self.path == "/wake_up" or self.path == "/resume_memory_occupation":
                state["sleeping"] = False
                self._json(200, {"ok": True})
                return
            if self.path != "/v1/chat/completions":
                self._json(404, {"error": "not found"})
                return
            req = json.loads(body)
            msgs = req.get("messages") or []
            sys_txt = msgs[0].get("content", "") if msgs and msgs[0].get("role") == "system" else ""
            cached = bool(sys_txt and sys_txt in state["seen_sys"])
            if sys_txt:
                state["seen_sys"].add(sys_txt)
            # Synthetic delay to verify metric pipelines (never used as GPU benchmark data).
            time.sleep(0.002 if cached else 0.008)
            max_tok = min(8, int(req.get("max_tokens", 8)))
            if req.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                for i in range(max_tok):
                    chunk = {"choices": [{"delta": {"content": f"t{i} "}}]}
                    self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(0.001)
                usage = {"choices": [], "usage": {"prompt_tokens": 32, "completion_tokens": max_tok}}
                self.wfile.write(f"data: {json.dumps(usage)}\n\n".encode())
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            else:
                self._json(200, {
                    "choices": [{"message": {"content": "ok " * max_tok}}],
                    "usage": {"prompt_tokens": 32, "completion_tokens": max_tok},
                })

        def _json(self, code: int, obj: dict):
            raw = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *args):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), MockHandler)
    port = srv.server_address[1]
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    return srv, f"http://127.0.0.1:{port}"


async def execute_run(
    engine: str,
    url: str,
    model: str,
    out_dir: Path,
    concurrencies: list[int],
    requests_per_level: int,
    max_tokens: int,
    prefix_tokens: int,
    prefix_requests: int,
    batch_requests: int,
    batch_concurrency: int,
    run_lifecycle: bool,
    cold_start_s: float | None = None,
    admin_api_key: str | None = None,
    mock: bool = False,
    seed: int = 42,
) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    async with httpx.AsyncClient(base_url=url, timeout=120.0, trust_env=False) as client:
        concurrency_res = await run_concurrency_suite(
            client, model, concurrencies, requests_per_level, max_tokens, seed
        )
        prefix_res = await run_prefix_suite(
            client, model, prefix_tokens, prefix_requests, min(8, max(concurrencies)), max_tokens, seed
        )
        batch_res = await run_batch_suite(
            client, model, batch_requests, batch_concurrency, max_tokens, seed
        )
        lifecycle_res = None
        if run_lifecycle:
            lifecycle_res = await run_lifecycle_suite(
                client, engine, model, cold_start_s=cold_start_s, admin_api_key=admin_api_key
            )

    result = {
        "engine": engine,
        "model": model,
        "url": url,
        "mock": mock,
        "timestamp": time.time(),
        "concurrency": concurrency_res,
        "prefix": prefix_res,
        "batch": batch_res,
        "lifecycle": lifecycle_res,
    }
    (out_dir / "results.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="mode", required=True)

    p_mock = sub.add_parser("mock", help="Run CPU-only mock comparison for both vLLM and SGLang")
    p_mock.add_argument("--out", required=True, type=Path)

    p_run = sub.add_parser("run", help="Benchmark one live engine (vllm or sglang)")
    p_run.add_argument("--engine", required=True, choices=["vllm", "sglang"])
    p_run.add_argument("--url", required=True)
    p_run.add_argument("--model", required=True)
    p_run.add_argument("--out", required=True, type=Path)
    p_run.add_argument("--concurrencies", default="1,8,16,32,64")
    p_run.add_argument("--requests-per-level", type=int, default=32)
    p_run.add_argument("--max-tokens", type=int, default=128)
    p_run.add_argument("--prefix-tokens", type=int, default=4096)
    p_run.add_argument("--prefix-requests", type=int, default=24)
    p_run.add_argument("--batch-requests", type=int, default=64)
    p_run.add_argument("--batch-concurrency", type=int, default=16)
    p_run.add_argument("--skip-lifecycle", action="store_true")
    p_run.add_argument("--launch-cmd-json", help="Optional JSON argv to launch engine and measure cold start")
    p_run.add_argument("--admin-api-key", help="Admin API key for SGLang admin_force endpoints (e.g. memory saver)")
    p_run.add_argument("--seed", type=int, default=42)

    p_rep = sub.add_parser("report", help="Render Markdown comparison from vLLM and SGLang results.json")
    p_rep.add_argument("--vllm", required=True, type=Path)
    p_rep.add_argument("--sglang", required=True, type=Path)
    p_rep.add_argument("--out", required=True, type=Path)

    args = p.parse_args()

    if args.mode == "mock":
        args.out.mkdir(parents=True, exist_ok=True)
        v_srv, v_url = _start_mock_server("vllm", "mock-model")
        s_srv, s_url = _start_mock_server("sglang", "mock-model")
        try:
            v_res = await execute_run(
                "vllm", v_url, "mock-model", args.out / "vllm",
                concurrencies=[1, 4], requests_per_level=4, max_tokens=6,
                prefix_tokens=128, prefix_requests=4, batch_requests=6, batch_concurrency=3,
                run_lifecycle=True, cold_start_s=0.1, mock=True,
            )
            s_res = await execute_run(
                "sglang", s_url, "mock-model", args.out / "sglang",
                concurrencies=[1, 4], requests_per_level=4, max_tokens=6,
                prefix_tokens=128, prefix_requests=4, batch_requests=6, batch_concurrency=3,
                run_lifecycle=True, cold_start_s=0.1, mock=True,
            )
            md = render_markdown_report(v_res, s_res)
            (args.out / "report.md").write_text(md, encoding="utf-8")
            assert v_res["lifecycle"]["sleep_confirmed"] and v_res["lifecycle"]["post_wake_ok"]
            assert s_res["lifecycle"]["sleep_confirmed"] and s_res["lifecycle"]["post_wake_ok"]
            print("ENGINE_COMPARE_MOCK_PASS")
        finally:
            v_srv.shutdown()
            v_srv.server_close()
            s_srv.shutdown()
            s_srv.server_close()
        return

    if args.mode == "report":
        v_res = json.loads(args.vllm.read_text(encoding="utf-8"))
        s_res = json.loads(args.sglang.read_text(encoding="utf-8"))
        md = render_markdown_report(v_res, s_res)
        args.out.write_text(md, encoding="utf-8")
        print(md)
        return

    proc = None
    cold_start_s = None
    try:
        if args.launch_cmd_json:
            argv = json.loads(args.launch_cmd_json)
            env = dict(os.environ)
            if args.engine == "vllm" and not args.skip_lifecycle:
                env["VLLM_SERVER_DEV_MODE"] = "1"
            proc = subprocess.Popen(argv, env=env, start_new_session=(os.name != "nt"))
            cold_start_s = await wait_for_ready(args.url, args.model)

        levels = [int(x.strip()) for x in args.concurrencies.split(",") if x.strip()]
        res = await execute_run(
            args.engine, args.url, args.model, args.out,
            concurrencies=levels,
            requests_per_level=args.requests_per_level,
            max_tokens=args.max_tokens,
            prefix_tokens=args.prefix_tokens,
            prefix_requests=args.prefix_requests,
            batch_requests=args.batch_requests,
            batch_concurrency=args.batch_concurrency,
            run_lifecycle=not args.skip_lifecycle,
            cold_start_s=cold_start_s,
            admin_api_key=args.admin_api_key,
            mock=False,
            seed=args.seed,
        )
        print(json.dumps({"engine": res["engine"], "out": str(args.out / "results.json")}, indent=2))
    finally:
        if proc is not None and proc.poll() is None:
            if os.name != "nt":
                os.killpg(proc.pid, signal.SIGTERM)
            else:
                proc.terminate()
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    asyncio.run(main())
