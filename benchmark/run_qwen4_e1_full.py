"""REQUIRES_CLUSTER: E1 full capacity sweep (output lengths, QPS knee, GPU/KV telemetry)."""
import argparse
import asyncio
import json
import math
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import httpx
import requests

BASE = "http://127.0.0.1:18003"
OUTPUT = Path("/tmp/q4-e1-full.json")


def percentile(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    return round(s[math.ceil(p * len(s) / 100) - 1], 3)


def read_telemetry():
    sample = {"ts": round(time.time(), 2)}
    try:
        out = subprocess.check_output(
            [
                "nvidia-smi",
                "--query-gpu=utilization.gpu,memory.used,memory.total,power.draw",
                "--format=csv,noheader,nounits",
            ],
            text=True,
            timeout=3,
        ).strip()
        parts = [p.strip() for p in out.split(",")]
        sample["gpu_util_pct"] = float(parts[0])
        sample["vram_used_mib"] = float(parts[1])
        sample["vram_total_mib"] = float(parts[2])
        sample["power_w"] = float(parts[3])
    except Exception:
        pass
    try:
        txt = requests.get(BASE + "/metrics", timeout=3).text
        for line in txt.splitlines():
            if line.startswith("#") or " " not in line:
                continue
            k, v = line.rsplit(" ", 1)
            name = k.split("{")[0]
            if name in (
                "vllm:kv_cache_usage_perc",
                "vllm:gpu_cache_usage_perc",
                "vllm:num_requests_running",
                "vllm:num_requests_waiting",
            ):
                sample[name] = float(v)
    except Exception:
        pass
    return sample


class TelemetrySampler:
    def __init__(self, interval=0.5):
        self.interval = interval
        self.samples = []
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        self.samples = []
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self):
        while not self._stop.is_set():
            self.samples.append(read_telemetry())
            self._stop.wait(self.interval)

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=3)
        return self.summarize()

    def summarize(self):
        if not self.samples:
            return {}
        def stats(key):
            vs = [s[key] for s in self.samples if key in s]
            if not vs:
                return None
            return {"avg": round(sum(vs) / len(vs), 2), "max": round(max(vs), 2)}
        kv_key = "vllm:kv_cache_usage_perc" if any("vllm:kv_cache_usage_perc" in s for s in self.samples) else "vllm:gpu_cache_usage_perc"
        return {
            "samples": len(self.samples),
            "gpu_util_pct": stats("gpu_util_pct"),
            "vram_used_mib": stats("vram_used_mib"),
            "power_w": stats("power_w"),
            "kv_cache_pct": stats(kv_key),
            "running_reqs": stats("vllm:num_requests_running"),
            "waiting_reqs": stats("vllm:num_requests_waiting"),
        }


def run_sync_req(prompt, out_tokens, barrier):
    body = {
        "model": "awq",
        "prompt": prompt,
        "max_tokens": out_tokens,
        "min_tokens": out_tokens,
        "ignore_eos": True,
        "temperature": 0,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    row = {"done": False}
    if barrier:
        barrier.wait(timeout=30)
    t0 = time.perf_counter()
    try:
        with requests.post(BASE + "/v1/completions", json=body, stream=True, timeout=240) as resp:
            row["status"] = resp.status_code
            resp.raise_for_status()
            for line in resp.iter_lines(chunk_size=None):
                if line == b"data: [DONE]":
                    row["done"] = True
                    break
                if not line.startswith(b"data: "):
                    continue
                ev = json.loads(line[6:])
                if any(c.get("text") for c in ev.get("choices") or []):
                    now = (time.perf_counter() - t0) * 1000
                    row.setdefault("ttft_ms", round(now, 3))
                    row["last_text_ms"] = round(now, 3)
                if ev.get("usage"):
                    row["usage"] = ev["usage"]
    except (ValueError, requests.RequestException) as exc:
        row["error"] = type(exc).__name__
    row["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 3)
    return row


def summarize_rows(rows, elapsed_s):
    ok = [r for r in rows if r.get("done") and "usage" in r]
    ttfts = [r["ttft_ms"] for r in ok if "ttft_ms" in r]
    tpots = []
    for r in ok:
        ct = r["usage"].get("completion_tokens", 0)
        if ct > 1 and "ttft_ms" in r and "last_text_ms" in r:
            dt = r["last_text_ms"] - r["ttft_ms"]
            if dt > 0:
                tpots.append(dt / (ct - 1))
    tot_out = sum(r["usage"].get("completion_tokens", 0) for r in ok)
    tot_in = sum(r["usage"].get("prompt_tokens", 0) for r in ok)
    return {
        "n": len(rows),
        "ok": len(ok),
        "elapsed_s": round(elapsed_s, 3),
        "ttft_ms": {"p50": percentile(ttfts, 50), "p95": percentile(ttfts, 95), "p99": percentile(ttfts, 99)},
        "tpot_ms_p50": percentile(tpots, 50),
        "per_req_dec_tok_s": round(1000.0 / percentile(tpots, 50), 2) if tpots and percentile(tpots, 50) else None,
        "agg_output_tok_s": round(tot_out / elapsed_s, 2) if elapsed_s > 0 else 0,
        "agg_input_tok_s": round(tot_in / elapsed_s, 2) if elapsed_s > 0 else 0,
    }


async def run_qps_level(rate_rps, duration_s, prompt_tokens=1024, out_tokens=128):
    n_reqs = max(4, int(round(rate_rps * duration_s)))
    sampler = TelemetrySampler(interval=0.5)
    sampler.start()
    t_start = time.perf_counter()

    async with httpx.AsyncClient(base_url=BASE, timeout=180.0) as client:
        async def send_one(idx):
            due = idx / rate_rps
            wait = t_start + due - time.perf_counter()
            if wait > 0:
                await asyncio.sleep(wait)
            prompt = f"QPS-{rate_rps}-{idx}." + " blue" * (prompt_tokens - 32) + "\nList integers from 1 to 500:"
            body = {
                "model": "awq",
                "prompt": prompt,
                "max_tokens": out_tokens,
                "min_tokens": out_tokens,
                "ignore_eos": True,
                "temperature": 0,
                "stream": True,
                "stream_options": {"include_usage": True},
            }
            row = {"idx": idx, "done": False}
            t0 = time.perf_counter()
            try:
                async with client.stream("POST", "/v1/completions", json=body) as resp:
                    row["status"] = resp.status_code
                    resp.raise_for_status()
                    async for line in resp.aiter_lines():
                        if line == "data: [DONE]":
                            row["done"] = True
                            break
                        if not line.startswith("data: "):
                            continue
                        ev = json.loads(line[6:])
                        if any(c.get("text") for c in ev.get("choices") or []):
                            now = (time.perf_counter() - t0) * 1000
                            row.setdefault("ttft_ms", round(now, 3))
                            row["last_text_ms"] = round(now, 3)
                        if ev.get("usage"):
                            row["usage"] = ev["usage"]
            except (httpx.HTTPError, ValueError) as exc:
                row["error"] = type(exc).__name__
            row["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 3)
            return row

        rows = await asyncio.gather(*(send_one(i) for i in range(n_reqs)))

    elapsed = time.perf_counter() - t_start
    tel = sampler.stop()
    return {
        "rate_rps": rate_rps,
        "duration_s": duration_s,
        "prompt_tokens": prompt_tokens,
        "output_tokens": out_tokens,
        "summary": summarize_rows(rows, elapsed),
        "telemetry": tel,
    }


def save(path, report):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default=str(OUTPUT))
    args = parser.parse_args()
    out_path = Path(args.output)

    gpu_name = subprocess.check_output(
        ["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader"],
        text=True,
    ).strip()
    report = {
        "model": "Mohammed-nabulsi/Qwen4-35B-A3B-AWQ-W4A16",
        "gpu": gpu_name,
        "vllm": "0.35.0rc1.dev877+g47ef7350b",
        "enforce_eager": False,
        "rust_frontend": True,
        "output_length_sweep": [],
        "qps_sweep": [],
    }

    # Warmup
    run_sync_req("Warmup prompt." + " blue" * 200, 16, None)

    # Part 1: Output length matrix (128, 512, 2048) x concurrency (1, 4, 8, 16) at input=1024
    for out_tok in (128, 512, 2048):
        for conc in (1, 4, 8, 16):
            # Unique prompts per request to avoid prefix-cache skew
            prompts = [
                f"OutLen-{out_tok}-C{conc}-{i}." + " green" * 992 + "\nList integers from 1 to 2000:"
                for i in range(conc)
            ]
            sampler = TelemetrySampler(interval=0.5)
            sampler.start()
            barrier = Barrier(conc)
            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=conc) as pool:
                rows = list(pool.map(lambda p: run_sync_req(p, out_tok, barrier), prompts))
            elapsed = time.perf_counter() - t0
            tel = sampler.stop()
            entry = {
                "prompt_tokens": 1024,
                "output_tokens": out_tok,
                "concurrency": conc,
                "summary": summarize_rows(rows, elapsed),
                "telemetry": tel,
            }
            report["output_length_sweep"].append(entry)
            save(out_path, report)
            print(
                f"OUT={out_tok:4d} C={conc:2d} | ok={entry['summary']['ok']}/{conc} "
                f"TTFT_p50={entry['summary']['ttft_ms']['p50']}ms "
                f"Dec={entry['summary']['per_req_dec_tok_s']}/s "
                f"Agg={entry['summary']['agg_output_tok_s']}/s "
                f"GPU={tel.get('gpu_util_pct', {}).get('avg')}% "
                f"KV={tel.get('kv_cache_pct', {}).get('max')} "
                f"Pwr={tel.get('power_w', {}).get('avg')}W",
                flush=True,
            )

    # Part 2: Steady-state arrival rate (QPS) sweep at input=1024, output=128
    for rps in (1, 2, 4, 8, 12):
        entry = asyncio.run(run_qps_level(rps, duration_s=20, prompt_tokens=1024, out_tokens=128))
        report["qps_sweep"].append(entry)
        save(out_path, report)
        s = entry["summary"]
        tel = entry["telemetry"]
        print(
            f"QPS={rps:2d} | ok={s['ok']}/{s['n']} TTFT p50={s['ttft_ms']['p50']}ms p95={s['ttft_ms']['p95']}ms "
            f"Agg={s['agg_output_tok_s']}/s wait_max={tel.get('waiting_reqs', {}).get('max')} "
            f"GPU={tel.get('gpu_util_pct', {}).get('avg')}% Pwr={tel.get('power_w', {}).get('avg')}W",
            flush=True,
        )


if __name__ == "__main__":
    main()
