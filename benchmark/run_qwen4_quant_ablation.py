"""REQUIRES_CLUSTER: same-engine quantization benchmark (throughput, long-context prefill/cache, telemetry)."""
import argparse
import json
import math
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import requests

BASE = "http://127.0.0.1:18003"


def percentile(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    return round(s[math.ceil(p * len(s) / 100) - 1], 3)


def read_tel():
    sample = {}
    try:
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=utilization.gpu,memory.used,power.draw", "--format=csv,noheader,nounits"],
            text=True,
            timeout=3,
        ).strip()
        u, m, p = [float(x.strip()) for x in out.split(",")]
        sample.update(gpu_util_pct=u, vram_used_mib=m, power_w=p)
    except Exception:
        pass
    try:
        for line in requests.get(BASE + "/metrics", timeout=3).text.splitlines():
            if line.startswith("#") or " " not in line:
                continue
            k, v = line.rsplit(" ", 1)
            name = k.split("{")[0]
            if name in ("vllm:kv_cache_usage_perc", "vllm:gpu_cache_usage_perc"):
                sample["kv_cache_pct"] = float(v)
    except Exception:
        pass
    return sample


class Sampler:
    def __init__(self, interval=0.5):
        self.interval = interval
        self.rows = []
        self._stop = threading.Event()
        self._t = None

    def start(self):
        self.rows = []
        self._stop.clear()
        self._t = threading.Thread(target=self._run, daemon=True)
        self._t.start()

    def _run(self):
        while not self._stop.is_set():
            s = read_tel()
            if s:
                self.rows.append(s)
            self._stop.wait(self.interval)

    def stop(self):
        self._stop.set()
        if self._t:
            self._t.join(timeout=3)
        if not self.rows:
            return {}
        out = {"samples": len(self.rows)}
        for k in ("gpu_util_pct", "vram_used_mib", "power_w", "kv_cache_pct"):
            vs = [r[k] for r in self.rows if k in r]
            if vs:
                out[k] = {"avg": round(sum(vs) / len(vs), 2), "max": round(max(vs), 2)}
        return out


def req_one(model, prompt, out_tokens, barrier):
    body = {
        "model": model,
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


def summarize(rows, elapsed):
    ok = [r for r in rows if r.get("done") and "usage" in r]
    ttfts = [r["ttft_ms"] for r in ok if "ttft_ms" in r]
    tpots = [
        (r["last_text_ms"] - r["ttft_ms"]) / (r["usage"]["completion_tokens"] - 1)
        for r in ok
        if r["usage"].get("completion_tokens", 0) > 1 and r["last_text_ms"] > r["ttft_ms"]
    ]
    tot_out = sum(r["usage"]["completion_tokens"] for r in ok)
    tpot_p50 = percentile(tpots, 50)
    return {
        "n": len(rows),
        "ok": len(ok),
        "elapsed_s": round(elapsed, 3),
        "ttft_p50_ms": percentile(ttfts, 50),
        "tpot_p50_ms": tpot_p50,
        "per_req_dec_tok_s": round(1000.0 / tpot_p50, 2) if tpot_p50 else None,
        "agg_output_tok_s": round(tot_out / elapsed, 2) if elapsed > 0 else 0,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", default="fp8")
    parser.add_argument("--repo", default="Qwen/Qwen4-35B-A3B-FP8")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    gpu_name = subprocess.check_output(
        ["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader"],
        text=True,
    ).strip()

    # Warmup
    req_one(args.model, "Warmup." + " blue" * 100, 16, None)

    report = {
        "model": args.model,
        "repo": args.repo,
        "gpu": gpu_name,
        "vllm": "0.35.0rc1.dev877+g47ef7350b",
        "enforce_eager": False,
        "rust_frontend": True,
        "throughput_grid": [],
        "long_context_cache": [],
    }

    # 1. Throughput grid matching E1 (input=1024, output=128 & 512, c=1,4,8,16)
    for out_tok in (128, 512):
        for conc in (1, 4, 8, 16):
            prompts = [f"FP8-{out_tok}-C{conc}-{i}." + " green" * 992 + "\nList integers:" for i in range(conc)]
            s = Sampler(0.5)
            s.start()
            b = Barrier(conc)
            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=conc) as pool:
                rows = list(pool.map(lambda p: req_one(args.model, p, out_tok, b), prompts))
            elapsed = time.perf_counter() - t0
            tel = s.stop()
            summ = summarize(rows, elapsed)
            report["throughput_grid"].append(dict(prompt_tokens=1024, output_tokens=out_tok, concurrency=conc, summary=summ, telemetry=tel))
            print(f"OUT={out_tok:3d} C={conc:2d} | ok={summ['ok']}/{conc} TTFT={summ['ttft_p50_ms']}ms Dec={summ['per_req_dec_tok_s']}/s Agg={summ['agg_output_tok_s']}/s VRAM={tel.get('vram_used_mib',{}).get('max')}MiB Pwr={tel.get('power_w',{}).get('avg')}W", flush=True)

    # 2. Long context cold vs warm Prefix Cache (n=4096, 8192, 16384, 30208, c=1, output=128)
    for n in (4096, 8192, 16384, 30208):
        prompt = f"FP8-Long-{n}." + " blue" * (n - 32) + "\nList integers:"
        cold = req_one(args.model, prompt, 128, None)
        warm = req_one(args.model, prompt, 128, None)
        entry = {
            "length_class": n,
            "cold_ttft_ms": cold.get("ttft_ms"),
            "warm_ttft_ms": warm.get("ttft_ms"),
            "cold_ok": cold.get("done"),
            "warm_ok": warm.get("done"),
        }
        report["long_context_cache"].append(entry)
        print(f"LONG n={n:5d} | cold={entry['cold_ttft_ms']}ms warm={entry['warm_ttft_ms']}ms", flush=True)

    Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
