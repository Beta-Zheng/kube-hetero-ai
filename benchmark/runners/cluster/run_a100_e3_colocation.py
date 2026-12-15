"""REQUIRES_CLUSTER: E3 colocation benchmark (Group A online-only, B shared, C static VRAM isolation)."""
import argparse
import asyncio
import json
import math
import subprocess
import threading
import time
from pathlib import Path

import httpx


def percentile(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    return round(s[math.ceil(p * len(s) / 100) - 1], 3)


def sample_gpu():
    try:
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=utilization.gpu,memory.used,power.draw", "--format=csv,noheader,nounits"],
            text=True,
            timeout=3,
        ).strip()
        u, m, p = [float(x.strip()) for x in out.split(",")]
        return {"gpu_util_pct": u, "vram_used_mib": m, "power_w": p}
    except Exception:
        return {}


class GpuMonitor:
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
            s = sample_gpu()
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
        for k in ("gpu_util_pct", "vram_used_mib", "power_w"):
            vs = [r[k] for r in self.rows if k in r]
            out[k] = {"avg": round(sum(vs) / len(vs), 2), "max": round(max(vs), 2)}
        return out


async def send_completion(client, model, prompt, out_tokens):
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


def complete(row, expected):
    # Fixed-length requests must finish the requested work, even if the server sends [DONE].
    usage = row.get("usage") or {}
    return (row.get("status") == 200 and row.get("done") is True and not row.get("error")
            and "ttft_ms" in row and type(usage.get("prompt_tokens")) is int and usage["prompt_tokens"] > 0
            and usage.get("completion_tokens") == expected)


async def run_group(args):
    mon = GpuMonitor(interval=0.5)
    stop_offline = asyncio.Event()
    offline_rows = []
    if min(args.online_rps, args.duration_s) <= 0 or (args.group != "A" and args.offline_concurrency < 1):
        raise ValueError("Invalid load")
    same = not args.offline_url or args.offline_url.rstrip("/") == args.online_url.rstrip("/")
    if args.group == "B" and (not same or args.model != args.offline_model):
        raise ValueError("Group B requires the same endpoint and model")
    if args.group == "C" and same:
        raise ValueError("Group C requires a separate offline endpoint")

    async def measured(*params):
        start = time.perf_counter()
        row = await send_completion(*params)
        row.update(start_s=start - t0, end_s=time.perf_counter() - t0)
        return row

    async def offline_worker(wid, client):
        idx = 0
        while not stop_offline.is_set():
            prompt = f"Offline-{args.group}-W{wid}-{idx}." + " orange" * (args.offline_prompt - 32) + "\nSummarize:"
            r = await measured(client, args.offline_model, prompt, args.offline_tokens)
            offline_rows.append(r)
            if not complete(r, args.offline_tokens):
                return
            idx += 1

    async with (
        httpx.AsyncClient(base_url=args.online_url, timeout=180.0) as online_client,
        httpx.AsyncClient(base_url=args.offline_url or args.online_url, timeout=180.0) as offline_client,
    ):
        warm = [await send_completion(online_client, args.model, "Warmup." + " blue" * 64, 16)]
        if args.group != "A":
            warm.append(await send_completion(offline_client, args.offline_model, "Warmup." + " orange" * 64, 16))
        if not all(complete(r, 16) for r in warm):
            raise RuntimeError(f"Warmup failed {warm}")

        n_online = max(1, round(args.online_rps * args.duration_s))

        async def send_online(i):
            due = i / args.online_rps
            wait = t0 + due - time.perf_counter()
            if wait > 0:
                await asyncio.sleep(wait)
            prompt = f"Online-{args.group}-{i}." + " blue" * (args.online_prompt - 32) + "\nAnswer:"
            return await measured(online_client, args.model, prompt, args.online_tokens)

        mon.start()
        t0 = time.perf_counter()
        workers = args.offline_concurrency if args.group != "A" else 0
        tasks = [asyncio.create_task(offline_worker(i, offline_client)) for i in range(workers)]
        try:
            online_rows = await asyncio.gather(*(send_online(i) for i in range(n_online)))
        finally:
            online_end = time.perf_counter() - t0
            stop_offline.set()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            # Include drain time whenever the numerator includes the final offline batch.
            elapsed = time.perf_counter() - t0
            gpu_stats = mon.stop()
        errors = [type(exc).__name__ for exc in results if isinstance(exc, BaseException)]

    ok_on = [r for r in online_rows if complete(r, args.online_tokens)]
    ok_off = [r for r in offline_rows if complete(r, args.offline_tokens)]
    ttfts = [r["ttft_ms"] for r in ok_on if "ttft_ms" in r]
    e2es = [r["elapsed_ms"] for r in ok_on]
    on_tok = sum(r["usage"]["completion_tokens"] for r in ok_on)
    off_tok = sum(r["usage"]["completion_tokens"] for r in ok_off)

    result = {
        "group": args.group,
        "load": {name: getattr(args, name) for name in (
            "online_rps", "duration_s", "online_prompt", "online_tokens",
            "offline_concurrency", "offline_prompt", "offline_tokens")},
        "model": args.model,
        "offline_model": args.offline_model,
        "online_url": args.online_url,
        "offline_url": args.offline_url or args.online_url,
        "valid": not errors and len(ok_on) == n_online and len(ok_off) == len(offline_rows) >= workers,
        "worker_errors": errors,
        "duration_s": elapsed,
        "online_end_s": online_end,
        "drain_s": elapsed - online_end,
        "online_rows": online_rows,
        "offline_rows": offline_rows,
        "online": {
            "n": len(online_rows),
            "ok": len(ok_on),
            "ttft_ms": {"p50": percentile(ttfts, 50), "p95": percentile(ttfts, 95), "p99": percentile(ttfts, 99)},
            "e2e_ms": {"p50": percentile(e2es, 50), "p95": percentile(e2es, 95), "p99": percentile(e2es, 99)},
            "output_tok_s": round(on_tok / elapsed, 2) if elapsed > 0 else 0,
        },
        "offline": {
            "completed": len(ok_off),
            "total_output_tokens": off_tok,
            "output_tok_s": round(off_tok / elapsed, 2) if elapsed > 0 else 0,
        },
        "total_output_tok_s": round((on_tok + off_tok) / elapsed, 2) if elapsed > 0 else 0,
        "gpu": gpu_stats,
    }
    Path(args.output).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if not k.endswith("_rows")}, indent=2))
    if not result["valid"]:
        raise RuntimeError("Incomplete E3 run")
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", required=True, choices=("A", "B", "C"))
    parser.add_argument("--online-url", default="http://127.0.0.1:18003")
    parser.add_argument("--offline-url", default="")
    parser.add_argument("--model", default="awq")
    parser.add_argument("--offline-model", default="awq")
    parser.add_argument("--online-rps", type=float, default=3.0)
    parser.add_argument("--duration-s", type=float, default=25.0)
    parser.add_argument("--online-prompt", type=int, default=256)
    parser.add_argument("--online-tokens", type=int, default=128)
    parser.add_argument("--offline-concurrency", type=int, default=4)
    parser.add_argument("--offline-prompt", type=int, default=8192)
    parser.add_argument("--offline-tokens", type=int, default=512)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    asyncio.run(run_group(args))


if __name__ == "__main__":
    main()
