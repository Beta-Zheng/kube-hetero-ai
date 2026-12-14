"""REQUIRES_CLUSTER: run on an isolated Qwen4 AWQ vLLM host."""
import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import requests

BASE = "http://127.0.0.1:18003"
OUTPUT = Path("/tmp/q4-capacity.json")


def counters():
    resp = requests.get(BASE + "/metrics", timeout=10)
    resp.raise_for_status()
    return {line.split("{")[0]: int(float(line.split()[-1]))
            for line in resp.text.splitlines()
            if line.startswith(("vllm:prefix_cache_hits_total{", "vllm:prefix_cache_queries_total{"))}


def sample(prompt, tokens, barrier):
    body = dict(model="awq", prompt=prompt, max_tokens=tokens, min_tokens=tokens,
                ignore_eos=True, temperature=0, stream=True, stream_options={"include_usage": True})
    row = {"done": False}
    barrier.wait(timeout=30)
    start = time.perf_counter()
    try:
        with requests.post(BASE + "/v1/completions", json=body, stream=True, timeout=150) as resp:
            row["status"] = resp.status_code
            resp.raise_for_status()
            for line in resp.iter_lines(chunk_size=None):
                if line == b"data: [DONE]":
                    row["done"] = True
                    break
                if not line.startswith(b"data: "):
                    continue
                event = json.loads(line[6:])
                if any(c.get("text") for c in event.get("choices", [])):
                    now = (time.perf_counter() - start) * 1000
                    row.setdefault("ttft_ms", round(now, 3))
                    row["last_text_ms"] = round(now, 3)
                if event.get("usage"):
                    row["usage"] = event["usage"]
    except (ValueError, requests.RequestException) as exc:
        row["error"] = type(exc).__name__
    row["elapsed_ms"] = round((time.perf_counter() - start) * 1000, 3)
    return row


def capacity(output_path=OUTPUT, enforce_eager=False):
    output_path = Path(output_path)
    if output_path.exists():
        raise FileExistsError(output_path)
    for _ in range(150):
        try:
            if requests.get(BASE + "/health", timeout=4).ok:
                break
        except requests.RequestException:
            pass
        time.sleep(4)
    else:
        raise TimeoutError("engine startup")
    gpu_name = subprocess.check_output(["nvidia-smi", "--query-gpu=name,memory.total,driver_version",
                                        "--format=csv,noheader"], text=True).strip()
    report = dict(model="Mohammed-nabulsi/Qwen4-35B-A3B-AWQ-W4A16", gpu=gpu_name,
                  revision="b1b8a6f06c929b5c54a3ff3054a72bfb04b782ef", vllm="0.35.0rc1.dev877+g47ef7350b",
                  endpoint="/v1/completions", max_model_len=32768, max_num_seqs=16,
                  max_num_batched_tokens=4096, gpu_memory_utilization=0.85,
                  engram_cpu_offload=True, enforce_eager=enforce_eager, language_model_only=True, batches=[])
    grid = [(256, 1, 16, 1)] + [(n, c, 128, 3) for n in (256, 1024, 4096, 8192, 16384, 30208)
                                for c in (1, 4, 8, 16) if n * c <= 65536]
    for n, concurrency, output, trials in grid:
        for trial in range(trials):
            prompts = []
            for i in range(concurrency):
                key = f"{n}-{concurrency}-{output}-{trial}-{i}"
                text = f"Document {key}." + " blue" * (n - 32) + "\nList the integers from 1 to 500:"
                prompts.append(text)
            for mode in (["warmup"] if output == 16 else ["first", "repeat"]):
                batch = dict(length_class=n, concurrency=concurrency, output=output, trial=trial,
                             mode=mode, before=counters())
                barrier = Barrier(concurrency)
                with ThreadPoolExecutor(max_workers=concurrency) as pool:
                    start = time.perf_counter()
                    batch["rows"] = list(pool.map(lambda p: sample(p, output, barrier), prompts))
                    batch["elapsed_s"] = time.perf_counter() - start
                batch["after"] = counters()
                report["batches"].append(batch)
                tmp = output_path.with_suffix(".tmp")
                tmp.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")
                tmp.replace(output_path)
                if any(not r["done"] or "usage" not in r for r in batch["rows"]):
                    raise RuntimeError("incomplete batch, inspect checkpoint")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default=str(OUTPUT))
    parser.add_argument("--enforce-eager", action="store_true")
    args = parser.parse_args()
    capacity(output_path=args.output, enforce_eager=args.enforce_eager)
