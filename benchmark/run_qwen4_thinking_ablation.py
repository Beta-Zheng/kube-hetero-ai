"""REQUIRES_CLUSTER: single-variable thinking on/off ablation on an isolated Qwen4 vLLM host."""
import argparse
import json
import math
import subprocess
import time
from pathlib import Path

import requests

BASE = "http://127.0.0.1:18003"
OUTPUT = Path("/tmp/q4-thinking-ablation.json")

# Fixed prompt set across four categories (reasoning, coding, summarization, factual)
# so thinking=True and thinking=False are compared on identical inputs and engine state.
PROMPTS = [
    ("math-1", "Solve step by step and give the final integer: A cluster has 3 A100 nodes (40GB each) and 4 C500 nodes (64GB each). Each online replica needs 28GB and each offline job needs 16GB. If 5 online replicas are placed first, what is the maximum number of offline jobs that can fit without splitting a job across nodes?"),
    ("math-2", "A store sells 3 types of GPU hours: A at $2/hr, B at $3/hr, C at $5/hr. A team spends $47 for 15 GPU-hours total and uses twice as many B hours as C hours. How many hours of A did they buy?"),
    ("math-3", "Find the smallest positive integer n such that n mod 3 = 2, n mod 5 = 3, and n mod 7 = 2."),
    ("code-1", "Write a concise Python function `merge_intervals(intervals)` that merges overlapping closed intervals `[start, end]` and returns them sorted. Include edge cases for empty input and touching endpoints."),
    ("code-2", "Write a Go function `DedupStrings(in []string) []string` that preserves first-seen order without mutating `in`."),
    ("code-3", "Explain in 4 bullet points why Redis Lua scripts avoid TOCTOU races in quota reservation compared to GET followed by SET."),
    ("sys-1", "In Kubernetes with Kueue, explain the difference between suspending a Job (`spec.suspend=true`) and deleting a Pod directly when preempting offline workloads."),
    ("sys-2", "List 3 concrete causes of high TTFT in an LLM serving engine and 1 mitigation for each."),
]


def percentile(values, p):
    if not values:
        return None
    s = sorted(values)
    return round(s[math.ceil(p * len(s) / 100) - 1], 3)


def run_one(prompt_id, prompt, enable_thinking, max_tokens):
    body = {
        "model": "awq",
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0,
        "stream": True,
        "stream_options": {"include_usage": True},
        "chat_template_kwargs": {"enable_thinking": enable_thinking},
    }
    row = {
        "id": prompt_id,
        "enable_thinking": enable_thinking,
        "done": False,
        "reasoning_chunks": 0,
        "content_chunks": 0,
        "reasoning_chars": 0,
        "content_chars": 0,
    }
    t0 = time.perf_counter()
    try:
        with requests.post(BASE + "/v1/chat/completions", json=body, stream=True, timeout=180) as resp:
            row["status"] = resp.status_code
            resp.raise_for_status()
            for line in resp.iter_lines(chunk_size=None):
                if line == b"data: [DONE]":
                    row["done"] = True
                    break
                if not line.startswith(b"data: "):
                    continue
                ev = json.loads(line[6:])
                if ev.get("usage"):
                    row["usage"] = ev["usage"]
                for ch in ev.get("choices") or []:
                    d = ch.get("delta") or {}
                    rtxt = d.get("reasoning") or d.get("reasoning_content") or ""
                    ctxt = d.get("content") or ""
                    now = round((time.perf_counter() - t0) * 1000, 3)
                    if rtxt:
                        row.setdefault("ttft_first_token_ms", now)
                        row["reasoning_chunks"] += 1
                        row["reasoning_chars"] += len(rtxt)
                    if ctxt:
                        row.setdefault("ttft_first_token_ms", now)
                        row.setdefault("ttft_content_ms", now)
                        row["content_chunks"] += 1
                        row["content_chars"] += len(ctxt)
    except (ValueError, requests.RequestException) as exc:
        row["error"] = f"{type(exc).__name__}: {exc}"
    row["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 3)
    ct = (row.get("usage") or {}).get("completion_tokens", 0)
    if ct and row["elapsed_ms"] > 0:
        row["tok_per_s"] = round(ct / (row["elapsed_ms"] / 1000.0), 2)
    return row


def summarize(rows):
    ok = [r for r in rows if r["done"] and "usage" in r]
    tot_out = sum(r["usage"]["completion_tokens"] for r in ok)
    tot_s = sum(r["elapsed_ms"] for r in ok) / 1000.0
    return {
        "n": len(rows),
        "ok": len(ok),
        "ttft_first_token_ms_p50": percentile([r["ttft_first_token_ms"] for r in ok if "ttft_first_token_ms" in r], 50),
        "ttft_content_ms_p50": percentile([r["ttft_content_ms"] for r in ok if "ttft_content_ms" in r], 50),
        "ttft_content_ms_p95": percentile([r["ttft_content_ms"] for r in ok if "ttft_content_ms" in r], 95),
        "e2e_ms_p50": percentile([r["elapsed_ms"] for r in ok], 50),
        "e2e_ms_p95": percentile([r["elapsed_ms"] for r in ok], 95),
        "avg_completion_tokens": round(tot_out / len(ok), 1) if ok else 0,
        "avg_reasoning_chars": round(sum(r["reasoning_chars"] for r in ok) / len(ok), 1) if ok else 0,
        "avg_content_chars": round(sum(r["content_chars"] for r in ok) / len(ok), 1) if ok else 0,
        "avg_tok_per_s": round(tot_out / tot_s, 2) if tot_s > 0 else 0,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default=str(OUTPUT))
    parser.add_argument("--max-tokens", type=int, default=1024)
    args = parser.parse_args()

    gpu_name = subprocess.check_output(
        ["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader"],
        text=True,
    ).strip()

    # Warmup one short chat request so template/KV paths are warm for both modes.
    run_one("warmup", "Say ok.", False, 16)

    results = {}
    for label, flag in (("thinking_off", False), ("thinking_on", True)):
        rows = [run_one(pid, text, flag, args.max_tokens) for pid, text in PROMPTS]
        results[label] = {"summary": summarize(rows), "rows": rows}

    report = {
        "model": "Mohammed-nabulsi/Qwen4-35B-A3B-AWQ-W4A16",
        "gpu": gpu_name,
        "vllm": "0.35.0rc1.dev877+g47ef7350b",
        "enforce_eager": False,
        "endpoint": "/v1/chat/completions",
        "max_tokens": args.max_tokens,
        "results": results,
    }
    out = Path(args.output)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v["summary"] for k, v in results.items()}, indent=2))


if __name__ == "__main__":
    main()
