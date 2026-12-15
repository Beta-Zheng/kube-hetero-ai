"""REQUIRES_CLUSTER: paired GSM8K-50 accuracy + latency comparison for thinking_on vs thinking_off."""
import argparse
import json
import math
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from engine_metadata import runtime

BASE = "http://127.0.0.1:18003"


def percentile(values, p):
    if not values:
        return None
    s = sorted(values)
    return round(s[math.ceil(p * len(s) / 100) - 1], 3)


def parse_number(text):
    if not text:
        return None
    m = re.findall(r"FINAL:\s*([^\n]+)", text, flags=re.IGNORECASE)
    target = m[-1] if m else text.splitlines()[-1]
    target = target.replace(",", "").replace("$", "").strip()
    nums = re.findall(r"-?\d+(?:\.\d+)?", target)
    return float(nums[-1]) if nums else None


def is_correct(pred_text, ground_truth):
    pred = parse_number(pred_text)
    if pred is None:
        return False
    gts = ground_truth if isinstance(ground_truth, list) else [ground_truth]
    for g in gts:
        gnum = parse_number(str(g))
        if gnum is not None and abs(pred - gnum) <= 1e-4:
            return True
    return False


def eval_one(item, enable_thinking, model, max_tokens):
    prompt = (
        item["question"].strip()
        + "\n\nPut the final numeric answer on the last line in the exact format: FINAL: <number>"
    )
    body = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0,
        "stream": True,
        "stream_options": {"include_usage": True},
        "chat_template_kwargs": {"enable_thinking": enable_thinking},
    }
    row = {
        "sample_id": item["sample_id"],
        "ground_truth": item["ground_truth"],
        "enable_thinking": enable_thinking,
        "done": False,
        "reasoning_chars": 0,
        "content_chars": 0,
    }
    content_parts = []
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
                    if ch.get("finish_reason"):
                        row["finish"] = ch["finish_reason"]
                    d = ch.get("delta") or {}
                    rtxt = d.get("reasoning") or d.get("reasoning_content") or ""
                    ctxt = d.get("content") or ""
                    now = round((time.perf_counter() - t0) * 1000, 3)
                    if rtxt:
                        row.setdefault("ttft_first_token_ms", now)
                        row["reasoning_chars"] += len(rtxt)
                    if ctxt:
                        row.setdefault("ttft_first_token_ms", now)
                        row.setdefault("ttft_content_ms", now)
                        row["content_chars"] += len(ctxt)
                        content_parts.append(ctxt)
    except (ValueError, requests.RequestException) as exc:
        row["error"] = f"{type(exc).__name__}: {exc}"
    row["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 3)
    full_content = "".join(content_parts)
    row["last_line"] = full_content.strip().splitlines()[-1][:256] if full_content.strip() else ""
    row["pred_final"] = parse_number(full_content)
    row["correct"] = bool(row["done"] and row.get("finish") == "stop" and is_correct(row["last_line"], item["ground_truth"]))
    return row


def summarize(rows):
    ok = [r for r in rows if r["done"] and "usage" in r]
    correct = sum(1 for r in rows if r["correct"])
    tot_out = sum(r["usage"]["completion_tokens"] for r in ok)
    return {
        "n": len(rows),
        "truncated": sum(r.get("finish") == "length" for r in rows),
        "ok": len(ok),
        "correct": correct,
        "accuracy_pct": round(100.0 * correct / len(rows), 2) if rows else 0.0,
        "ttft_first_token_ms_p50": percentile([r["ttft_first_token_ms"] for r in ok if "ttft_first_token_ms" in r], 50),
        "ttft_content_ms_p50": percentile([r["ttft_content_ms"] for r in ok if "ttft_content_ms" in r], 50),
        "ttft_content_ms_p95": percentile([r["ttft_content_ms"] for r in ok if "ttft_content_ms" in r], 95),
        "e2e_ms_p50": percentile([r["elapsed_ms"] for r in ok], 50),
        "avg_completion_tokens": round(tot_out / len(ok), 1) if ok else 0.0,
        "avg_reasoning_chars": round(sum(r["reasoning_chars"] for r in ok) / len(ok), 1) if ok else 0.0,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--model", default="awq")
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--max-tokens", type=int, default=2048)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    items = [json.loads(line) for line in Path(args.dataset).read_text(encoding="utf-8").splitlines() if line.strip()]
    metadata = runtime(BASE, args.model)

    results = {}
    for label, flag in (("thinking_off", False), ("thinking_on", True)):
        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            rows = list(pool.map(lambda it: eval_one(it, flag, args.model, args.max_tokens), items))
        wall = round(time.perf_counter() - t0, 2)
        results[label] = {"wall_s": wall, "summary": summarize(rows), "rows": rows}

    off_by_id = {r["sample_id"]: r["correct"] for r in results["thinking_off"]["rows"]}
    on_by_id = {r["sample_id"]: r["correct"] for r in results["thinking_on"]["rows"]}
    paired = {
        "both_correct": sum(1 for k in off_by_id if off_by_id[k] and on_by_id[k]),
        "on_only": sum(1 for k in off_by_id if (not off_by_id[k]) and on_by_id[k]),
        "off_only": sum(1 for k in off_by_id if off_by_id[k] and (not on_by_id[k])),
        "both_wrong": sum(1 for k in off_by_id if (not off_by_id[k]) and (not on_by_id[k])),
    }

    report = {
        **metadata,
        "concurrency": args.concurrency,
        "max_tokens": args.max_tokens,
        "paired": paired,
        "results": results,
    }
    Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print("PAIRED:", json.dumps(paired))
    print("OFF:", json.dumps(results["thinking_off"]["summary"]))
    print("ON:", json.dumps(results["thinking_on"]["summary"]))


if __name__ == "__main__":
    main()
