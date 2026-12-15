"""Paired thinking budget sweep. Only the live run requires a GPU (REQUIRES_CLUSTER)."""
import argparse
import hashlib
import json
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

BENCHMARK_DIR = Path(__file__).resolve().parents[2]
DATA = BENCHMARK_DIR / "gsm8k_50_seed42.jsonl"
CASES = ((4096, True), (8192, True), (2048, True), (2048, False))


def dataset():
    raw = DATA.read_bytes().replace(b"\r\n", b"\n")
    items = [json.loads(line) for line in raw.splitlines() if line.strip()]
    if len(items) != 50 or len({r["sample_id"] for r in items}) != 50:
        raise ValueError("Expected 50 distinct GSM8K questions")
    return items, hashlib.sha256(raw).hexdigest()


def summarize(report):
    items, digest = dataset()
    if report["dataset_sha256"] != digest:
        raise ValueError("Dataset changed")
    truth = {r["sample_id"]: r["ground_truth"] for r in items}
    groups = {case: {} for case in CASES}
    lengths = {}
    for r in report["rows"]:
        key, limit = r["sample_id"], r["limit"]
        case = (limit, r["thinking"])
        usage = r["usage"]
        prompt, output = usage["prompt_tokens"], usage["completion_tokens"]
        if (key not in truth or case not in groups or key in groups[case] or not r["done"]
                or r.get("error") or r["status"] != 200 or r["finish"] not in ("stop", "length")
                or prompt <= 0 or not 0 < output <= limit or prompt + output != usage["total_tokens"]
                or lengths.setdefault((key, r["thinking"]), prompt) != prompt or (r["finish"] == "length" and output != limit)):
            raise ValueError(f"Inconsistent row {key} at {limit}")
        match = re.fullmatch(r"FINAL:\s*(-?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)", r["last_line"])
        correct = bool(match and r["finish"] == "stop" and any(
            abs(float(match[1].replace(",", "")) - float(str(g).replace(",", ""))) <= 1e-4 for g in truth[key]))
        groups[case][key] = (r["finish"], correct)
    summary = {}
    for case in sorted(groups):
        limit, thinking = case
        group = groups[case]
        if group.keys() != truth.keys():
            raise ValueError(f"Incomplete group {limit}")
        summary[f"{limit}_{'on' if thinking else 'off'}"] = dict(
            correct=sum(ok for _, ok in group.values()),
            truncated=sum(reason == "length" for reason, _ in group.values()),
            stopped_incorrect=sum(reason == "stop" and not ok for reason, ok in group.values()),
            recovered_from_2048=sum(ok and groups[2048, True][k][0] == "length" for k, (_, ok) in group.items()),
            lost_from_2048=sum(not ok and groups[2048, True][k][1] for k, (_, ok) in group.items()))
    return summary


def run(model, output):
    for p in (str(BENCHMARK_DIR), str(Path(__file__).resolve().parent)):
        if p not in sys.path:
            sys.path.insert(0, p)
    from engine_metadata import runtime
    from run_qwen4_thinking_gsm8k import BASE, eval_one

    items, digest = dataset()
    report = dict(**runtime(BASE, model), dataset_sha256=digest, concurrency=8, temperature=0, rows=[])
    if output.exists():
        raise FileExistsError(output)
    for limit, thinking in CASES:
        with ThreadPoolExecutor(8) as pool:
            for row in pool.map(lambda item: eval_one(item, thinking, model, limit), items):
                report["rows"].append(dict(row, limit=limit, thinking=thinking))
                tmp = output.with_suffix(".part")
                tmp.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")
                tmp.replace(output)
    report["summary"] = summarize(report)
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")
    return report["summary"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", default="gemma-4-26B-A4B-it")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.model, args.output), indent=2))
