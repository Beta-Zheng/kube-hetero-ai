"""Replay one routing policy on an isolated gateway with a fresh prefix cache."""
import argparse
import asyncio
import json
import math
import os
import subprocess
import sys
from datetime import datetime, timezone
import time
from pathlib import Path

import httpx


def candidates(backends, model):
    nodes = {}
    for b in backends:
        ep = b["endpoint"]
        if not b["healthy"] or b["serving_mode"] != "online" or not b["ready"]:
            continue
        if model not in (b.get("served_models") or []):
            continue
        spec = (b.get("model_deployments") or {}).get(model)
        if spec and 0 < b["vram_total_gb"] < spec["required_vram_gb"]:
            continue
        nodes[ep["node_id"]] = {"gpu": ep["gpu_model"], "deployment": spec}
    if len(nodes) < 2:
        raise ValueError("REQUIRES_CLUSTER: need two ready nodes serving the requested model")
    return nodes


FACTORS = ("rtt", "queue", "kv", "price", "prefix", "local")


def trace_for(args):
    # Each ten arrivals contain seven short and three long requests.
    if args.short_repeats is None:
        return [("fixed", i % args.prefixes) for i in range(args.requests)]
    counts = {"short": 0, "long": 0}
    trace = []
    for i in range(args.requests):
        kind = "long" if i % 10 in (2, 5, 9) else "short"
        trace.append((kind, counts[kind] % args.prefixes))
        counts[kind] += 1
    return trace


def payload(args, prefix, kind="fixed"):
    # Keep the first message identical for each repeated document.
    repeats = args.short_repeats if kind == "short" else args.repeats
    text = f"Document {prefix:04d}. " + "The scheduler assigns each task to a GPU. " * repeats
    return {
        "model": args.model, "temperature": 0, "stream": True,
        "messages": [{"role": "system", "content": text},
                     {"role": "user", "content": "List the numbers from 1 to 1000."}],
        "max_tokens": args.tokens, "min_tokens": args.tokens, "ignore_eos": True,
        "stream_options": {"include_usage": True},
    }


async def request(client, body, prefix, policy):
    start = time.perf_counter()
    row = {"prefix": prefix, "error": "missing_done", "cached_tokens": None}
    usage = None
    try:
        async with client.stream("POST", "/v1/chat/completions", json=body,
                                 headers={"X-Routing-Policy": policy}) as response:
            row.update(status=response.status_code, request_id=response.headers.get("X-Request-ID"),
                       node=response.headers.get("X-Selected-Node"))
            if response.status_code != 200:
                return dict(row, error="http")
            if not row["node"] or response.headers.get("X-Routing-Policy") != policy:
                return dict(row, error="routing_headers")
            row["route_score"] = response.headers.get("X-Route-Score")
            if "X-Route-Candidates" in response.headers:
                row["candidates"] = json.loads(response.headers["X-Route-Candidates"])
            async for line in response.aiter_lines():
                if not line.startswith("data:"):
                    continue
                raw = line[5:].strip()
                if raw == "[DONE]":
                    if not usage or "ttft_ms" not in row:
                        return dict(row, error="missing_usage_or_delta")
                    prompt, output = usage.get("prompt_tokens"), usage.get("completion_tokens")
                    if type(prompt) is not int or prompt < 0 or type(output) is not int or output < 0:
                        return dict(row, error="invalid_usage")
                    cached = (usage.get("prompt_tokens_details") or {}).get("cached_tokens")
                    if type(cached) is int and 0 <= cached <= prompt:
                        row["cached_tokens"] = cached
                    row.update(prompt_tokens=prompt, output_tokens=output, error=None)
                    return row
                event = json.loads(raw)
                if event.get("error"):
                    return dict(row, error="upstream")
                current = event.get("usage")
                for choice in event.get("choices") or []:
                    d = choice.get("delta") or {}
                    if any(d.get(k) for k in ("content", "reasoning", "reasoning_content", "tool_calls")):
                        usage = None
                        if "ttft_ms" not in row:
                            row["ttft_ms"] = (time.perf_counter() - start) * 1000
                if current:
                    usage = current
    except (httpx.HTTPError, ValueError, TypeError, AttributeError) as exc:
        row["error"] = type(exc).__name__
    return row


def summarize(rows, elapsed, hourly):
    success = [r for r in rows if not r["error"]]
    previous = {}
    repeats = same = 0
    for r in sorted(success, key=lambda row: row["sent_ms"]):
        prefix = r["prefix"]
        if prefix in previous:
            repeats += 1
            same += previous[prefix] == r["node"]
        previous[prefix] = r["node"]
    samples = sorted(r["ttft_ms"] for r in success)
    output = sum(r["output_tokens"] for r in success)
    cached = [r["cached_tokens"] for r in success if r["cached_tokens"] is not None]
    return {
        "requests": len(rows), "success": len(success), "failure_rate": 1 - len(success) / len(rows),
        "ttft_ms": {f"p{p}": samples[math.ceil(p * len(samples) / 100) - 1] if samples else None
                    for p in (50, 95, 99)},
        "elapsed_s": elapsed, "output_tokens_per_s": output / elapsed,
        "usd_per_million_output_tokens": hourly * elapsed / 3600 * 1e6 / output if output and hourly is not None else None,
        "repeated_prefixes": repeats, "same_node": same,
        "cache_samples": len(cached), "requests_with_cached_tokens": sum(n > 0 for n in cached) if cached else None,
        "reported_cached_tokens": sum(cached) if cached else None,
    }


def complete_trace(row, nodes, policy):
    scores = row.get("candidates")
    if not isinstance(scores, list) or len(scores) != len(nodes):
        return False
    try:
        if {s["node"] for s in scores} != set(nodes):
            return False
        for s in scores:
            total = (sum(s[k] for k in ("rtt", "queue", "prefill", "kv", "price")) - s["prefix_discount"]
                     if policy == "auto" else s["running"] + s["waiting"] if policy == "least-conn" else 0)
            if not math.isfinite(total) or not math.isclose(total, s["total"], abs_tol=1e-8):
                return False
        selected = next(s for s in scores if s["node"] == row["node"])
        return abs(float(row["route_score"]) - selected["total"]) <= 0.005001
    except (KeyError, StopIteration, ValueError, TypeError):
        return False


def measured_trace(row, nodes, policy):
    if not complete_trace(row, nodes, policy):
        return False
    return all(s.get("real_gpu") is True and s.get("kv_observed") is True
               and s.get("metrics_valid", True) is True
               and s.get("load_observed", True) is True
               and s.get("rtt_source") in ("tcp_info", "http_health")
               and isinstance(s.get("kv_usage"), (int, float)) and 0 <= s["kv_usage"] <= 1
               for s in row["candidates"])


async def run(args):
    started = datetime.now(timezone.utc).isoformat()
    snapshots = []
    try:
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=Path(__file__).parent,
                                           text=True, timeout=3).strip()
    except (OSError, subprocess.SubprocessError):
        revision = None
    async with httpx.AsyncClient(base_url=args.url, timeout=120,
                                 headers={"Authorization": "Bearer " + os.environ["BENCH_KEY"]}) as client:
        async def snapshot():
            response = await client.get("/admin/backends")
            response.raise_for_status()
            data = response.json()
            if data.get("omitted_factor", "") != args.omit:
                raise ValueError("gateway omitted_factor differs from --omit")
            snapshots.append([{**b, "endpoint": {k: v for k, v in b["endpoint"].items() if k != "url"}}
                              for b in data["backends"]])
            return candidates(data["backends"], args.model)

        nodes = await snapshot()
        trace = trace_for(args)
        bodies = {key: payload(args, key[1], key[0]) for key in dict.fromkeys(trace)}
        if args.cache == "warm":
            for i, body in bodies.items():
                warm = await request(client, body, i, args.policy)
                if warm["error"] or warm["output_tokens"] != args.tokens:
                    raise RuntimeError(f"warmup failed at prefix {i}")
        limit = asyncio.Semaphore(args.concurrency)
        start = time.perf_counter()

        async def send(i):
            due = i / args.rate
            await asyncio.sleep(max(0, start + due - time.perf_counter()))
            async with limit:
                sent = time.perf_counter() - start
                kind, prefix = trace[i]
                row = await request(client, bodies[trace[i]], f"{kind}-{prefix}", args.policy)
                row["kind"] = kind
                row.update(index=i, due_ms=due * 1000, sent_ms=sent * 1000)
                return row

        rows = await asyncio.gather(*(send(i) for i in range(args.requests)))
        elapsed = time.perf_counter() - start
        summary = summarize(rows, elapsed, args.hourly)
        if args.short_repeats is not None:
            summary["by_length"] = {}
            for kind in ("short", "long"):
                subset = [r for r in rows if r["kind"] == kind]
                stats = summarize(subset, elapsed, args.hourly)
                # Both classes share one pool, so the full hourly cost cannot be assigned to each.
                del stats["usd_per_million_output_tokens"]
                summary["by_length"][kind] = stats
        try:
            stable = nodes == await snapshot()
        except (httpx.HTTPError, ValueError, KeyError):
            stable = False
        traces = sum(complete_trace(r, nodes, args.policy) for r in rows)
        summary["verified_traces"] = traces
        measured = sum(measured_trace(r, nodes, args.policy) for r in rows)
        summary["measured_traces"] = measured
        valid = (stable and (not getattr(args, "require_telemetry", False) or measured == len(rows))
                 and (not args.require_trace or traces == len(rows)) and
                 all(not r["error"] and r["node"] in nodes and r["output_tokens"] == args.tokens for r in rows))
        settings = {k: v for k, v in vars(args).items() if k not in ("url", "out")}
        return dict(started_at=started, benchmark_revision=revision, snapshots=snapshots,
                    settings=settings, nodes=nodes, stable_nodes=stable, checks_passed=valid, summary=summary, rows=rows)


def factor_value(score, factor):
    if factor == "local":
        observed = score.get("observed_running")
        local = score.get("local_inflight")
        effective = score.get("running")
        if not all(type(n) is int and n >= 0 for n in (observed, local, effective)):
            raise ValueError("missing local load trace")
        if effective not in (observed, max(observed, local)):
            raise ValueError("invalid local load estimate")
        return effective - observed
    return score.get("prefix_discount" if factor == "prefix" else factor)


def compare(reports):
    summary = {}
    baseline = None
    rtt_sources = set()
    for report in reports:
        settings = report["settings"].copy()
        policy = settings.pop("policy")
        omitted = settings.pop("omit", "")
        if omitted:
            if policy != "auto" or omitted not in FACTORS:
                raise ValueError("invalid ablation")
            policy += "-" + omitted
        if policy in summary:
            raise ValueError("duplicate policy")
        rows = report["rows"]
        if not report["checks_passed"] or len(rows) != settings["requests"]:
            raise ValueError(f"incomplete run: {policy}")
        if settings.get("require_telemetry"):
            if not all(measured_trace(r, report["nodes"], report["settings"]["policy"]) for r in rows):
                raise ValueError(f"missing device or KV samples: {policy}")
            rtt_sources.update(s["rtt_source"] for r in rows for s in r["candidates"])
            if len(rtt_sources) > 1:
                raise ValueError("mixed RTT sources in measured runs")
            if omitted and any(factor_value(s, omitted) != 0 for r in rows for s in r["candidates"]):
                raise ValueError(f"factor still active: {omitted}")
        trace = [(r["index"], r["due_ms"], r["prefix"], r["prompt_tokens"], r["output_tokens"])
                 for r in rows]
        signature = (settings, report["nodes"], trace)
        if baseline is not None and baseline != signature:
            raise ValueError("settings, backends or token counts differ")
        baseline = signature
        summary[policy] = report["summary"]
    if set(summary) != {"auto", "round-robin", "least-conn"} and not (
            "auto" in summary and len(summary) > 1 and set(summary) <= {"auto", *("auto-" + f for f in FACTORS)}
    ):
        raise ValueError("need three policies or auto with at least one ablation")
    if settings.get("require_telemetry") and "round-robin" not in summary:
        control = next(r for r in reports if not r["settings"].get("omit"))
        for factor in FACTORS:
            if "auto-" + factor not in summary:
                continue
            if not any(factor_value(s, factor) > 0 for row in control["rows"] for s in row["candidates"]):
                raise ValueError(f"{factor} never active in baseline; change the workload")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    if sys.argv[1:2] == ["compare"]:
        parser.add_argument("command", choices=["compare"])
        parser.add_argument("reports", type=Path, nargs="+")
        reports = [json.loads(p.read_text(encoding="utf-8")) for p in parser.parse_args().reports]
        print(json.dumps({"summary": compare(reports), "runs": reports}, indent=2))
        return
    parser.add_argument("--url", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--require-telemetry", action="store_true", help="require real GPU and KV samples on every candidate")
    parser.add_argument("--require-trace", action="store_true")
    parser.add_argument("--engine", required=True)
    parser.add_argument("--policy", required=True, choices=("auto", "round-robin", "least-conn"))
    parser.add_argument("--cache", required=True, choices=("cold", "warm"))
    parser.add_argument("--hourly", type=float, help="USD/hour for all allocated nodes")
    parser.add_argument("--requests", type=int, default=32)
    parser.add_argument("--prefixes", type=int, default=4)
    parser.add_argument("--repeats", type=int, default=128)
    parser.add_argument("--short-repeats", type=int, help="enable the 70/30 mixed trace")
    parser.add_argument("--omit", choices=FACTORS, default="", help="expected gateway ROUTING_OMIT_FACTOR")
    parser.add_argument("--tokens", type=int, default=64)
    parser.add_argument("--rate", type=float, default=4)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.omit and args.policy != "auto":
        parser.error("--omit requires auto")
    if args.short_repeats is not None and (
            not 0 < args.short_repeats < args.repeats or args.requests % 10 or args.requests * 3 < args.prefixes * 10):
        parser.error("mixed trace requires full groups of ten, enough long requests and shorter inputs")
    if args.out.exists() or args.requests <= args.prefixes:
        parser.error("use a new output file and more requests than prefixes")
    if any(not math.isfinite(x) or x <= 0 for x in (
            args.hourly if args.hourly is not None else 1, args.prefixes, args.repeats, args.tokens, args.rate, args.concurrency)):
        parser.error("all numeric parameters must be positive and finite")
    result = asyncio.run(run(args))
    with args.out.open("x", encoding="utf-8") as out:
        json.dump(result, out, indent=2)
        out.write("\n")
    if not result["checks_passed"]:
        raise SystemExit("incomplete or inconsistent run, inspect saved rows")


if __name__ == "__main__":
    main()
