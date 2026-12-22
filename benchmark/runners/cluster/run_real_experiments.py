"""Comprehensive real-hardware benchmark suite for MoArk MetaX C500 via KubeHetero-AI Gateway."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import secrets
import statistics
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx
import psycopg
import redis


BENCHMARK_DIR = Path(__file__).resolve().parents[2]


def _load_config_env() -> None:
    """Load optional repo-root config.env defaults without overriding explicit env vars."""
    env_file = BENCHMARK_DIR.parent / "config.env"
    if not env_file.is_file():
        return
    for raw in env_file.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_config_env()

GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://127.0.0.1:30080")
BASE_AGENT_URL = os.environ.get("BASE_AGENT_URL", "http://127.0.0.1:18001")
ELASTIC_AGENT_URL = os.environ.get("ELASTIC_AGENT_URL", "http://127.0.0.1:18002")
MOCK_C500_URL = os.environ.get("MOCK_C500_URL", "")
MOCK_A100_URL = os.environ.get("MOCK_A100_URL", "")
PG_DSN = os.environ.get("PG_DSN", "")
REDIS_HOST = os.environ.get("REDIS_HOST", "")
HOURLY_PRICE_USD = float(os.environ.get("HOURLY_PRICE_USD", "1.20"))

RESULTS_DIR = BENCHMARK_DIR / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)


def make_prompt(approx_tokens: int) -> str:
    unit = "Kubernetes heterogeneous GPU compute network scheduling with MetaX C500 and KV cache reuse. "
    target_chars = max(64, approx_tokens * 3)
    repeats = max(1, target_chars // len(unit))
    return (unit * repeats)[:target_chars] + "\nSummarize the key scheduling principles concisely."


def percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    if f == c:
        return s[f]
    return s[f] + (s[c] - s[f]) * (k - f)


def parse_agent_metrics(metrics_text: str) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for line in metrics_text.splitlines():
        if not line or line.startswith("#"):
            continue
        if line.startswith(("hetero_gpu_util_ratio{", "hetero_gpu_mem_used_bytes{", "hetero_gpu_mem_total_bytes{", "hetero_gpu_power_watts{")):
            name = line.split("{", 1)[0]
            try:
                out[name] = float(line.rsplit(" ", 1)[-1])
            except ValueError:
                pass
    return out


async def reset_tenant(client: httpx.AsyncClient, tenant_id: str, api_key: str, balance: int) -> None:
    r = await client.post(
        f"{GATEWAY_URL}/admin/tenants/{tenant_id}/quota",
        json={
            "api_key": api_key,
            "rpm_limit": 10000,
            "tpm_limit": 10000000,
            "balance_tokens": balance,
        },
    )
    r.raise_for_status()


async def stream_request(
    client: httpx.AsyncClient,
    base_url: str,
    api_key: Optional[str],
    model: str,
    prompt_text: str,
    max_tokens: int,
    disconnect_after_chunks: Optional[int] = None,
    sla: str = "realtime",
    policy: str = "auto",
) -> Dict[str, Any]:
    t_start = time.perf_counter()
    ttft_ms = 0.0
    comp_chunks = 0
    prompt_tokens = 0
    completion_tokens = 0
    selected_node = ""
    req_id = ""
    disconnected = False

    headers = {"X-SLA": sla, "X-Routing-Policy": policy}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": "You are a concise cloud-native systems assistant."},
            {"role": "user", "content": prompt_text},
        ],
        "max_tokens": max_tokens,
        "temperature": 0.2,
        "stream": True,
    }

    async with client.stream("POST", f"{base_url}/v1/chat/completions", headers=headers, json=payload) as resp:
        if resp.status_code == 429:
            return {"status_code": 429, "selected_node": "", "req_id": resp.headers.get("X-Request-ID", "")}
        resp.raise_for_status()
        selected_node = resp.headers.get("X-Selected-Node", "")
        req_id = resp.headers.get("X-Request-ID", "")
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
                if delta.get("content"):
                    if ttft_ms == 0.0:
                        ttft_ms = (time.perf_counter() - t_start) * 1000.0
                    comp_chunks += 1
                    if disconnect_after_chunks is not None and comp_chunks >= disconnect_after_chunks:
                        disconnected = True
                        break
            if data.get("usage"):
                prompt_tokens = int(data["usage"].get("prompt_tokens", 0))
                completion_tokens = int(data["usage"].get("completion_tokens", 0))

    total_ms = (time.perf_counter() - t_start) * 1000.0
    if completion_tokens == 0:
        completion_tokens = comp_chunks
    tpot_ms = (total_ms - ttft_ms) / max(1, completion_tokens - 1) if completion_tokens > 1 else 0.0
    return {
        "status_code": 200,
        "request_id": req_id,
        "selected_node": selected_node,
        "ttft_ms": ttft_ms,
        "total_ms": total_ms,
        "tpot_ms": tpot_ms,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "disconnected": disconnected,
    }


async def run_profile_case(
    client: httpx.AsyncClient,
    api_key: str,
    model: str,
    prompt_target: int,
    concurrency: int,
    num_requests: int,
    max_tokens: int = 64,
) -> Dict[str, Any]:
    prompt_text = make_prompt(prompt_target)
    sem = asyncio.Semaphore(concurrency)

    async def worker() -> Dict[str, Any]:
        async with sem:
            return await stream_request(client, GATEWAY_URL, api_key, model, prompt_text, max_tokens)

    t0 = time.perf_counter()
    snap_holder: Dict[str, Any] = {}

    async def sample_midrun() -> None:
        await asyncio.sleep(min(1.5, max(0.3, num_requests * 0.1)))
        try:
            snap_holder.update(parse_agent_metrics((await client.get(f"{BASE_AGENT_URL}/metrics")).text))
        except Exception:
            pass

    sampler = asyncio.create_task(sample_midrun())
    results = await asyncio.gather(*(worker() for _ in range(num_requests)))
    await sampler
    wall_s = time.perf_counter() - t0

    ttfts = [r["ttft_ms"] for r in results]
    tpots = [r["tpot_ms"] for r in results if r["tpot_ms"] > 0]
    total_comp = sum(r["completion_tokens"] for r in results)
    total_prompt = sum(r["prompt_tokens"] for r in results)
    out_tps = total_comp / wall_s
    total_tps = (total_comp + total_prompt) / wall_s
    cost_per_1m_out = (HOURLY_PRICE_USD / 3600.0) / max(1e-6, out_tps) * 1_000_000.0
    cost_per_1m_total = (HOURLY_PRICE_USD / 3600.0) / max(1e-6, total_tps) * 1_000_000.0

    return {
        "prompt_target": prompt_target,
        "avg_prompt_tokens": round(statistics.mean(r["prompt_tokens"] for r in results), 1),
        "concurrency": concurrency,
        "num_requests": num_requests,
        "wall_seconds": round(wall_s, 3),
        "ttft_p50_ms": round(percentile(ttfts, 50), 2),
        "ttft_p99_ms": round(percentile(ttfts, 99), 2),
        "tpot_p50_ms": round(percentile(tpots, 50), 2) if tpots else 0.0,
        "output_throughput_tps": round(out_tps, 2),
        "total_throughput_tps": round(total_tps, 2),
        "cost_per_1m_output_usd": round(cost_per_1m_out, 4),
        "cost_per_1m_total_usd": round(cost_per_1m_total, 4),
        "selected_nodes": sorted({r["selected_node"] for r in results}),
        "midrun_gpu_snapshot": snap_holder,
    }


async def run_exp1(model: str, cases: List[Tuple[int, int, int]], out_name: str) -> None:
    tenant_id = os.getenv("BENCH_TENANT_ID", "tenant-real-exp1")
    api_key = os.getenv("BENCH_API_KEY") or f"sk-real-exp1-{secrets.token_hex(8)}"
    async with httpx.AsyncClient(timeout=180.0) as client:
        await reset_tenant(client, tenant_id, api_key, 20000000)
        warm = await stream_request(client, GATEWAY_URL, api_key, model, make_prompt(128), 32)
        print(f"[Warmup] model={model} node={warm['selected_node']} ttft={warm['ttft_ms']:.1f}ms")

        summaries = []
        for p_len, conc, n_req in cases:
            res = await run_profile_case(client, api_key, model, p_len, conc, n_req)
            summaries.append(res)
            print(
                f"[Exp1 p={p_len} c={conc}] avg_p={res['avg_prompt_tokens']} "
                f"TTFT_P50={res['ttft_p50_ms']}ms TTFT_P99={res['ttft_p99_ms']}ms "
                f"TPOT_P50={res['tpot_p50_ms']}ms OutTPS={res['output_throughput_tps']} tok/s "
                f"Cost/1M_Out=${res['cost_per_1m_output_usd']} nodes={res['selected_nodes']}"
            )

        snap = parse_agent_metrics((await client.get(f"{BASE_AGENT_URL}/metrics")).text)
        health = (await client.get(f"{BASE_AGENT_URL}/health")).json()

    await asyncio.sleep(1.0)
    pg_summary = {}
    if PG_DSN:
        with psycopg.connect(PG_DSN) as conn:
            row = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0), COALESCE(SUM(cost_usd),0)::float8 FROM usage_records WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()
            if row:
                pg_summary = {"records": row[0], "prompt_tokens": row[1], "completion_tokens": row[2], "finops_billed_usd": round(row[3], 6)}

    out_path = RESULTS_DIR / out_name
    out_path.write_text(
        json.dumps({"model": model, "agent_health": health, "hardware_snapshot": snap, "cases": summaries, "finops_ledger": pg_summary}, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    print(f"Saved {out_path}")


async def run_exp4() -> None:
    print("\n=== Real C500 Experiment 4: Zero-Oversell & Real vLLM SSE Disconnect ===")
    async with httpx.AsyncClient(timeout=180.0) as client:
        # Part A: 50-concurrency tight quota race
        t_race, k_race, init_bal = "tenant-real-oversell", "sk-real-oversell", 1500
        await reset_tenant(client, t_race, k_race, init_bal)
        p_short = make_prompt(48)

        async def race_one(i: int) -> int:
            resp = await client.post(
                f"{GATEWAY_URL}/v1/chat/completions",
                headers={"Authorization": f"Bearer {k_race}"},
                json={"model": "Qwen3.5-9B", "messages": [{"role": "user", "content": f"#{i} {p_short[:60]}"}], "max_tokens": 32, "stream": False},
            )
            return resp.status_code

        statuses = await asyncio.gather(*(race_one(i) for i in range(50)))
        ok_cnt = sum(1 for s in statuses if s == 200)
        rej_cnt = sum(1 for s in statuses if s == 429)
        print(f"50-concurrency race: 200 OK={ok_cnt}, 429 Rejected={rej_cnt}")
        assert ok_cnt > 0 and rej_cnt > 0 and ok_cnt + rej_cnt == 50, statuses

        await asyncio.sleep(1.0)
        rdb = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
        acct = rdb.hgetall(f"quota:{t_race}:acct")
        r_bal, r_frz, r_used = int(acct["balance"]), int(acct["frozen"]), int(acct["used"])
        assert r_bal >= 0 and r_frz == 0 and r_bal + r_used == init_bal, acct
        with psycopg.connect(PG_DSN) as conn:
            pg_row = conn.execute(
                "SELECT balance_tokens, frozen_tokens, total_used_tokens FROM tenant_quotas WHERE tenant_id = %s",
                (t_race,),
            ).fetchone()
            assert pg_row == (r_bal, 0, r_used), (pg_row, acct)

        # Part B: Real vLLM SSE mid-stream disconnect (30% disconnect out of 10)
        t_disc, k_disc, disc_bal = "tenant-real-disconnect", "sk-real-disconnect", 20000
        await reset_tenant(client, t_disc, k_disc, disc_bal)
        p_stream = make_prompt(128)
        stream_records = []
        for idx in range(10):
            disc_at = 4 if idx in (1, 4, 7) else None
            rec = await stream_request(client, GATEWAY_URL, k_disc, "Qwen3.5-9B", p_stream, 48, disconnect_after_chunks=disc_at)
            stream_records.append(rec)

        await asyncio.sleep(1.2)
        with psycopg.connect(PG_DSN) as conn:
            req_ids = [r["request_id"] for r in stream_records]
            rows = conn.execute(
                "SELECT request_id, prompt_tokens, completion_tokens, total_tokens, disconnected FROM usage_records WHERE request_id = ANY(%s)",
                (req_ids,),
            ).fetchall()
            disc_bal_row = conn.execute(
                "SELECT balance_tokens, frozen_tokens, total_used_tokens FROM tenant_quotas WHERE tenant_id = %s",
                (t_disc,),
            ).fetchone()

        assert disc_bal_row is not None and disc_bal_row[1] == 0 and disc_bal_row[0] + disc_bal_row[2] == disc_bal, disc_bal_row
        disc_rows = [r for r in rows if r[4] is True]
        comp_rows = [r for r in rows if r[4] is False]
        assert len(disc_rows) == 3 and all(1 <= r[2] < 48 for r in disc_rows), disc_rows
        assert len(comp_rows) == 7, comp_rows
        print(f"Real vLLM SSE disconnect verified: {len(disc_rows)} aborted (tokens={[r[2] for r in disc_rows]}), {len(comp_rows)} completed, balance+used={disc_bal}")

    out_path = RESULTS_DIR / "real_c500_exp4_finops.json"
    out_path.write_text(
        json.dumps(
            {
                "race_50": {"ok_200": ok_cnt, "rejected_429": rej_cnt, "balance": r_bal, "used": r_used, "frozen": r_frz},
                "sse_disconnect": {
                    "aborted_count": len(disc_rows),
                    "aborted_completion_tokens": [r[2] for r in disc_rows],
                    "completed_count": len(comp_rows),
                    "tenant_balance": disc_bal_row[0],
                    "tenant_used": disc_bal_row[2],
                    "tenant_frozen": disc_bal_row[1],
                },
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"Saved {out_path}")


async def _run_timed_online_loop(
    client: httpx.AsyncClient,
    api_key: str,
    concurrency: int,
    duration_s: float,
    policy: str = "auto",
) -> List[Dict[str, Any]]:
    prompt_short = make_prompt(256)
    stop_at = time.monotonic() + duration_s
    results: List[Dict[str, Any]] = []
    lock = asyncio.Lock()

    async def worker() -> None:
        while time.monotonic() < stop_at:
            r = await stream_request(client, GATEWAY_URL, api_key, "Qwen3.5-9B", prompt_short, 48, sla="realtime", policy=policy)
            async with lock:
                results.append(r)

    await asyncio.gather(*(worker() for _ in range(concurrency)))
    return results


async def _run_timed_offline_loop(
    client: httpx.AsyncClient,
    target_url: str,
    api_key: Optional[str],
    concurrency: int,
    stop_event: asyncio.Event,
) -> List[Dict[str, Any]]:
    base_long = make_prompt(4096)
    results: List[Dict[str, Any]] = []
    lock = asyncio.Lock()

    async def worker(wid: int) -> None:
        step = 0
        while not stop_event.is_set():
            step += 1
            prompt_long = f"[BatchJob-{wid}-{step}-{time.monotonic_ns()}] " + base_long
            try:
                r = await stream_request(client, target_url, api_key, "Qwen3.5-9B", prompt_long, 128, sla="batch")
                async with lock:
                    results.append(r)
            except Exception:
                break

    await asyncio.gather(*(worker(i) for i in range(concurrency)))
    return results


async def run_exp3_baseline() -> None:
    print("\n=== Real C500 Experiment 3 Baseline: Mixed Online+Offline on One Backend ===")
    t_id, key = "tenant-real-exp3", "sk-real-exp3"
    async with httpx.AsyncClient(timeout=180.0) as client:
        await reset_tenant(client, t_id, key, 20000000)
        stop_off = asyncio.Event()
        off_task = asyncio.create_task(_run_timed_offline_loop(client, GATEWAY_URL, key, 4, stop_off))
        await asyncio.sleep(2.0)
        t0 = time.perf_counter()
        on_task = asyncio.create_task(_run_timed_online_loop(client, key, 4, 20.0))
        await asyncio.sleep(8.0)
        snap = parse_agent_metrics((await client.get(f"{BASE_AGENT_URL}/metrics")).text)
        on_res = await on_task
        wall = time.perf_counter() - t0
        stop_off.set()
        off_res = await off_task

    ttfts = [r["ttft_ms"] for r in on_res]
    on_tps = sum(r["completion_tokens"] for r in on_res) / wall
    off_tps = sum(r["completion_tokens"] for r in off_res) / max(1.0, wall)
    summary = {
        "online_requests": len(on_res),
        "online_ttft_p50_ms": round(percentile(ttfts, 50), 2),
        "online_ttft_p99_ms": round(percentile(ttfts, 99), 2),
        "online_output_tps": round(on_tps, 2),
        "offline_requests": len(off_res),
        "offline_output_tps": round(off_tps, 2),
        "hardware_snapshot": snap,
    }
    out_path = RESULTS_DIR / "real_c500_exp3_baseline.json"
    out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("[Exp3 Baseline]", summary)


async def run_exp3_treatment() -> None:
    print("\n=== Real C500 Experiment 3 Treatment: Dual-Backend Isolation & Peak Preemption ===")
    t_id, key = "tenant-real-exp3", "sk-real-exp3"
    async with httpx.AsyncClient(timeout=180.0) as client:
        await reset_tenant(client, t_id, key, 20000000)
        # Warm up the elastic backend directly
        await stream_request(client, ELASTIC_AGENT_URL, None, "Qwen3.5-9B", make_prompt(128), 16)

        # Phase A: Gateway traffic on the base backend, direct batch traffic on the elastic backend
        stop_off = asyncio.Event()
        off_task = asyncio.create_task(_run_timed_offline_loop(client, ELASTIC_AGENT_URL, None, 4, stop_off))
        await asyncio.sleep(2.0)
        t0 = time.perf_counter()
        on_iso_task = asyncio.create_task(_run_timed_online_loop(client, key, 4, 20.0))
        await asyncio.sleep(8.0)
        snap_iso = parse_agent_metrics((await client.get(f"{BASE_AGENT_URL}/metrics")).text)
        on_iso = await on_iso_task
        wall_iso = time.perf_counter() - t0
        stop_off.set()
        off_res = await off_task

        # Phase B: Batch has finished. Register the warm backend before increasing online concurrency.
        t_sw0 = time.perf_counter()
        reg = await client.post(
            f"{GATEWAY_URL}/admin/nodes/register",
            json={
                "node_id": "moark-c500-elastic-1",
                "url": ELASTIC_AGENT_URL,
                "vendor": "metax",
                "gpu_model": "MetaX-C500-64G",
                "region": "cn-east",
                "preemptible": True,
            },
        )
        reg.raise_for_status()
        # A gateway probe may hit either backend.
        probe = await stream_request(client, GATEWAY_URL, key, "Qwen3.5-9B", make_prompt(128), 16, policy="round-robin")
        switchover_ms = (time.perf_counter() - t_sw0) * 1000.0

        t1 = time.perf_counter()
        on_surge_task = asyncio.create_task(_run_timed_online_loop(client, key, 8, 20.0, policy="least-conn"))
        await asyncio.sleep(8.0)
        snap_surge = parse_agent_metrics((await client.get(f"{BASE_AGENT_URL}/metrics")).text)
        on_surge = await on_surge_task
        wall_surge = time.perf_counter() - t1

    baseline = json.loads((RESULTS_DIR / "real_c500_exp3_baseline.json").read_text(encoding="utf-8"))
    iso_ttfts = [r["ttft_ms"] for r in on_iso]
    surge_ttfts = [r["ttft_ms"] for r in on_surge]
    iso_p99 = round(percentile(iso_ttfts, 99), 2)
    base_p99 = baseline["online_ttft_p99_ms"]
    p99_drop_pct = round((base_p99 - iso_p99) / max(1e-6, base_p99) * 100.0, 2)

    report = {
        "baseline": baseline,
        "isolated_colocation": {
            "online_requests": len(on_iso),
            "online_ttft_p50_ms": round(percentile(iso_ttfts, 50), 2),
            "online_ttft_p99_ms": iso_p99,
            "online_ttft_p99_drop_pct": p99_drop_pct,
            "online_output_tps": round(sum(r["completion_tokens"] for r in on_iso) / wall_iso, 2),
            "offline_requests": len(off_res),
            "offline_output_tps": round(sum(r["completion_tokens"] for r in off_res) / wall_iso, 2),
            "hardware_snapshot": snap_iso,
        },
        "peak_preemption_dual_backend": {
            "switchover_ms": round(switchover_ms, 2),
            "probe_node": probe["selected_node"],
            "online_requests": len(on_surge),
            "online_ttft_p50_ms": round(percentile(surge_ttfts, 50), 2),
            "online_ttft_p99_ms": round(percentile(surge_ttfts, 99), 2),
            "online_output_tps": round(sum(r["completion_tokens"] for r in on_surge) / wall_surge, 2),
            "nodes_used": sorted({r["selected_node"] for r in on_surge}),
            "hardware_snapshot": snap_surge,
        },
    }
    out_path = RESULTS_DIR / "real_c500_exp3_colocation.json"
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print("[Exp3 Colocation Report]", json.dumps(report, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--exp", required=True, choices=["1", "4", "3-baseline", "3-treatment", "27b"])
    parser.add_argument("--model", default="Qwen3.8-27B-W8A8")
    args = parser.parse_args()

    if args.exp == "1":
        cases = [(256, 1, 6), (256, 4, 12), (256, 8, 16), (256, 16, 24), (2048, 1, 6), (2048, 4, 12), (2048, 8, 16), (6144, 1, 4), (6144, 4, 8)]
        asyncio.run(run_exp1("Qwen3.5-9B", cases, "real_c500_exp1.json"))
    elif args.exp == "4":
        asyncio.run(run_exp4())
    elif args.exp == "3-baseline":
        asyncio.run(run_exp3_baseline())
    elif args.exp == "3-treatment":
        asyncio.run(run_exp3_treatment())
    elif args.exp == "27b":
        cases = [(256, 1, 4), (256, 4, 8)]
        asyncio.run(run_exp1(args.model, cases, "real_c500_27b_w8a8.json"))


if __name__ == "__main__":
    main()
