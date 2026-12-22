"""REQUIRES_CLUSTER: E6 planned node drain and readmission under round-robin traffic."""
import argparse
import asyncio
import json
import time
from pathlib import Path

import httpx


async def drain(args, client, report):
    headers = {"Authorization": f"Bearer {args.api_key}", "X-Routing-Policy": "round-robin"}
    rows = report["rows"]
    metrics = report["metrics_ms"]
    start = time.perf_counter()

    async def backends():
        r = await client.get(args.gw_url + "/admin/backends", timeout=3)
        return {b["endpoint"]["node_id"]: b for b in r.raise_for_status().json()["backends"]}

    def eligible(b):
        return (b["healthy"] and b["ready"] and b["serving_mode"] == "online"
                and args.model in (b.get("served_models") or []))

    health = (await client.get(args.fault_agent_url + "/health")).raise_for_status().json()
    target = args.fault_node
    nodes = {name for name, b in (await backends()).items() if eligible(b)}
    if (target not in nodes or len(nodes) < 2 or health["node_id"] != target or not health["ready"]
            or health["serving_mode"] != "online" or args.model not in (health.get("served_models") or [])):
        raise RuntimeError("Check agent identity, readiness and model on both nodes")
    report["initial_healthy_nodes"] = sorted(nodes)

    async def send(phase):
        idx = len(rows)
        body = {"model": args.model, "messages": [{"role": "user", "content": f"[E6-{idx}] Reply with OK."}],
                "max_tokens": 12, "temperature": 0, "chat_template_kwargs": {"enable_thinking": False}}
        t0 = time.perf_counter()
        row = dict(idx=idx, phase=phase, sent_rel_s=t0 - start, ok=False)
        rows.append(row)
        try:
            r = await client.post(args.gw_url + "/v1/chat/completions", headers=headers, json=body)
            row.update(status=r.status_code, node=r.headers.get("X-Selected-Node"),
                       request_id=r.headers.get("X-Request-ID"))
            data = r.raise_for_status().json()
            row.update(usage=data.get("usage"), ok=bool(data.get("choices")) and row["node"] in nodes)
        except (httpx.HTTPError, ValueError) as exc:
            row["error"] = type(exc).__name__
        row["latency_ms"] = round((time.perf_counter() - t0) * 1000, 2)
        return row

    async def set_mode(mode):
        resp = await client.post(args.fault_agent_url + "/admin/backend_state", json={"serving_mode": mode}, timeout=5)
        state = resp.raise_for_status().json()
        if state["serving_mode"] != mode or state["node_id"] != target:
            raise RuntimeError("Agent did not confirm the requested serving state")

    async def observe(mode):
        while True:
            node = (await backends())[target]
            if node["serving_mode"] == mode and eligible(node) == (mode == "online"):
                return time.perf_counter()
            await asyncio.sleep(0.1)

    baseline = [await send("baseline") for _ in range(max(6, len(nodes)))]
    if not all(r["ok"] for r in baseline) or {r["node"] for r in baseline} != nodes:
        raise RuntimeError("Baseline did not reach all candidates")

    injected = time.perf_counter()
    try:
        await set_mode("offline")
        watcher = asyncio.create_task(asyncio.wait_for(observe("offline"), 15))
        try:
            while not watcher.done():
                await send("transition")
                await asyncio.sleep(0.1)
            detected = await watcher
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
        metrics["fault_detection_ms"] = (detected - injected) * 1000
        for _ in range(8):
            row = await send("drained")
            if row["ok"] and row["node"] != target:
                now = time.perf_counter()
                metrics.setdefault("first_failover_success_ms", (now - injected) * 1000)
                metrics.setdefault("detection_to_success_ms", (now - detected) * 1000)
            await asyncio.sleep(0.4)
    finally:
        recovery = time.perf_counter()
        await set_mode(health["serving_mode"])
        admitted = await asyncio.wait_for(observe("online"), 15)
        metrics["recovery_readmit_ms"] = (admitted - recovery) * 1000
        report["restored"] = True

    post = [await send("recovered") for _ in range(max(6, len(nodes)))]
    during = [r for r in rows if r["phase"] == "drained"]
    report["counts"] = dict(total_requests=len(rows), total_200=sum(r.get("status") == 200 for r in rows),
                            transition_errors=sum(not r["ok"] for r in rows if r["phase"] == "transition"),
                            during_fault_errors=sum(not r["ok"] for r in during),
                            during_fault_on_fault_node=sum(r.get("node") == target for r in during),
                            post_recovery_on_fault_node=sum(r["ok"] and r["node"] == target for r in post))
    if (not all(r["ok"] and r["node"] != target for r in during)
            or not any(r["ok"] and r["node"] == target for r in post)):
        raise RuntimeError("Failed to verify drain or return traffic")


async def run_failover(args):
    report = dict(model=args.model, fault_node=args.fault_node, injection="planned_drain",
                  rows=[], metrics_ms={}, valid=False, restored=False)
    try:
        async with httpx.AsyncClient(timeout=60) as client:
            await drain(args, client, report)
        report["valid"] = True
    except Exception as exc:
        report["error"] = type(exc).__name__
        raise
    finally:
        Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report["metrics_ms"]))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--gw-url", required=True)
    parser.add_argument("--fault-agent-url", required=True)
    parser.add_argument("--fault-node", default="moark-c500-real")
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--model", default="Qwen3.8-27B")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    asyncio.run(run_failover(args))


if __name__ == "__main__":
    main()
