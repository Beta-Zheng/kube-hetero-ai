"""REQUIRES_CLUSTER: E6 real cross-node failover and automatic recovery benchmark."""
import argparse
import asyncio
import json
import time
from pathlib import Path

import httpx


async def run_failover(args):
    headers = {"Authorization": f"Bearer {args.api_key}", "X-Routing-Policy": "round-robin"}
    rows = []
    t_start = time.perf_counter()
    fault_injected_at = None
    fault_detected_at = None
    first_failover_ok_at = None
    recovery_injected_at = None
    recovery_detected_at = None

    async with httpx.AsyncClient(timeout=60.0) as client:
        # Verify both nodes start healthy & ready
        be = (await client.get(args.gw_url + "/admin/backends")).json()["backends"]
        healthy_ids = sorted(b["endpoint"]["node_id"] for b in be if b["healthy"] and b["ready"])
        if args.fault_node not in healthy_ids or len(healthy_ids) < 2:
            raise RuntimeError(f"Need >=2 healthy nodes including {args.fault_node}, got {healthy_ids}")

        async def send_req(idx):
            t0 = time.perf_counter()
            rel_s = round(t0 - t_start, 3)
            body = {
                "model": args.model,
                "messages": [{"role": "user", "content": f"[E6-{idx}] Reply with one word: OK."}],
                "max_tokens": 12,
                "temperature": 0,
                "chat_template_kwargs": {"enable_thinking": False},
            }
            row = {"idx": idx, "sent_rel_s": rel_s}
            try:
                r = await client.post(args.gw_url + "/v1/chat/completions", headers=headers, json=body)
                row["status"] = r.status_code
                row["node"] = r.headers.get("X-Selected-Node")
                row["request_id"] = r.headers.get("X-Request-ID")
                row["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
                if r.status_code == 200:
                    row["usage"] = r.json().get("usage")
            except Exception as exc:
                row["error"] = type(exc).__name__
                row["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
            rows.append(row)
            return row

        # Phase 1: Baseline (6 requests across both nodes)
        for i in range(6):
            r = await send_req(i)
            print(f"PRE  #{i:02d} status={r.get('status')} node={r.get('node')} {r.get('latency_ms')}ms", flush=True)
            await asyncio.sleep(0.5)

        # Phase 2: Inject fault on fault_node (switch remote agent offline -> simulates node drain/unavailability)
        fault_injected_at = time.perf_counter()
        await client.post(args.fault_agent_url + "/admin/slot_state", json={"slot_mode": "offline"})
        print(f"FAULT INJECTED on {args.fault_node} at t={fault_injected_at - t_start:.2f}s", flush=True)

        # Poll gateway until fault_node is marked unroutable while sending live traffic
        async def watch_fault_detection():
            nonlocal fault_detected_at
            while time.perf_counter() < fault_injected_at + 15:
                d = (await client.get(args.gw_url + "/admin/backends")).json()["backends"]
                target = [b for b in d if b["endpoint"]["node_id"] == args.fault_node]
                if target and (not target[0]["ready"] or not target[0]["healthy"]):
                    fault_detected_at = time.perf_counter()
                    print(f"FAULT DETECTED in {(fault_detected_at - fault_injected_at)*1000:.1f} ms", flush=True)
                    return
                await asyncio.sleep(0.1)

        watcher = asyncio.create_task(watch_fault_detection())
        for i in range(6, 14):
            r = await send_req(i)
            if r.get("status") == 200 and r.get("node") != args.fault_node and first_failover_ok_at is None:
                first_failover_ok_at = time.perf_counter()
            print(f"FAIL #{i:02d} status={r.get('status')} node={r.get('node')} {r.get('latency_ms')}ms", flush=True)
            await asyncio.sleep(0.4)
        await watcher

        # Phase 3: Recover fault_node back to online and measure auto re-admission
        recovery_injected_at = time.perf_counter()
        await client.post(args.fault_agent_url + "/admin/slot_state", json={"slot_mode": "online"})
        print(f"RECOVERY TRIGGERED on {args.fault_node} at t={recovery_injected_at - t_start:.2f}s", flush=True)
        while time.perf_counter() < recovery_injected_at + 15:
            d = (await client.get(args.gw_url + "/admin/backends")).json()["backends"]
            target = [b for b in d if b["endpoint"]["node_id"] == args.fault_node]
            if target and target[0]["ready"] and target[0]["healthy"]:
                recovery_detected_at = time.perf_counter()
                print(f"RECOVERY RE-ADMITTED in {(recovery_detected_at - recovery_injected_at)*1000:.1f} ms", flush=True)
                break
            await asyncio.sleep(0.1)

        # Phase 4: Post-recovery traffic (verify fault_node receives traffic again)
        for i in range(14, 20):
            r = await send_req(i)
            print(f"POST #{i:02d} status={r.get('status')} node={r.get('node')} {r.get('latency_ms')}ms", flush=True)
            await asyncio.sleep(0.4)

    during_fault = [r for r in rows if 6 <= r["idx"] < 14]
    post_recovery = [r for r in rows if r["idx"] >= 14]
    report = {
        "model": args.model,
        "fault_node": args.fault_node,
        "initial_healthy_nodes": healthy_ids,
        "metrics_ms": {
            "fault_detection_ms": round((fault_detected_at - fault_injected_at) * 1000, 1) if fault_detected_at else None,
            "first_failover_success_ms": round((first_failover_ok_at - fault_injected_at) * 1000, 1) if first_failover_ok_at else None,
            "recovery_readmit_ms": round((recovery_detected_at - recovery_injected_at) * 1000, 1) if recovery_detected_at else None,
        },
        "counts": {
            "total_requests": len(rows),
            "total_200": sum(1 for r in rows if r.get("status") == 200),
            "during_fault_200": sum(1 for r in during_fault if r.get("status") == 200),
            "during_fault_errors": sum(1 for r in during_fault if r.get("status") != 200),
            "during_fault_on_fault_node": sum(1 for r in during_fault if r.get("node") == args.fault_node),
            "post_recovery_on_fault_node": sum(1 for r in post_recovery if r.get("node") == args.fault_node),
        },
        "rows": rows,
    }
    Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print("SUMMARY:", json.dumps(report["metrics_ms"]), json.dumps(report["counts"]))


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
