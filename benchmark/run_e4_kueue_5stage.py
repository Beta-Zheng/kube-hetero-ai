"""REQUIRES_CLUSTER: E4 real Kueue + SlotLease Controller + real remote GPU Agent 5-stage switch benchmark.

Uses `kubectl --watch` event streams (not subprocess polling loops) plus fast HTTP checks
so every stage transition is timestamped within milliseconds in true causal order.
"""
import argparse
import asyncio
import json
import subprocess
import time
from pathlib import Path

import httpx


async def watch_k8s(namespace, args, predicate, mark_name, marks, t0):
    proc = await asyncio.create_subprocess_exec(
        "kubectl", "-n", namespace, *args, "--watch", "-o", "json",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    buf = []
    depth = 0
    try:
        while True:
            line = await proc.stdout.readline()
            if not line:
                break
            s = line.decode("utf-8", "ignore")
            buf.append(s)
            depth += s.count("{") - s.count("}")
            if depth == 0 and buf:
                raw = "".join(buf).strip()
                buf.clear()
                if not raw:
                    continue
                obj = json.loads(raw)
                if predicate(obj):
                    marks[mark_name] = time.perf_counter()
                    print(f"{mark_name}: {(marks[mark_name]-t0)*1000:.1f} ms", flush=True)
                    return
    finally:
        proc.kill()
        await proc.wait()


async def measure_5stage(args):
    ns = args.namespace
    marks = {}
    t0 = time.perf_counter()

    # Start k8s --watch streams BEFORE scaling so zero events are missed
    w_suspend = asyncio.create_task(
        watch_k8s(
            ns, ["get", "job", args.offline_job],
            lambda j: j.get("spec", {}).get("suspend") is True,
            "t1_offline_suspended", marks, t0,
        )
    )
    w_pod_exit = asyncio.create_task(
        watch_k8s(
            ns, ["get", "pods", "-l", f"job-name={args.offline_job}"],
            lambda p: p.get("status", {}).get("phase") in ("Succeeded", "Failed")
                      or (p.get("metadata", {}).get("deletionTimestamp") is not None
                          and all(cs.get("state", {}).get("terminated") for cs in p.get("status", {}).get("containerStatuses", []) or [{}])),
            "t2_offline_pod_exited", marks, t0,
        )
    )
    w_slot_online = asyncio.create_task(
        watch_k8s(
            ns, ["get", "slotlease", args.slotlease],
            lambda s: s.get("status", {}).get("phase") == "Online",
            "t3b_slotlease_online", marks, t0,
        )
    )

    async def watch_agent_online():
        async with httpx.AsyncClient(timeout=2.0) as client:
            while time.perf_counter() < t0 + 90:
                try:
                    d = (await client.get(args.agent_url + "/health")).json()
                    if d.get("slot_mode") == "online" and d.get("ready") is True:
                        marks["t3a_agent_online"] = time.perf_counter()
                        print(f"t3a_agent_online: {(marks['t3a_agent_online']-t0)*1000:.1f} ms", flush=True)
                        return
                except Exception:
                    pass
                await asyncio.sleep(0.04)

    async def watch_gateway_ready():
        async with httpx.AsyncClient(timeout=2.0) as client:
            while time.perf_counter() < t0 + 90:
                try:
                    d = (await client.get(args.gw_url + "/admin/backends")).json()
                    if any(b["endpoint"]["node_id"] == args.node_id and b["healthy"] and b["ready"] for b in d.get("backends", [])):
                        marks["t4_gateway_ready"] = time.perf_counter()
                        print(f"t4_gateway_ready: {(marks['t4_gateway_ready']-t0)*1000:.1f} ms", flush=True)
                        return
                except Exception:
                    pass
                await asyncio.sleep(0.04)

    w_agent = asyncio.create_task(watch_agent_online())
    w_gw = asyncio.create_task(watch_gateway_ready())

    # Give watch streams 300ms to attach, then reset t0 and trigger scale
    await asyncio.sleep(0.3)
    t0 = time.perf_counter()
    # Re-baseline printed deltas accurately at the end using true t0
    subprocess.run(
        ["kubectl", "-n", ns, "scale", f"deploy/{args.lease_deployment}", f"--replicas={args.surge_replicas}"],
        check=True,
    )

    try:
        await asyncio.wait_for(asyncio.gather(w_suspend, w_pod_exit, w_agent, w_slot_online, w_gw), timeout=60.0)
    except asyncio.TimeoutError:
        for t in (w_suspend, w_pod_exit, w_agent, w_slot_online, w_gw):
            t.cancel()

    if "t4_gateway_ready" not in marks:
        raise RuntimeError(f"Timed out waiting for Gateway ready; marks={list(marks)}")

    async with httpx.AsyncClient(timeout=60.0) as client:
        resp = await client.post(
            args.gw_url + "/v1/chat/completions",
            headers={"Authorization": f"Bearer {args.api_key}", "X-Routing-Policy": "auto"},
            json={
                "model": args.model,
                "messages": [{"role": "user", "content": "Reply with OK."}],
                "max_tokens": 16,
                "temperature": 0,
                "chat_template_kwargs": {"enable_thinking": False},
            },
        )
        resp.raise_for_status()
        marks["t5_first_inference_ok"] = time.perf_counter()

    # Scale down and watch offline job resume
    t_down = time.perf_counter()
    down_marks = {}
    w_resumed = asyncio.create_task(
        watch_k8s(
            ns, ["get", "job", args.offline_job],
            lambda j: j.get("spec", {}).get("suspend") is False,
            "resumed", down_marks, t_down,
        )
    )
    await asyncio.sleep(0.2)
    t_down = time.perf_counter()
    subprocess.run(["kubectl", "-n", ns, "scale", f"deploy/{args.lease_deployment}", "--replicas=1"], check=True)
    try:
        await asyncio.wait_for(w_resumed, timeout=45.0)
    except asyncio.TimeoutError:
        w_resumed.cancel()

    def rel(k):
        return round((marks[k] - t0) * 1000, 1) if k in marks else None

    def diff(a, b):
        return round((marks[b] - marks[a]) * 1000, 1) if (a in marks and b in marks) else None

    report = {
        "model": args.model,
        "node_id": args.node_id,
        "measurement_method": "kubectl_watch_streams_plus_40ms_http",
        "cumulative_ms_from_trigger": {
            "t1_offline_suspended": rel("t1_offline_suspended"),
            "t2_offline_pod_exited": rel("t2_offline_pod_exited"),
            "t3a_agent_online": rel("t3a_agent_online"),
            "t3b_slotlease_online": rel("t3b_slotlease_online"),
            "t4_gateway_ready": rel("t4_gateway_ready"),
            "t5_first_inference_ok": rel("t5_first_inference_ok"),
        },
        "stage_deltas_ms": {
            "s1_trigger_to_offline_suspend": rel("t1_offline_suspended"),
            "s2_suspend_to_pod_exit": diff("t1_offline_suspended", "t2_offline_pod_exited"),
            "s3_pod_exit_to_agent_online": diff("t2_offline_pod_exited", "t3a_agent_online"),
            "s4_agent_online_to_gateway_ready": diff("t3a_agent_online", "t4_gateway_ready"),
            "s5_gateway_ready_to_first_inference": diff("t4_gateway_ready", "t5_first_inference_ok"),
            "scale_down_to_offline_resumed": round((down_marks["resumed"] - t_down) * 1000, 1) if "resumed" in down_marks else None,
        },
        "first_inference_node": resp.headers.get("X-Selected-Node"),
        "first_inference_usage": resp.json().get("usage"),
    }
    Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="kube-hetero-ai")
    parser.add_argument("--lease-deployment", default="e4-lease-dep")
    parser.add_argument("--surge-replicas", type=int, default=2)
    parser.add_argument("--offline-job", default="e4-offline-job")
    parser.add_argument("--slotlease", default="e4-a100-lease")
    parser.add_argument("--agent-url", default="http://127.0.0.1:19002")
    parser.add_argument("--gw-url", default="http://127.0.0.1:18089")
    parser.add_argument("--node-id", default="colab-a100-real")
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    asyncio.run(measure_5stage(args))


if __name__ == "__main__":
    main()
