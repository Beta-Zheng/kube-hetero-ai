"""REQUIRES_CLUSTER: E4 Kueue switch. Times are observations after scale invocation."""
import argparse
import asyncio
import json
import subprocess
import time
from pathlib import Path

import httpx


async def kubectl(ns, *args):
    output = ["-o", "json"] if args[0] == "get" else []
    raw = await asyncio.to_thread(
        subprocess.check_output, ["kubectl", "-n", ns, *args, *output], timeout=10, text=True
    )
    return json.loads(raw) if output else None


def active_pods(pods, uid):
    # A deletion timestamp can precede GPU release by the entire termination grace period.
    return [p for p in pods if any(o["uid"] == uid for o in p["metadata"].get("ownerReferences", []))
            and p.get("status", {}).get("phase") not in ("Succeeded", "Failed")]


def ready_ids(pods):
    return [p["metadata"]["uid"] for p in pods if not p["metadata"].get("deletionTimestamp")
            and p.get("status", {}).get("phase") == "Running"
            and any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))]


async def switch(args, client, report):
    ns = args.namespace
    dep = "deploy/" + args.lease_deployment
    lease = await kubectl(ns, "get", "gpuallocation", args.gpu_allocation)
    spec = lease["spec"]
    initial = (await kubectl(ns, "get", dep))["spec"]["replicas"]
    if (spec["leaseDeployment"] != args.lease_deployment or lease["status"]["phase"] != "Offline"
            or not initial < spec.get("surgeReplicas", 2) <= args.surge_replicas
            or spec["node"]["registration"]["node_id"] != args.node_id):
        raise RuntimeError("Check lease identity, phase and deployment replica threshold")

    async def offline():
        jobs = (await kubectl(ns, "get", "jobs", "-l", spec["offlineJobLabel"]))["items"]
        if len(jobs) != 1 or jobs[0]["metadata"]["name"] != args.offline_job:
            raise RuntimeError("E4 requires one isolated offline Job matching the lease")
        job = jobs[0]
        uid = job["metadata"]["uid"]
        if uid != report.setdefault("offline_job_uid", uid):
            raise RuntimeError("Offline Job replaced during measurement")
        pods = await kubectl(ns, "get", "pods", "-l", "job-name=" + args.offline_job)
        return job["spec"].get("suspend", False), active_pods(pods["items"], uid)

    async def routing():
        agent, gateway = await asyncio.gather(client.get(args.agent_url + "/health", timeout=3),
                                              client.get(args.gw_url + "/admin/backends", timeout=3))
        health = agent.raise_for_status().json()
        if health["node_id"] != args.node_id:
            raise RuntimeError("Wrong agent")
        ready = any(b["endpoint"]["node_id"] == args.node_id and b["healthy"] and b["ready"]
                    for b in gateway.raise_for_status().json()["backends"])
        return health, ready

    suspended, pods = await offline()
    health, ready = await routing()
    original = ready_ids(pods)
    if suspended or not original or ready or health["serving_mode"] != "offline" or health["ready"]:
        raise RuntimeError("Expected running offline work and an unroutable backend")
    report.update(initial_replicas=initial, original_pods=original)
    marks = report["cumulative_ms_from_trigger"]
    start = time.perf_counter()

    def mark(key):
        marks.setdefault(key, round((time.perf_counter() - start) * 1000, 2))

    async def observe():
        while True:
            suspended, pods = await offline()
            if suspended:
                mark("t1_offline_suspended")
            if not pods:
                mark("t2_offline_pod_exited")
            status = (await kubectl(ns, "get", "gpuallocation", args.gpu_allocation))["status"]
            if status["phase"] == "Online":
                mark("t3b_gpuallocation_online")
                report["surge_job_uid"] = status["surgeJobUID"]
            health, ready = await routing()
            online = health["serving_mode"] == "online" and health["ready"]
            if online:
                mark("t3a_agent_online")
            if ready:
                mark("t4_gateway_ready")
            if suspended and not pods and online and ready and status["phase"] == "Online":
                return
            await asyncio.sleep(0.1)

    async def restore():
        down = time.perf_counter()
        count = (await kubectl(ns, "get", dep))["spec"]["replicas"]
        if count == args.surge_replicas:
            await kubectl(ns, "scale", dep, f"--replicas={initial}", f"--current-replicas={count}")
        elif count != initial:
            raise RuntimeError("Replica count changed outside the experiment")
        while True:
            suspended, pods = await offline()
            status = (await kubectl(ns, "get", "gpuallocation", args.gpu_allocation))["status"]
            health, ready = await routing()
            current = ready_ids(pods)
            resumed = set(current) - set(original)
            if (not suspended and current and (resumed or "t2_offline_pod_exited" not in marks)
                    and status["phase"] == "Offline" and health["serving_mode"] == "offline" and not health["ready"] and not ready):
                if "surge_job_uid" in report:
                    selector = "kueue.x-k8s.io/job-uid=" + report["surge_job_uid"]
                    if (await kubectl(ns, "get", "workloads.kueue.x-k8s.io", "-l", selector))["items"]:
                        await asyncio.sleep(0.2)
                        continue
                if (await kubectl(ns, "get", dep))["spec"]["replicas"] == initial:
                    report.update(restored=True, restored_pods=current,
                                  scale_down_to_offline_resumed_ms=round((time.perf_counter() - down) * 1000, 2))
                    return
            await asyncio.sleep(0.2)

    try:
        await kubectl(ns, "scale", dep, f"--replicas={args.surge_replicas}", f"--current-replicas={initial}")
        await asyncio.wait_for(observe(), 90)
        resp = await client.post(
            args.gw_url + "/v1/chat/completions", headers={"Authorization": f"Bearer {args.api_key}"},
            json={"model": args.model, "messages": [{"role": "user", "content": "Reply with OK."}],
                  "max_tokens": 16, "temperature": 0, "chat_template_kwargs": {"enable_thinking": False}})
        body = resp.raise_for_status().json()
        report.update(first_inference_node=resp.headers.get("X-Selected-Node"), first_inference_usage=body.get("usage"))
        if report["first_inference_node"] != args.node_id or not body.get("choices"):
            raise RuntimeError("No inference response from the target node")
        mark("t5_first_inference_ok")
    finally:
        await asyncio.wait_for(restore(), 90)


async def measure_5stage(args):
    report = dict(model=args.model, node_id=args.node_id, valid=False, restored=False,
                  measurement_method="sequential snapshots, 100ms pause plus kubectl and HTTP latency",
                  cumulative_ms_from_trigger={})
    try:
        async with httpx.AsyncClient(timeout=60) as client:
            await switch(args, client, report)
        report["valid"] = True
    except Exception as exc:
        report["error"] = type(exc).__name__
        raise
    finally:
        Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="kube-hetero-ai")
    parser.add_argument("--lease-deployment", default="e4-lease-dep")
    parser.add_argument("--surge-replicas", type=int, default=2)
    parser.add_argument("--offline-job", default="e4-offline-job")
    parser.add_argument("--gpu-allocation", dest="gpu_allocation", default="e4-a100-lease")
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
