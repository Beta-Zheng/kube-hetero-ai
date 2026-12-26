"""Run from the SSH relay with kubectl and four private Agent forwards."""
import argparse
import asyncio
import hashlib
import json
import math
import os
import signal
import subprocess
import time
from datetime import datetime
from pathlib import Path

import httpx

if __package__:
    from . import replay
else:
    import replay

NODES = replay.NODES
ELASTIC = NODES[-1]


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def plan(low, high, seconds, prompts, tokens):
    require(0 < low < high and math.isfinite(high) and seconds > 0 and low * seconds >= 1
            and high * seconds <= 50000 and isinstance(prompts, list) and prompts
            and all(isinstance(p, str) and p.strip() for p in prompts) and 0 < tokens <= 8192, "bad trace")
    return [dict(at=i*seconds+j/rate, phase=i, tokens=tokens, prompt=prompts[j % len(prompts)])
            for i, rate in enumerate((low, high, low)) for j in range(int(seconds*rate))]


class Cluster:
    def __init__(self, ns, allocation, elastic=ELASTIC):
        self.ns, self.name, self.elastic = ns, allocation, elastic

    async def k(self, *args):
        def run():
            return subprocess.run(["kubectl", "--request-timeout=8s", "-n", self.ns, *args],
                                  check=True, text=True, capture_output=True, timeout=12).stdout
        return await asyncio.to_thread(run)

    async def get(self, *args):
        return json.loads(await self.k("get", *args, "-o", "json"))

    async def inspect(self, state):
        obj = await self.get("gpuallocation", self.name)
        spec = obj["spec"]
        self.dep = spec["leaseDeployment"]
        require(obj["metadata"].get("labels", {}).get("hetero.ai/experiment") == "four-gpu",
                "label the dedicated GPUAllocation hetero.ai/experiment=four-gpu")
        self.uid = obj["metadata"]["uid"]
        self.job_label = spec["offlineJobLabel"]
        self.original = spec.get("sleepOnScaleDown", False)
        resource = "hetero.ai/" + state["device_uuid"].lower()
        require(spec["node"]["deviceUUID"] == state["device_uuid"] and spec["gpuResource"] == resource
                and spec["node"]["registration"]["node_id"] == self.elastic
                and spec.get("batchEngine") and not spec.get("capacityUnits")
                and not spec.get("maxScaleDownDelaySeconds") and spec.get("surgeReplicas", 2) == 2
                and state["allocation"] == self.ns + "/" + self.name, "allocation mismatch")
        require(obj["status"]["phase"] == "Offline" and not self.original
                and (await self.get("deploy", self.dep))["spec"]["replicas"] == 1, "need baseline offline, sleep disabled")
        for h in (await self.get("hpa"))["items"]:
            require(h["spec"]["scaleTargetRef"]["name"] != self.dep, "pause HPA before replay")
        for s in (await self.get("scaledobjects"))["items"]:
            if s["spec"]["scaleTargetRef"]["name"] == self.dep:
                require(s["metadata"].get("annotations", {}).get("autoscaling.keda.sh/paused") == "true",
                        "pause KEDA before replay")
        peers = (await self.get("gpuallocations"))["items"]
        require(sum(x["spec"]["leaseDeployment"] == self.dep for x in peers) == 1, "shared scale target")
        jobs = (await self.get("jobs", "-l", self.job_label))["items"]
        require(len(jobs) == 1 and jobs[0]["status"].get("active") == 1
                and jobs[0]["metadata"]["labels"]["kueue.x-k8s.io/queue-name"] == spec["queueName"]
                and jobs[0]["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"].get(resource) == "1",
                "need one admitted device-bound offline job")
        self.job = jobs[0]["metadata"]["uid"]
        pods = (await self.get("pods", "-l", "app.kubernetes.io/component=gateway"))["items"]
        self.gateways = [f"http://{p['status']['podIP']}:8080" for p in pods if not p["metadata"].get("deletionTimestamp")]
        require(self.gateways, "no Gateway pods")
        return self.gateways

    async def set(self, online, sleep):
        patch = [{"op": "test", "path": "/metadata/uid", "value": self.uid},
                 {"op": "add", "path": "/spec/sleepOnScaleDown", "value": sleep}]
        await self.k("patch", "gpuallocation", self.name, "--type=json", "-p", json.dumps(patch))
        await self.k("scale", "deploy/"+self.dep, "--replicas="+("2" if online else "1"))

    async def count(self, pod, start, end):
        pods = (await self.get("pods", "-l", self.job_label))["items"]
        name, = [p["metadata"]["name"] for p in pods if p["metadata"]["uid"] == pod
                 and any(o["uid"] == self.job for o in p["metadata"]["ownerReferences"])]
        code = ("import sqlite3,sys,json,time;db=sqlite3.connect('file:/data/'+sys.argv[1]+'.db?mode=ro',uri=True);"
                "print(json.dumps([time.time(),*db.execute('select count(*),coalesce(sum(tokens),0) from results "
                "where finished>=? and finished<?',tuple(map(float,sys.argv[2:]))).fetchone()]))")
        before = time.time()
        now, items, tokens = json.loads(await self.k("exec", name, "--", "python", "-c", code,
                                                    self.job, str(start), str(end)))
        require(before-1 <= now <= time.time()+1, "batch clock skew")
        return items, tokens


class Campaign:
    def __init__(self, cluster, client, cfg, out):
        self.cluster, self.client, self.cfg, self.out = cluster, client, cfg, out
        self.nodes = replay.nodes_for(getattr(cfg, "cards", 4))
        self.elastic = self.nodes[-1]
        self.elastic_port = 18001 + len(self.nodes) - 1
        self.mock = cfg.mode == "mock"
        self.gw = "http://127.0.0.1:30080"
        self.key = "mock" if self.mock else os.environ["GATEWAY_KEY"]
        self.ids = None
        self.sleeping = False

    def log(self, event, **data):
        with (self.out/"events.jsonl").open("a", encoding="utf8") as f:
            print(json.dumps(dict(data, time=time.time(), event=event, mock=self.mock)), file=f)

    async def inventory(self):
        states = await replay.check(self.client, self.cfg.model, nodes=self.nodes)
        devices = await asyncio.gather(*(self.client.get(f"http://127.0.0.1:{port}/experiment/device")
                                        for port in range(18001, 18001 + len(self.nodes))))
        devices = [r.raise_for_status().json() for r in devices]
        ids = [d["uuid"].lower().split("-", 1)[-1] for d in devices]
        require(len(set(ids)) == len(self.nodes) and (not self.ids or self.ids == ids), "duplicate or replaced GPU")
        self.ids = ids
        for i, (s, d) in enumerate(zip(states, devices)):
            size = d["total_mib"]/1024
            valid_vram = (abs(size-32) <= 2) if i < 2 else any(abs(size-t) <= 2.5 for t in (24, 40, 48, 80, 96))
            require(d["node_id"] == self.nodes[i] and d["uuid"].startswith("MX-" if i < 2 else "GPU-")
                    and 0 <= s["sample_age_s"] <= 10 and abs(size-s["vram_total_gb"]) <= 1
                    and valid_vram and 0 <= d["used_mib"] <= d["total_mib"],
                    f"hardware mismatch or stale telemetry at {self.nodes[i]}")
        require(states[-1]["device_uuid"] == devices[-1]["uuid"] and states[-1]["sleep_enabled"]
                and states[-1]["batch_enabled"] and not devices[-1]["shared"], "elastic engine mismatch")
        for s in states:
            s.pop("engine_revision", None)
        self.log("inventory", devices=devices, states=states)
        return states[-1]

    async def routes(self, online):
        for url in self.gateways:
            rows = (await self.client.get(url+"/admin/backends")).raise_for_status().json()["backends"]
            nodes = [b["endpoint"]["node_id"] for b in rows]
            require(len(nodes) == len(set(nodes)) and set(nodes) <= set(self.nodes), "unexpected gateway pool")
            if {n for n,b in zip(nodes,rows) if b["healthy"]} != set(self.nodes if online else self.nodes[:-1]):
                return False
        return True

    async def preflight(self):
        state = await self.inventory()
        require(not state["ready"] and state["batch_ready"] and state["batch_pod"], "batch not running")
        self.gateways = await self.cluster.inspect(state)
        require(await self.routes(False), "inconsistent routes")
        # The client-facing port may still point at an earlier Mock Gateway.
        require(self.gw not in self.gateways, "invalid Gateway discovery")
        records = (await self.client.get(self.gw+"/admin/backends")).raise_for_status().json()["backends"]
        require({r["endpoint"]["node_id"] for r in records} <= set(self.nodes)
                and {r["endpoint"]["node_id"] for r in records if r["healthy"]} == set(self.nodes[:-1]),
                "unexpected pool on port 30080")
        before, _ = await self.cluster.count(state["batch_pod"], 0, time.time())
        while True:
            await asyncio.sleep(.05 if self.mock else 2)
            after, _ = await self.cluster.count(state["batch_pod"], 0, time.time())
            if after > before:
                break
        for url in [self.gw, *self.gateways]:
            async with self.connection(url) as c:
                row = await replay.send(c, self.cfg.model, dict(at=0, tokens=32, prompt="Reply with OK"),
                                        time.monotonic(), self.nodes[:-1])
                require(row["ok"], "SSE smoke failed: "+str(row))
        self.log("preflight_pass", replicas=len(self.gateways))

    def connection(self, url):
        return httpx.AsyncClient(base_url=url, transport=self.cfg.transport, trust_env=False, timeout=90,
                                 headers={"Authorization": "Bearer "+self.key},
                                 limits=httpx.Limits(max_connections=None))

    async def switch(self, online, sleep):
        start = time.monotonic()
        await self.cluster.set(online, sleep)
        while True:
            state = (await self.client.get(f"http://127.0.0.1:{self.elastic_port}/health")).raise_for_status().json()
            require(state["node_id"] == self.elastic and state["hardware_sample_real"]
                    and state["device_uuid"].lower().split("-", 1)[1] == self.ids[-1], "elastic identity changed")
            phase = state["engine_phase"]
            if online:
                ready = phase == "Ready" and state["ready"] and not state["batch_pod"]
            else:
                ready = (phase in (("Sleeping",) if sleep else ("Idle", "Released")) and not state["ready"]
                         and state["batch_ready"] and state["batch_pod"])
            if ready and await self.routes(online):
                self.sleeping = phase == "Sleeping"
                self.log("switch", online=online, phase=phase, elapsed=time.monotonic()-start, batch_pod=state["batch_pod"])
                return state
            await asyncio.sleep(.01 if self.mock else 2)

    async def calibrate(self, trace):
        # Repeat the identical short low and high samples with base and full serving nodes.
        samples = []
        window = min(self.cfg.seconds, .4 if self.mock else 30)
        for online in (False, True):
            await self.switch(online, False)
            for phase in (0, 1):
                events = [dict(e, at=e["at"]-phase*self.cfg.seconds) for e in trace
                          if e["phase"]==phase and e["at"]-phase*self.cfg.seconds < window]
                require(events, "empty calibration step")
                async with self.connection(self.gw) as client:
                    start = time.monotonic()
                    rows = await asyncio.gather(*(replay.send(client, self.cfg.model, e, start,
                                                self.nodes if online else self.nodes[:-1]) for e in events))
                    await asyncio.sleep(max(0, start+window-time.monotonic()))
                report = replay.summary(rows, self.cfg.slo_ms)
                require(report["completed"], "no successful calibration response")
                samples.append(dict(cards=len(self.nodes)-1+int(online), phase=phase, **report))
                self.log("calibration", **samples[-1])
        # Exercise the physical transitions before spending the remaining window.
        await self.switch(False, True)
        await self.switch(True, True)
        await self.switch(False, False)
        (self.out/"calibration.json").write_text(json.dumps(samples, indent=2), "utf8")
        print("CALIBRATION", samples)

    async def trial(self, label, trace):
        arm = label[-1]
        duration = self.cfg.seconds
        self.log("begin", label=label)
        if arm == "D" or (self.sleeping and arm != "A"):
            await self.switch(True, arm == "D")
        initial = await self.switch(arm == "A", arm == "D")
        await self.inventory()
        rows = []
        path = self.out/(label+".jsonl")
        async with self.connection(self.gw) as c:
            t = time.monotonic()
            wall = time.time()

            async def transitions():
                for i in range(3):
                    await asyncio.sleep(max(0, t+i*duration-time.monotonic()))
                    if arm in "CD" and i:
                        await asyncio.wait_for(self.switch(i == 1, arm == "D"), duration)
                await asyncio.sleep(max(0,t+3*duration-time.monotonic()))

            async def monitor():
                while time.monotonic()-t < 3*duration:
                    await self.inventory()
                    await asyncio.sleep(min(10, duration/2))

            async def traffic():
                with path.open("x", encoding="utf8") as f:
                    async def one(e):
                        r = await replay.send(c, self.cfg.model, e, t, self.nodes[:-1] if arm=="B" else self.nodes)
                        r["phase"] = e["phase"]
                        rows.append(r)
                        print(json.dumps(r), file=f, flush=True)
                    tasks = [asyncio.create_task(one(e)) for e in trace]
                    try:
                        await asyncio.gather(*tasks)
                    finally:
                        for task in tasks:
                            task.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)

            tasks = [asyncio.create_task(fn()) for fn in (traffic, transitions, monitor)]
            try:
                await asyncio.gather(*tasks)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        final = await self.inventory()
        require(await self.routes(arm=="A"), "wrong final route set")
        if arm in "CD":
            require(final["batch_pod"] != initial["batch_pod"], "no batch preemption")
        items, tokens = (0,0) if arm == "A" else await self.cluster.count(final["batch_pod"], wall, wall+3*duration)
        stats = replay.summary(rows, self.cfg.slo_ms)
        stats.update(label=label, mock=self.mock, offline_items=items, offline_tokens=tokens,
                     start=wall, end=wall+3*duration,
                     max_dispatch_lag_ms=max(r["lag_ms"] for r in rows),
                     node_counts={n:sum(r.get("node")==n for r in rows) for n in self.nodes},
                     items_per_card_hour=items*3600/(len(self.nodes)*3*duration),
                     phases=[replay.summary([r for r in rows if r["phase"]==i], self.cfg.slo_ms) for i in range(3)])
        stats["valid"] = (len(rows)==len(trace) and (arm=="A" or items>0)
                          and not any(r.get("status")==200 and (r.get("node") not in self.nodes or (arm=="B" and r.get("node")==self.elastic)) for r in rows)
                          and all(p["completed"] for p in stats["phases"])
                          and (arm=="B" or any(r["ok"] and r["node"]==self.elastic and r["phase"]==1 for r in rows)))
        self.log("result", **stats)
        return stats

async def run(cfg, cluster, trace):
    out = cfg.out
    out.mkdir(parents=True, exist_ok=False)
    data = json.dumps(trace).encode()
    (out/"trace.json").write_bytes(data)
    (out/"plan.json").write_text(json.dumps(dict(mode=cfg.mode, model=cfg.model, seconds=cfg.seconds,
        slo_ms=cfg.slo_ms, deadline=cfg.end, trace_sha256=hashlib.sha256(data).hexdigest())), "utf8")
    async with httpx.AsyncClient(transport=cfg.transport, trust_env=False, timeout=12) as client:
        experiment = Campaign(cluster, client, cfg, out)
        results = []
        reserve = 0 if experiment.mock else 900
        remaining = lambda: cfg.end-time.time()-reserve
        require(remaining()>0, "window expired")
        await asyncio.wait_for(experiment.preflight(), min(120, remaining()))
        if cfg.mode == "check":
            print("PREFLIGHT_PASS")
            return
        budget = 10 if experiment.mock else 900
        calibration = 10 if experiment.mock else 900
        require(remaining() >= 4*budget + calibration, "insufficient time for primary block and calibration")
        try:
            await asyncio.wait_for(experiment.calibrate(trace), calibration)
            for block in ("ABCD","DCBA"):
                if remaining()<4*budget:
                    experiment.log("skipped", block=block, reason="insufficient remaining budget")
                    break
                for arm in block:
                    label = str(len(results)+1)+arm
                    stats = await asyncio.wait_for(experiment.trial(label, trace), min(budget, remaining()))
                    results.append(stats)
                    print(label, "valid", stats["valid"], "requests", stats["total"], "items", stats["offline_items"])
                    (out/"results.json").write_text(json.dumps(results, indent=2), "utf8")
        except BaseException as exc:
            experiment.log("aborted", error=type(exc).__name__)
            raise
        finally:
            try:
                await asyncio.wait_for(experiment.switch(False, False), 10 if experiment.mock else 600)
            except BaseException as exc:
                experiment.log("restore_failed", error=type(exc).__name__)
                raise
            experiment.log("restored")
        require(len(results)>=4 and all(r["valid"] for r in results), "invalid arm, inspect events.jsonl")
        print("MOCK_PASS" if experiment.mock else "CAMPAIGN_COMPLETE", len(results))


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=["mock", "check", "run"])
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--model")
    p.add_argument("--namespace")
    p.add_argument("--allocation")
    p.add_argument("--end", help="absolute ISO 8601 cutoff including UTC offset")
    p.add_argument("--seconds", type=int, default=180, help="duration per phase")
    p.add_argument("--low", type=float)
    p.add_argument("--high", type=float)
    p.add_argument("--tokens", type=int, default=64)
    p.add_argument("--slo-ms", type=float)
    p.add_argument("--prompts", type=Path)
    p.add_argument("--cards", type=int, choices=[3, 4], default=4)
    cfg = p.parse_args()
    nodes = replay.nodes_for(cfg.cards)
    if cfg.mode == "mock":
        if __package__:
            from .rehearsal import Mock
        else:
            from rehearsal import Mock
        cluster = Mock(cards=cfg.cards)
        await cluster.set(False, False)
        cfg.model, cfg.slo_ms, cfg.end, cfg.seconds = "mock", 1000, time.time()+120, .4
        cfg.transport = httpx.MockTransport(cluster.handle)
        trace = plan(10, 30, cfg.seconds, ["synthetic"], 8)
    else:
        require(all([cfg.model, cfg.namespace, cfg.allocation, cfg.end, cfg.slo_ms, cfg.low, cfg.high,
                     cfg.prompts]) and 0 < cfg.slo_ms < math.inf and 0 < cfg.seconds <= 200, "missing/invalid configuration")
        end = datetime.fromisoformat(cfg.end)
        require(end.utcoffset() is not None and 0 < end.timestamp()-time.time() <= 14400, "invalid four-hour cutoff")
        cfg.end = end.timestamp()
        cfg.transport = None
        cluster = Cluster(cfg.namespace, cfg.allocation, elastic=nodes[-1])
        trace = plan(cfg.low, cfg.high, cfg.seconds, json.loads(cfg.prompts.read_text("utf8")), cfg.tokens)
    if os.name == "posix":
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    try:
        await run(cfg, cluster, trace)
    finally:
        if cfg.mode == "mock":
            await cluster.close()


if __name__ == "__main__":
    asyncio.run(main())
