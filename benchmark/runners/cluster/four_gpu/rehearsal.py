"""No network, hardware, credentials or kubectl. Exercise real SSE parsing and SQLite resumes."""
import asyncio
import json
import sqlite3

import httpx

if __package__:
    from . import replay, batch
else:
    import replay
    import batch


class Mock:
    def __init__(self, cards=4):
        self.online = False
        self.pod = 0
        self.phase = "Idle"
        self.job = None
        self.db = sqlite3.connect(":memory:")
        self.nodes = replay.nodes_for(cards)
        self.cursor = 0
        self.fault = None

    async def inspect(self, state):
        if __package__:
            from .campaign import Cluster
        else:
            from campaign import Cluster

        resource = "hetero.ai/" + state["device_uuid"].lower()
        spec = dict(node=dict(deviceUUID=state["device_uuid"], registration=dict(node_id=self.nodes[-1])),
                    gpuResource=resource, leaseDeployment="lease", queueName="q", batchEngine=True,
                    offlineJobLabel="hetero.ai/device=mock")

        async def get(kind, *args):
            if kind == "gpuallocation":
                return dict(metadata=dict(uid="allocation", labels={"hetero.ai/experiment":"four-gpu"}), spec=spec, status=dict(phase="Offline"))
            if kind == "deploy":
                return dict(spec=dict(replicas=1))
            if kind == "jobs":
                job = dict(metadata=dict(uid="batch", labels={"kueue.x-k8s.io/queue-name":"q"}),
                           spec=dict(template=dict(spec=dict(containers=[dict(resources=dict(requests={resource:"1"}))]))),
                           status=dict(active=1))
                return dict(items=[job])
            if kind == "pods":
                return dict(items=[dict(metadata={},status=dict(podIP="127.0.0."+str(i))) for i in (2,3)])
            if kind == "gpuallocations":
                return dict(items=[dict(spec=spec)])
            if kind == "hpa" and self.fault=="hpa":
                return dict(items=[dict(spec=dict(scaleTargetRef=dict(name="lease")))])
            return dict(items=[])

        self.control = Cluster("mock", "test", elastic=self.nodes[-1])
        self.control.get = get
        return await self.control.inspect(state)


    async def set(self, online, sleep):
        if self.job and online:
            self.stop.set()
            await self.job
            self.job = None
        if not online and not self.job:
            self.pod += 1
            self.stop = asyncio.Event()
            self.job = asyncio.create_task(self.worker())
            await asyncio.sleep(.01)
        self.phase = "Ready" if online else ("Sleeping" if sleep else "Released")
        self.online = online

    async def worker(self):
        async def infer(req):
            await asyncio.sleep(.02)
            return httpx.Response(200, json={"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],
                                             "usage":{"completion_tokens":2}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(infer),base_url="http://offline") as c:
            await batch.run(c, self.db, ["item"]*5000, "mock", 8, self.stop)

    async def close(self):
        if self.job:
            self.stop.set()
            await self.job
        self.db.close()

    async def count(self, pod, start, end):
        assert pod == str(self.pod)
        return self.db.execute("select count(*),coalesce(sum(tokens),0) from results where finished>=? and finished<?",
                               (start,end)).fetchone()

    async def handle(self, req):
        path = req.url.path
        if path in ("/health","/experiment/device"):
            i = req.url.port-18001
            uid = ("MX-" if i<2 else "GPU-") + f"10000000-0000-0000-0000-{i:012d}"
            online = i < len(self.nodes) - 1 or self.online
            gb = 32 if i<2 else 40
            if path=="/experiment/device":
                if self.fault=="duplicate" and i==1:
                    uid = uid[:-1]+"0"
                return httpx.Response(200,json=dict(node_id=self.nodes[i],uuid=uid,used_mib=500,
                                                   total_mib=gb*1024,shared=False))
            return httpx.Response(200,json=dict(node_id=self.nodes[i], mode="metax" if i<2 else "nvidia",
                hardware_sample_real=self.fault!="fallback", sample_age_s=0, proxy_enabled=True,
                ready=online, allocation="mock/test", served_models=["mock"], vram_total_gb=gb,device_uuid=uid,
                sleep_enabled=True,batch_enabled=True,batch_ready=not online, batch_pod="" if online else str(self.pod),
                engine_phase=self.phase))
        if path=="/admin/backends":
            return httpx.Response(200,json={"backends":[dict(endpoint={"node_id":n},healthy=i < len(self.nodes) - 1 or self.online)
                                                       for i,n in enumerate(self.nodes)]})
        assert path=="/v1/chat/completions"
        self.cursor += 1
        node = self.nodes[self.cursor % (len(self.nodes) if self.online else len(self.nodes) - 1)]
        data = json.dumps({"choices":[{"delta":{"content":"ok"}}]})
        return httpx.Response(200, text=f"data: {data}\n\ndata: [DONE]\n\n",
                              headers={"X-Selected-Node":node,"X-Request-Id":str(self.cursor)})
