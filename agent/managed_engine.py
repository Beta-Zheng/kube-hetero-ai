"""Exclusive NVIDIA device and one local vLLM process group per Agent."""
import asyncio
import contextlib
import json
import logging
import os
import re
import secrets
import signal
import subprocess
import time
from urllib.parse import urlparse

import httpx
from prometheus_client import Histogram


class ManagedEngine:
    def __init__(self, cfg):
        self.device = os.environ["ENGINE_GPU_UUID"]
        self.owner = os.environ["ENGINE_ALLOCATION"]
        self.token = os.environ["ENGINE_CONTROL_TOKEN"]
        self.limit = int(os.environ["ENGINE_IDLE_MAX_MIB"])
        self.timeout = int(os.getenv("ENGINE_TIMEOUT_SECONDS", "600"))
        self.url = cfg.upstream_vllm_url
        endpoint = urlparse(self.url)
        self.argv = json.loads(os.environ["ENGINE_ARGV"])
        if (cfg.mode != "nvidia" or cfg.default_slot_mode != "offline"
                or len(cfg.served_models) != 1 or not self.token.strip() or not self.owner
                or not re.fullmatch(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", self.device)
                or self.limit < 0 or self.timeout <= 0
                or endpoint.scheme != "http" or endpoint.hostname != "127.0.0.1"
                or not endpoint.port or endpoint.path or endpoint.query or endpoint.fragment
                or not isinstance(self.argv, list) or not self.argv
                or not all(isinstance(x, str) and x for x in self.argv)):
            raise ValueError("invalid exclusive engine configuration")
        self.model = cfg.served_models[0]
        self.phase = "Idle"
        self.revision = secrets.token_hex(16)
        self.proc = None
        self.task = None
        self.abort_start = False
        self.used = None
        self.lock = None
        self.duration = Histogram("agent_engine_stage_seconds", "Inference engine lifecycle stage duration in seconds",
                                  ["stage", "result"], buckets=(.1, .5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1200))

    def acquire(self):
        import fcntl
        # The lock directory must be shared by all agents on this host.
        self.lock = open(f"/run/lock/hetero-{self.device}.lock", "a")
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def snapshot(self):
        if self.phase == "Ready" and self.proc.returncode is not None:
            self.phase = "Failed"
        return {"device_uuid": self.device, "allocation": self.owner,
                "engine_phase": self.phase, "engine_revision": self.revision,
                "engine_used_mib": self.used, "engine_idle_max_mib": self.limit}

    def sample(self):
        def query(fields):
            return subprocess.run(["nvidia-smi", "-i", self.device, fields,
                                   "--format=csv,noheader,nounits"], check=True,
                                  capture_output=True, text=True, timeout=5).stdout.strip()
        uuid, used, total = query("--query-gpu=uuid,memory.used,memory.total").split(",")
        if uuid.strip() != self.device or not 0 <= self.limit < int(total) or int(used) < 0:
            raise ValueError("invalid GPU identity or memory sample")
        return int(used), query("--query-compute-apps=pid")

    async def idle(self):
        consecutive = 0
        while consecutive < 3:
            if self.phase == "Loading" and self.abort_start:
                raise RuntimeError("startup withdrawn")
            self.used, pids = await asyncio.to_thread(self.sample)
            consecutive = consecutive + 1 if not pids and self.used <= self.limit else 0
            if consecutive < 3:
                await asyncio.sleep(.5)

    async def load(self):
        await self.idle()
        async with httpx.AsyncClient(trust_env=False) as client:
            try:
                await client.get(self.url + "/health")
            except httpx.ConnectError:
                pass
            else:
                raise RuntimeError("engine address already occupied")
            if self.abort_start:
                raise RuntimeError("startup withdrawn")
            self.proc = await asyncio.create_subprocess_exec(
                *self.argv, env={**os.environ, "CUDA_VISIBLE_DEVICES": self.device},
                start_new_session=True)
            while self.proc.returncode is None:
                if self.abort_start:
                    raise RuntimeError("startup withdrawn")
                try:
                    if (await client.get(self.url + "/health")).status_code == 200:
                        models = (await client.get(self.url + "/v1/models")).raise_for_status().json()
                        if self.model not in [m["id"] for m in models["data"]]:
                            raise RuntimeError("unexpected served model")
                        return
                except httpx.TransportError:
                    pass
                await asyncio.sleep(.5)
            raise RuntimeError("engine exited during loading")

    def verify_workers(self):
        self.used, pids = self.sample()
        if not pids or any(os.getpgid(int(pid)) != self.proc.pid for pid in pids.splitlines()):
            raise RuntimeError("GPU workers do not belong to the process group started by the agent")

    async def warmup(self):
        async with httpx.AsyncClient(timeout=self.timeout, trust_env=False) as client:
            response = await client.post(self.url + "/v1/chat/completions", json={
                "model": self.model, "messages": [{"role": "user", "content": "Hi"}],
                "max_tokens": 1, "stream": False})
            if not response.raise_for_status().json().get("choices") or self.proc.returncode is not None:
                raise RuntimeError("warmup failed")
            await asyncio.to_thread(self.verify_workers)

    async def release(self):
        if self.proc is not None:
            # Never signal a process selected by name or a PID supplied by the caller.
            if self.proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(self.proc.pid, signal.SIGTERM)
            await self.proc.wait()
            while True:
                try:
                    os.killpg(self.proc.pid, 0)
                except ProcessLookupError:
                    break
                await asyncio.sleep(.5)
            self.proc = None
        await self.idle()

    async def run(self, online):
        stages = [("Loading", self.load), ("Warming", self.warmup)] if online else [("Releasing", self.release)]
        for phase, action in stages:
            if online and self.abort_start:
                self.phase = "Failed"
                return
            self.phase = phase
            start = time.monotonic()
            result = "error"
            try:
                await asyncio.wait_for(action(), self.timeout)
                result = "success"
            except Exception:
                logging.exception("inference engine lifecycle stage %s failed", phase)
                self.phase = "Failed"
                return
            finally:
                self.duration.labels(phase.lower(), result).observe(time.monotonic() - start)
        if online and self.abort_start:
            self.phase = "Failed"
        else:
            self.phase = "Ready" if online else "Released"

    def request(self, online, state):
        # No await between rejecting new traffic and inspecting the ASGI in-flight count.
        self.snapshot()
        if not online or self.phase != "Ready":
            state.slot_mode = "offline"
        if not online:
            self.abort_start = True
        if state.inflight_requests or (self.task and not self.task.done()):
            return
        if online and self.phase == "Ready":
            state.slot_mode = "online"
        elif not online and self.phase == "Released":
            return
        else:
            # A failed startup may still own workers. Clean them up before retrying.
            start = online and self.phase != "Failed"
            self.abort_start = not start
            self.phase = "Loading" if start else "Releasing"
            self.task = asyncio.create_task(self.run(start))

    async def close(self):
        try:
            if self.task and not self.task.done():
                await self.task
            if self.proc is not None:
                await asyncio.wait_for(self.release(), self.timeout)
        finally:
            if self.lock:
                self.lock.close()
