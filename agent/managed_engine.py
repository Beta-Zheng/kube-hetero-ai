"""Exclusive GPU and one local vLLM process group per Agent."""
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
        self.backend = os.getenv("ENGINE_BACKEND", "vllm").strip().lower()
        self.argv = json.loads(os.environ["ENGINE_ARGV"])
        self.metax = cfg.mode == "metax"
        self.probe = os.getenv("ENGINE_METAX_PROBE")
        prefix = "MX-" if self.metax else "GPU-"
        if (cfg.mode not in ("nvidia", "metax") or cfg.default_serving_mode != "offline"
                or self.backend not in ("vllm", "sglang")
                or len(cfg.served_models) != 1 or not self.token.strip() or not self.owner
                or not re.fullmatch(prefix + r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", self.device)
                or self.limit < 0 or self.timeout <= 0
                or endpoint.scheme != "http" or endpoint.hostname != "127.0.0.1"
                or not endpoint.port or endpoint.path or endpoint.query or endpoint.fragment
                or not isinstance(self.argv, list) or not self.argv
                or not all(isinstance(x, str) and x for x in self.argv)):
            raise ValueError("invalid exclusive engine configuration")
        self.sleep_limit = int(os.getenv("ENGINE_SLEEP_MAX_MIB", "-1"))
        if self.sleep_limit >= 0:
            sleep_flag = "--enable-memory-saver" if self.backend == "sglang" else "--enable-sleep-mode"
            if (sleep_flag not in self.argv or "--host" not in self.argv
                    or self.argv[self.argv.index("--host")+1:self.argv.index("--host")+2] != ["127.0.0.1"]
                    or sum(a == "--host" or a.startswith("--host=") for a in self.argv) != 1):
                raise ValueError(f"sleep requires {sleep_flag} and --host 127.0.0.1")
        if self.metax and self.sleep_limit >= 0:
            raise ValueError("MetaX sleep unsupported")
        self.batch_argv = json.loads(os.getenv("ENGINE_BATCH_ARGV", "[]"))
        self.batch_url = "http://127.0.0.1:8182"
        self.batch_token = os.getenv("ENGINE_BATCH_TOKEN", "")
        if self.batch_argv and (not isinstance(self.batch_argv, list)
                or sum(a == "--host" or str(a).startswith("--host=") for a in self.batch_argv) != 1
                or not all(isinstance(x, str) and x for x in self.batch_argv)
                or not self.batch_token.strip() or self.url == self.batch_url
                or self.batch_argv[-4:] != ["--host", "127.0.0.1", "--port", "8182"]):
            raise ValueError("invalid local batch engine configuration")
        self.batch_pod = ""
        self.batch_ready = False
        self.batch_proc = self.batch_task = None
        self.admin_token = os.getenv("ENGINE_ADMIN_TOKEN", "")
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
        self.lock = open(f"/run/lock/hetero-{self.device.lower()}.lock", "a")
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def snapshot(self):
        if self.phase in ("Ready", "Sleeping") and self.proc.returncode is not None:
            self.phase = "Failed"
        return {"sleep_enabled": self.sleep_limit >= 0, "batch_enabled": bool(self.batch_argv),
                "batch_pod": self.batch_pod, "batch_ready": self.batch_ready,
                "device_uuid": self.device, "allocation": self.owner,
                "engine_backend": self.backend,
                "engine_phase": self.phase, "engine_revision": self.revision,
                "engine_used_mib": self.used, "engine_idle_max_mib": (
                    self.sleep_limit if self.phase == "Sleeping" else self.limit)}

    def sample(self):
        if self.metax and not self.probe:
            from metax_probe import collect
            evidence = collect(self.device)
            if self.limit >= evidence["total_mib"]:
                raise ValueError("invalid idle threshold")
            return evidence["used_mib"], "\n".join(map(str, evidence["pids"]))
        if self.metax:
            # The local probe must report physical device identity and host PIDs, never fallback telemetry.
            result = subprocess.run([self.probe, self.device], check=True, capture_output=True,
                                    text=True, timeout=5, env=self.child_env(batch=True))
            data = json.loads(result.stdout)
            used, total, pids = data["used_mib"], data["total_mib"], data["pids"]
            if (data["uuid"] != self.device or data["exclusive"] is not True
                    or type(used) is not int or type(total) is not int or not 0 <= used <= total
                    or self.limit >= total or not isinstance(pids, list)
                    or any(type(pid) is not int or pid <= 0 for pid in pids)):
                raise ValueError("invalid MetaX device evidence")
            return used, "\n".join(map(str, pids))

        def query(fields):
            return subprocess.run(["nvidia-smi", "-i", self.device, fields,
                                   "--format=csv,noheader,nounits"], check=True,
                                  capture_output=True, text=True, timeout=5).stdout.strip()
        uuid, used, total = query("--query-gpu=uuid,memory.used,memory.total").split(",")
        if uuid.strip() != self.device or not 0 <= self.limit < int(total) or int(used) < 0:
            raise ValueError("invalid GPU identity or memory sample")
        if self.phase in ("Suspending", "Waking") and self.sleep_limit >= int(total):
            raise ValueError("sleep memory limit must be below device capacity")
        return int(used), query("--query-compute-apps=pid")

    async def idle(self, sleeping=False):
        consecutive = 0
        while consecutive < 3:
            if self.phase in ("Loading", "Waking") and self.abort_start:
                raise RuntimeError("startup withdrawn")
            self.used, pids = await asyncio.to_thread(self.sample)
            if sleeping:
                # A sleeping engine can retain its CUDA context. No foreign worker may remain.
                if self.proc.returncode is not None:
                    raise RuntimeError("sleeping engine exited")
                owned = all(os.getpgid(int(pid)) == self.proc.pid for pid in pids.splitlines())
                available = owned and self.used <= self.sleep_limit
            else:
                available = not pids and self.used <= self.limit
            consecutive = consecutive + 1 if available else 0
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
                *self.argv, env=self.child_env(),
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

    def child_env(self, batch=False):
        env = dict(os.environ)
        if not self.metax:
            env["CUDA_VISIBLE_DEVICES"] = self.device
        env.pop("ENGINE_BATCH_TOKEN", None)
        env.pop("VLLM_SERVER_DEV_MODE", None)
        env.pop("ENGINE_CONTROL_TOKEN", None)
        env.pop("ENGINE_ADMIN_TOKEN", None)
        if self.sleep_limit >= 0 and not batch and self.backend == "vllm":
            env["VLLM_SERVER_DEV_MODE"] = "1"
        return env

    async def start_batch(self):
        await self.idle(sleeping=self.phase == "Sleeping")
        if self.batch_stop.is_set() or time.monotonic() >= self.batch_deadline:
            return
        async with httpx.AsyncClient(timeout=5, trust_env=False) as client:
            try:
                await client.get(self.batch_url + "/health")
            except httpx.ConnectError:
                pass
            else:
                raise RuntimeError("batch port occupied")
            if self.batch_stop.is_set() or time.monotonic() >= self.batch_deadline:
                return
            self.batch_proc = await asyncio.create_subprocess_exec(
                *self.batch_argv, env=self.child_env(batch=True), start_new_session=True)
            while not self.batch_stop.is_set() and time.monotonic() < self.batch_deadline:
                if self.batch_proc.returncode is not None:
                    raise RuntimeError("batch engine exited")
                try:
                    if (await client.get(self.batch_url + "/health")).status_code == 200:
                        await asyncio.to_thread(self.verify_batch)
                        if self.batch_stop.is_set() or time.monotonic() >= self.batch_deadline:
                            return
                        self.batch_ready = True
                        break
                except httpx.TransportError:
                    pass
                await asyncio.sleep(.5)

    async def batch_run(self):
        try:
            await asyncio.wait_for(self.start_batch(), self.timeout)
            while self.batch_ready and self.batch_proc.returncode is None:
                if time.monotonic() >= self.batch_deadline:
                    break
                await asyncio.sleep(.5)
        except Exception:
            logging.exception("offline engine failed")
        finally:
            self.batch_ready = False
            try:
                if self.batch_proc is not None:
                    proc = self.batch_proc
                    if proc.returncode is None:
                        with contextlib.suppress(ProcessLookupError):
                            os.killpg(proc.pid, signal.SIGTERM)
                    await asyncio.wait_for(proc.wait(), self.timeout)
                    while True:
                        try:
                            os.killpg(proc.pid, 0)
                        except ProcessLookupError:
                            break
                        await asyncio.sleep(.5)
                    self.batch_proc = None
                await asyncio.wait_for(self.idle(sleeping=self.phase == "Sleeping"), self.timeout)
            except Exception:
                # Keep the binding visible. No online start after unverified cleanup.
                logging.exception("batch release unconfirmed")
            else:
                self.batch_pod = ""

    def verify_batch(self):
        _, pids = self.sample()
        groups = {os.getpgid(int(pid)) for pid in pids.splitlines()}
        allowed = {self.batch_proc.pid}
        if self.phase == "Sleeping":
            allowed.add(self.proc.pid)
        if self.batch_proc.pid not in groups or not groups <= allowed:
            raise RuntimeError("batch device ownership mismatch")

    def stop_batch(self):
        self.batch_ready = False
        self.batch_stop.set()

    def request_batch(self, pod, state):
        if (not self.batch_argv or not pod or state.serving_mode != "offline" or state.inflight_requests
                or self.phase not in ("Idle", "Released", "Sleeping") or (self.task and not self.task.done())):
            raise ValueError("batch engine unavailable")
        if self.batch_pod and self.batch_pod != pod:
            self.stop_batch()
            return
        self.batch_deadline = time.monotonic() + 45
        if not self.batch_pod:
            self.batch_pod = pod
            self.batch_stop = asyncio.Event()
            self.batch_task = asyncio.create_task(self.batch_run())

    async def power(self, sleep):
        async with httpx.AsyncClient(timeout=self.timeout, trust_env=False) as client:
            if not sleep:
                await self.idle(sleeping=True)
                if self.abort_start:
                    raise RuntimeError("wake withdrawn")
            if self.backend == "sglang":
                path = "/release_memory_occupation" if sleep else "/resume_memory_occupation"
                headers = {"Authorization": f"Bearer {self.admin_token}"} if self.admin_token else None
                (await client.post(self.url + path, json={}, headers=headers)).raise_for_status()
            else:
                path = "/sleep?level=1" if sleep else "/wake_up"
                (await client.post(self.url + path)).raise_for_status()
                status = (await client.get(self.url + "/is_sleeping")).raise_for_status().json()
                if status.get("is_sleeping") is not sleep:
                    raise RuntimeError("engine sleep state not confirmed")
            if sleep:
                await self.idle(sleeping=True)
            else:
                models = (await client.get(self.url + "/v1/models")).raise_for_status().json()
                if self.model not in [item["id"] for item in models["data"]]:
                    raise RuntimeError("unexpected model after wake")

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

    async def run(self, online, transition=None):
        if transition == "Suspending":
            stages = [("Suspending", lambda: self.power(True))]
        elif online:
            first = ("Waking", lambda: self.power(False)) if transition == "Waking" else ("Loading", self.load)
            stages = [first, ("Warming", self.warmup)]
        else:
            stages = [("Releasing", self.release)]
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
        elif transition == "Suspending":
            self.phase = "Sleeping"
        else:
            self.phase = "Ready" if online else "Released"

    def request(self, online, state, sleep=False):
        # No await between rejecting new traffic and inspecting the ASGI in-flight count.
        self.snapshot()
        if self.batch_pod:
            state.serving_mode = "offline"
            self.stop_batch()
            return
        if not online or self.phase != "Ready":
            state.serving_mode = "offline"
        if not online:
            self.abort_start = True
        if state.inflight_requests or (self.task and not self.task.done()):
            return
        if online and self.phase == "Ready":
            state.serving_mode = "online"
        elif not online and (self.phase == "Released" or (sleep and self.phase == "Sleeping")):
            return
        else:
            # A failed startup may still own workers. Clean them up before retrying.
            start = online and self.phase != "Failed"
            self.abort_start = not start
            if start and self.phase == "Sleeping":
                self.phase = "Waking"
            elif not online and sleep and self.phase == "Ready" and self.sleep_limit >= 0:
                self.phase = "Suspending"
            else:
                self.phase = "Loading" if start else "Releasing"
            self.task = asyncio.create_task(self.run(start, self.phase))

    async def close(self):
        try:
            if self.batch_pod:
                self.stop_batch()
                await self.batch_task
            if self.task and not self.task.done():
                await self.task
            if self.proc is not None:
                await asyncio.wait_for(self.release(), self.timeout)
        finally:
            if self.lock:
                self.lock.close()
