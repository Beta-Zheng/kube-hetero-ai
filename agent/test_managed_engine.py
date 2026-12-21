"""CPU-only exercise of the engine lifecycle control protocol and failure paths."""
import asyncio
import hmac
import json
import os
import sys
from types import SimpleNamespace

import httpx
import pytest

from test_hetero_node_agent import _load_agent

UUID = "GPU-12345678-aaaa-bbbb-cccc-123456789abc"


@pytest.fixture
def agent(monkeypatch):
    for name in ("SERVED_MODELS", "UPSTREAM_VLLM_URL", "AGENT_MODE", "DEFAULT_SLOT_MODE"):
        monkeypatch.setenv(name, "")
    for key, value in {
        "ENGINE_GPU_UUID": UUID, "ENGINE_ALLOCATION": "ns/test", "ENGINE_CONTROL_TOKEN": "test",
        "ENGINE_IDLE_MAX_MIB": "50", "ENGINE_ARGV": json.dumps([sys.executable, "-c", "pass"]),
    }.items():
        monkeypatch.setenv(key, value)
    async def skip_hardware():
        pass

    mod = _load_agent(AGENT_MODE="nvidia", DEFAULT_SLOT_MODE="offline",
                       SERVED_MODELS="model", UPSTREAM_VLLM_URL="http://127.0.0.1:8181")
    monkeypatch.setattr(mod, "refresh_metrics_async", skip_hardware)
    return mod


def test_managed_protocol(agent, monkeypatch):
    engine = agent.engine
    events = []

    async def load():
        engine.proc = SimpleNamespace(returncode=None)
        events.append("load")

    async def warmup():
        events.append("warmup")

    async def release():
        events.append("release")
        engine.proc = None

    monkeypatch.setattr(engine, "load", load)
    monkeypatch.setattr(engine, "warmup", warmup)
    monkeypatch.setattr(engine, "release", release)

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent.app), base_url="http://agent") as client:
            async def command(mode, uuid=UUID, revision=None, key=b"test"):
                raw = json.dumps(dict(mode=mode, allocation="ns/test", device_uuid=uuid,
                                      revision=revision or engine.revision)).encode()
                return await client.post("/admin/engine", content=raw, headers={
                    "X-Engine-Signature": hmac.digest(key, raw, "sha256").hex()})

            assert (await client.get("/health")).json()["device_uuid"] == UUID
            assert (await client.post("/admin/slot_state", json={"slot_mode": "online"})).status_code == 409
            assert (await command("online", key=b"wrong")).status_code == 403
            assert (await command("online", uuid="other")).status_code == 409
            revision = engine.revision
            assert (await command("online")).status_code == 200
            await engine.task
            assert (await command("online", revision=revision)).status_code == 409
            assert agent.state.slot_mode == "offline"
            assert (await command("online")).status_code == 200
            assert agent.state.slot_mode == "online"
            agent.state.inflight_requests = 1
            await command("offline")
            assert agent.state.slot_mode == "offline"
            assert events == ["load", "warmup"]
            agent.state.inflight_requests = 0
            await command("offline")
            await engine.task
            await command("offline")
            assert events == ["load", "warmup", "release"]
            assert (await client.get("/health")).json()["engine_phase"] == "Released"
            metrics = (await client.get("/metrics")).text
            for stage in ("loading", "warming", "releasing"):
                assert 'agent_engine_stage_seconds_count{result="success",stage="' + stage + '"} 1.0' in metrics

    asyncio.run(exercise())


def test_release_requires_consecutive_idle_samples(agent, monkeypatch):
    samples = iter([(10, ""), (10, "7"), (12, ""), (51, ""), (10, ""), (9, ""), (8, "")])
    monkeypatch.setattr(agent.engine, "sample", lambda: next(samples))

    async def skip_sleep(_):
        pass

    monkeypatch.setattr(asyncio, "sleep", skip_sleep)
    asyncio.run(agent.engine.run(False))
    assert agent.engine.phase == "Released" and agent.engine.used == 8


def test_missing_telemetry_fails_closed(agent, monkeypatch):
    def missing():
        raise OSError("no GPU")

    monkeypatch.setattr(agent.engine, "sample", missing)
    for online in (False, True):
        asyncio.run(agent.engine.run(online))
        assert agent.engine.phase == "Failed"
        assert agent.state.slot_mode == "offline"


def test_wrong_physical_device(agent, monkeypatch):
    monkeypatch.setattr("subprocess.run", lambda *a, **kw: SimpleNamespace(stdout="wrong,10,16000"))
    with pytest.raises(ValueError):
        agent.engine.sample()


def test_warmup_failure_never_enables_traffic(agent, monkeypatch):
    async def loaded():
        pass

    async def fail():
        raise ValueError("wrong model")

    monkeypatch.setattr(agent.engine, "load", loaded)
    monkeypatch.setattr(agent.engine, "warmup", fail)
    asyncio.run(agent.engine.run(True))
    assert agent.engine.phase == "Failed" and agent.state.slot_mode == "offline"


def test_real_cpu_child_lifecycle(agent, monkeypatch):
    engine = agent.engine
    # A tiny local server substitutes for vLLM. Device evidence is supplied separately.
    import socket
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    engine.url = f"http://127.0.0.1:{port}"
    engine.argv = [sys.executable, "-c", """
import os, sys
from http.server import HTTPServer, BaseHTTPRequestHandler
assert os.environ["CUDA_VISIBLE_DEVICES"] == sys.argv[2]
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"data":[{"id":"model"}],"choices":[{}]}')
    do_POST = do_GET
HTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
""", str(port), UUID]
    engine.timeout = 10
    monkeypatch.setattr(engine, "sample", lambda: (0, ""))
    monkeypatch.setattr(engine, "verify_workers", lambda: None)
    if os.name == "nt":
        def signal_group(pid, sig):
            assert pid == engine.proc.pid
            engine.proc.terminate() if sig else None
            if not sig and engine.proc.returncode is not None:
                raise ProcessLookupError()
        monkeypatch.setattr(os, "killpg", signal_group, raising=False)

    async def exercise():
        try:
            await engine.run(True)
            assert engine.phase == "Ready"
            proc = engine.proc
            await engine.run(False)
            assert engine.phase == "Released" and proc.returncode is not None
        finally:
            if engine.proc and engine.proc.returncode is None:
                engine.proc.terminate()
                await engine.proc.wait()

    asyncio.run(exercise())


def test_withdraw_during_load(agent, monkeypatch):
    engine = agent.engine

    async def exercise():
        entered = asyncio.Event()
        finish = asyncio.Event()

        async def load():
            entered.set()
            await finish.wait()

        async def unexpected():
            pytest.fail("withdrawn startup reached warmup")

        monkeypatch.setattr(engine, "load", load)
        monkeypatch.setattr(engine, "warmup", unexpected)
        engine.request(True, agent.state)
        await entered.wait()
        engine.request(False, agent.state)
        finish.set()
        await engine.task
        assert agent.state.slot_mode == "offline" and engine.phase == "Failed"

    asyncio.run(exercise())


def test_worker_group_identity(agent, monkeypatch):
    engine = agent.engine
    engine.proc = SimpleNamespace(pid=123, returncode=None)
    monkeypatch.setattr(engine, "sample", lambda: (512, "456"))
    monkeypatch.setattr(os, "getpgid", lambda pid: 999, raising=False)
    with pytest.raises(RuntimeError):
        engine.verify_workers()
    monkeypatch.setattr(os, "getpgid", lambda pid: 123)
    engine.verify_workers()
