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
    for name in ("SERVED_MODELS", "UPSTREAM_VLLM_URL", "AGENT_MODE", "DEFAULT_SERVING_MODE"):
        monkeypatch.setenv(name, "")
    for key, value in {
        "ENGINE_GPU_UUID": UUID, "ENGINE_ALLOCATION": "ns/test", "ENGINE_CONTROL_TOKEN": "test",
        "ENGINE_IDLE_MAX_MIB": "50", "ENGINE_ARGV": json.dumps([sys.executable, "-c", "pass"]),
    }.items():
        monkeypatch.setenv(key, value)
    async def skip_hardware():
        pass

    mod = _load_agent(AGENT_MODE="nvidia", DEFAULT_SERVING_MODE="offline",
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
            assert (await client.post("/admin/backend_state", json={"serving_mode": "online"})).status_code == 409
            assert (await command("online", key=b"wrong")).status_code == 403
            assert (await command("online", uuid="other")).status_code == 409
            revision = engine.revision
            assert (await command("online")).status_code == 200
            await engine.task
            assert (await command("online", revision=revision)).status_code == 409
            assert agent.state.serving_mode == "offline"
            assert (await command("online")).status_code == 200
            assert agent.state.serving_mode == "online"
            agent.state.inflight_requests = 1
            await command("offline")
            assert agent.state.serving_mode == "offline"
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
        assert agent.state.serving_mode == "offline"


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
    assert agent.engine.phase == "Failed" and agent.state.serving_mode == "offline"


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
        assert agent.state.serving_mode == "offline" and engine.phase == "Failed"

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


@pytest.mark.parametrize("confirmed", [True, False])
def test_sleep_after_drain(agent, monkeypatch, confirmed):
    engine = agent.engine
    engine.phase = "Ready"
    engine.sleep_limit = 100
    engine.proc = SimpleNamespace(pid=123, returncode=None)
    state = SimpleNamespace(serving_mode="online", inflight_requests=1)
    sleeping = False

    def serve(request):
        nonlocal sleeping
        if request.url.path == "/sleep":
            sleeping = confirmed
        elif request.url.path == "/wake_up":
            sleeping = False
        return httpx.Response(200, json={"is_sleeping": sleeping, "data": [{"id": "model"}], "choices": [{}]})

    client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: client(transport=httpx.MockTransport(serve), **kw))
    monkeypatch.setattr(engine, "sample", lambda: (75, "123"))
    monkeypatch.setattr(os, "getpgid", lambda pid: 123, raising=False)

    async def scenario():
        engine.request(False, state, sleep=True)
        assert state.serving_mode == "offline" and engine.task is None
        state.inflight_requests = 0
        engine.request(False, state, sleep=True)
        await engine.task
        if not confirmed:
            assert engine.phase == "Failed"
            return
        assert engine.phase == "Sleeping"
        engine.request(True, state)
        await engine.task
        assert engine.phase == "Ready" and state.serving_mode == "offline"
        engine.request(True, state)
        assert state.serving_mode == "online"

    asyncio.run(scenario())


def test_metax_exclusive_device_evidence(agent, monkeypatch):
    import subprocess
    e = agent.engine
    e.metax, e.probe, e.device = True, "probe", UUID.replace("GPU-", "MX-")
    evidence = dict(uuid=e.device, used_mib=20, total_mib=32000, exclusive=True, pids=[4, 5])

    def probe(argv, **kwargs):
        assert argv == ["probe", e.device]
        assert "ENGINE_CONTROL_TOKEN" not in kwargs["env"]
        return SimpleNamespace(stdout=json.dumps(evidence))

    monkeypatch.setattr(subprocess, "run", probe)
    assert e.sample() == (20, "4\n5")
    for key, bad in (("uuid", UUID), ("exclusive", False), ("pids", [0]), ("used_mib", -1)):
        original = evidence[key]
        evidence[key] = bad
        with pytest.raises(ValueError):
            e.sample()
        evidence[key] = original


def test_batch_fencing_and_handoff(agent, monkeypatch):
    e = agent.engine
    e.batch_argv = ["local"]
    e.batch_token = "batch-secret"
    started = asyncio.Event()
    exited = asyncio.Event()
    killed = asyncio.Event()

    async def wait():
        await exited.wait()
        e.batch_proc.returncode = 0

    async def start():
        e.batch_proc = SimpleNamespace(pid=100, returncode=None, wait=wait)
        e.batch_ready = True
        started.set()

    def kill(pid, sig):
        assert pid == 100
        if sig:
            killed.set()
        else:
            raise ProcessLookupError

    async def idle(**kw):
        assert exited.is_set()

    monkeypatch.setattr(e, "start_batch", start)
    monkeypatch.setattr(e, "idle", idle)
    monkeypatch.setattr(os, "killpg", kill, raising=False)
    real = httpx.AsyncClient
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json={"choices": ["ok"]}))
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real(transport=transport, **kw))

    async def scenario():
        async with real(transport=httpx.ASGITransport(app=agent.app), base_url="http://agent") as client:
            async def cmd(mode):
                raw = json.dumps(dict(mode=mode, pod_uid="new", allocation=e.owner,
                                      device_uuid=e.device, revision=e.revision)).encode()
                response = await client.post("/admin/engine", content=raw, headers={
                    "X-Engine-Signature": hmac.digest(e.token.encode(), raw, "sha256").hex()})
                response.raise_for_status()

            async def infer(pod):
                return (await client.post("/batch/v1/chat/completions", json={}, headers={
                    "Authorization": "Bearer batch-secret", "X-Batch-Pod": pod})).status_code

            await cmd("batch")
            await started.wait()
            assert await infer("old") == 503
            assert await infer("new") == 200
            await cmd("online")
            await killed.wait()
            assert await infer("new") == 503
            await cmd("online")
            assert e.task is None and e.batch_pod == "new" and agent.state.serving_mode == "offline"
            exited.set()
            await e.batch_task
            assert not e.batch_pod and not e.batch_proc

    asyncio.run(asyncio.wait_for(scenario(), 5))


@pytest.mark.skipif(os.name != "posix", reason="Linux process group handoff")
def test_real_process_handoff_with_mock_gpu(agent, monkeypatch, tmp_path):
    """Start two local HTTP processes sequentially, with a fake GPU PID probe."""
    import socket

    def free_port():
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]

    e = agent.engine
    server = tmp_path / "mock.py"
    server.write_text("""
import sys
from http.server import HTTPServer, BaseHTTPRequestHandler

class API(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"data":[{"id":"model"}],"choices":[{}]}')

    do_POST = do_GET

HTTPServer(("127.0.0.1", int(sys.argv[1])), API).serve_forever()
""", encoding="utf8")
    port = free_port()
    e.batch_url = f"http://127.0.0.1:{port}"
    e.batch_argv = [sys.executable, str(server), str(port)]
    e.batch_token = "key"
    e.timeout = 10

    def sample():
        procs = [p for p in (e.proc, e.batch_proc) if p and p.returncode is None]
        assert len(procs) <= 1
        return (500, str(procs[0].pid)) if procs else (0, "")

    monkeypatch.setattr(e, "sample", sample)

    async def scenario():
        try:
            e.request_batch("one", agent.state)
            while not e.batch_ready:
                assert not e.batch_task.done()
                await asyncio.sleep(.05)
            batch_pid = e.batch_proc.pid
            e.request(True, agent.state)
            await e.batch_task
            assert e.batch_pod == "" and e.batch_proc is None
            with pytest.raises(ProcessLookupError):
                os.killpg(batch_pid, 0)
            online_port = free_port()
            e.url = f"http://127.0.0.1:{online_port}"
            e.argv = [sys.executable, str(server), str(online_port)]
            e.request(True, agent.state)
            await e.task
            assert e.phase == "Ready"
            e.request(True, agent.state)
            assert agent.state.serving_mode == "online"
            e.request(False, agent.state)
            await e.task
            assert e.phase == "Released" and sample() == (0, "")
        finally:
            await e.close()

    asyncio.run(asyncio.wait_for(scenario(), 30))


def test_sglang_memory_saver_lifecycle(monkeypatch):
    import socket
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import threading

    for name in ("SERVED_MODELS", "UPSTREAM_VLLM_URL", "AGENT_MODE", "DEFAULT_SERVING_MODE"):
        monkeypatch.setenv(name, "")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    calls = []
    mem_state = {"used": 18000}

    class SGLangMock(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            calls.append(self.path)
            if self.path == "/release_memory_occupation":
                mem_state["used"] = 600
            elif self.path == "/resume_memory_occupation":
                mem_state["used"] = 18000
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"choices":[{"message":{"content":"ok"}}]}')

        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"data":[{"id":"model"}]}')

        def log_message(self, *args):
            pass

    srv = HTTPServer(("127.0.0.1", port), SGLangMock)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        for key, value in {
            "ENGINE_GPU_UUID": UUID,
            "ENGINE_ALLOCATION": "ns/test",
            "ENGINE_CONTROL_TOKEN": "test",
            "ENGINE_IDLE_MAX_MIB": "50",
            "ENGINE_SLEEP_MAX_MIB": "1024",
            "ENGINE_BACKEND": "sglang",
            "ENGINE_ARGV": json.dumps([sys.executable, "-m", "sglang.launch_server",
                                       "--host", "127.0.0.1", "--port", str(port),
                                       "--enable-memory-saver"]),
        }.items():
            monkeypatch.setenv(key, value)
        mod = _load_agent(AGENT_MODE="nvidia", DEFAULT_SERVING_MODE="offline",
                          SERVED_MODELS="model", UPSTREAM_VLLM_URL=f"http://127.0.0.1:{port}")
        e = mod.engine
        assert e.backend == "sglang"
        assert e.snapshot()["engine_backend"] == "sglang"
        assert "VLLM_SERVER_DEV_MODE" not in e.child_env()

        e.proc = SimpleNamespace(pid=os.getpid(), returncode=None)
        e.phase = "Ready"
        monkeypatch.setattr(e, "sample", lambda: (mem_state["used"], str(os.getpid())))
        monkeypatch.setattr(e, "verify_workers", lambda: None)
        if os.name == "nt":
            monkeypatch.setattr(os, "getpgid", lambda pid: pid, raising=False)

        async def fast_sleep(_):
            pass

        monkeypatch.setattr(asyncio, "sleep", fast_sleep)

        asyncio.run(e.run(False, "Suspending"))
        assert e.phase == "Sleeping"
        assert calls == ["/release_memory_occupation"]

        asyncio.run(e.run(True, "Waking"))
        assert e.phase == "Ready"
        assert calls == ["/release_memory_occupation", "/resume_memory_occupation", "/v1/chat/completions"]
    finally:
        srv.shutdown()
        srv.server_close()


def test_sglang_requires_memory_saver_flag(monkeypatch):
    for name in ("SERVED_MODELS", "UPSTREAM_VLLM_URL", "AGENT_MODE", "DEFAULT_SERVING_MODE"):
        monkeypatch.setenv(name, "")
    for key, value in {
        "ENGINE_GPU_UUID": UUID,
        "ENGINE_ALLOCATION": "ns/test",
        "ENGINE_CONTROL_TOKEN": "test",
        "ENGINE_IDLE_MAX_MIB": "50",
        "ENGINE_SLEEP_MAX_MIB": "1024",
        "ENGINE_BACKEND": "sglang",
        "ENGINE_ARGV": json.dumps([sys.executable, "-m", "sglang.launch_server",
                                   "--host", "127.0.0.1", "--port", "8102"]),
    }.items():
        monkeypatch.setenv(key, value)
    with pytest.raises(ValueError, match="--enable-memory-saver"):
        _load_agent(AGENT_MODE="nvidia", DEFAULT_SERVING_MODE="offline",
                    SERVED_MODELS="model", UPSTREAM_VLLM_URL="http://127.0.0.1:8102")
