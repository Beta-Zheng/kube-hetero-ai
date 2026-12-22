"""Contract tests for the backend/liveness semantics of hetero-node-agent.

The control plane (GPUAllocation controller, gateway) depends on these three facts:

1. /health is liveness: it answers 200 even while the backend is offline.
2. An offline backend is not routable, both at the gateway (serving_mode in /health) and at the agent
   itself (/v1/chat/completions -> 503).
3. An elastic backend boots in DEFAULT_SERVING_MODE, so an agent restart cannot re-advertise a backend.

Run: python -m pytest test_hetero_node_agent.py   (or: python test_hetero_node_agent.py)
"""

import importlib
import os
import sys
from pathlib import Path

AGENT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(AGENT_DIR))

_BASE_ENV = {
    "AGENT_MODE": "mock",
    "NODE_ID": "test-backend",
    "DEFAULT_SERVING_MODE": "online",
    "UPSTREAM_VLLM_URL": "",
    "MOCK_MAX_RUNNING": "0",
    "MOCK_WARMUP_SECONDS": "0",
    "MOCK_PREFIX_DISCOUNT": "0",
    "MOCK_KV_CAPACITY_TOKENS": "0",
    "MOCK_TPOT_SLOPE_MS": "0",
}


def _load_agent(**env_overrides):
    """Import the module fresh with the given DEFAULT_SERVING_MODE."""
    os.environ.update(_BASE_ENV)
    os.environ.update(env_overrides)
    from prometheus_client import REGISTRY

    # The module registers Prometheus collectors at import time; a second import would panic.
    for collector in list(REGISTRY._collector_to_names):
        REGISTRY.unregister(collector)
    sys.modules.pop("hetero_node_agent", None)
    return importlib.import_module("hetero_node_agent")


def test_serving_contract_migration(monkeypatch):
    import pytest
    from fastapi.testclient import TestClient

    monkeypatch.setenv("DEFAULT_SLOT_MODE", "offline")
    with pytest.raises(ValueError, match="DEFAULT_SERVING_MODE"):
        _load_agent()
    monkeypatch.delenv("DEFAULT_SLOT_MODE")
    mod = _load_agent(DEFAULT_SERVING_MODE="offline")
    client = TestClient(mod.app)
    assert client.post("/admin/slot_state", json={}).status_code == 404
    assert client.post("/admin/backend_state", json={"slot_mode": "online"}).status_code == 422
    health = client.get("/health")
    assert health.status_code == 200 and health.json()["serving_mode"] == "offline"
    assert "slot_mode" not in health.json()


def test_drain_counts_response_lifetime_and_cancellation():
    import asyncio

    mod = _load_agent()

    async def exercise():
        entered = asyncio.Event()

        async def streaming(scope, receive, send):
            entered.set()
            await asyncio.Event().wait()

        scope = {"type": "http", "path": "/v1/chat/completions"}
        middleware = mod.InferenceDrain(streaming)
        task = asyncio.create_task(middleware(scope, None, None))
        await asyncio.wait_for(entered.wait(), 3)
        await mod.update_backend_state(mod.BackendStatePatch(serving_mode="offline"))
        import json
        health = await mod.health()
        assert health.status_code == 200 and json.loads(health.body)["inflight_requests"] == 1
        sent = []

        async def send(message):
            sent.append(message)

        await middleware(scope, None, send)
        assert sent[0]["status"] == 503
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert mod.state.inflight_requests == 0

    asyncio.run(exercise())


def _client(module):
    from fastapi.testclient import TestClient

    return TestClient(module.app)


def test_always_on_backend_boots_online_and_serves():
    mod = _load_agent(DEFAULT_SERVING_MODE="online")
    c = _client(mod)
    health = c.get("/health")
    assert health.status_code == 200
    assert health.json()["serving_mode"] == "online" and health.json()["ready"] is True
    assert c.get("/ready").status_code == 200


def test_elastic_backend_boots_offline_fail_closed():
    mod = _load_agent(DEFAULT_SERVING_MODE="offline")
    c = _client(mod)
    health = c.get("/health")
    # Liveness must not depend on backend ownership: 200 even though the backend is offline.
    assert health.status_code == 200
    body = health.json()
    assert body["serving_mode"] == "offline" and body["ready"] is False
    assert "offline" in body["not_ready_reason"]
    # ...but nothing is served from it.
    assert c.get("/ready").status_code == 503
    chat = c.post(
        "/v1/chat/completions",
        json={"model": mod.cfg.served_models[0], "messages": [{"role": "user", "content": "hi"}], "max_tokens": 4},
    )
    assert chat.status_code == 503


def test_health_stays_200_across_mode_transitions():
    """Regression: setting the backend offline used to turn /health into 503."""
    mod = _load_agent(DEFAULT_SERVING_MODE="online")
    c = _client(mod)
    for mode in ("offline", "sleeping", "online"):
        assert c.post("/admin/backend_state", json={"serving_mode": mode}).status_code == 200
        health = c.get("/health")
        assert health.status_code == 200, f"/health must be liveness, got {health.status_code} in {mode}"
        assert health.json()["serving_mode"] == mode
        assert health.json()["ready"] is (mode == "online")
        assert c.get("/ready").status_code == (200 if mode == "online" else 503)


def test_health_exposes_identity_the_gateway_routes_on():
    mod = _load_agent(NODE_ID="moark-c500-elastic-1", GPU_MODEL="MetaX-C500-64G", VENDOR="metax")
    body = _client(mod).get("/health").json()
    assert body["node_id"] == "moark-c500-elastic-1"
    assert body["gpu_model"] == "MetaX-C500-64G" and body["vendor"] == "metax"
    assert isinstance(body["served_models"], list) and body["served_models"]


def test_invalid_default_serving_mode_fails_fast():
    import pytest

    with pytest.raises(ValueError, match="DEFAULT_SERVING_MODE"):
        _load_agent(DEFAULT_SERVING_MODE="broken")
    # Restore valid env so subsequent tests or imports stay clean.
    os.environ["DEFAULT_SERVING_MODE"] = "online"


def test_proxy_stream_preserves_upstream_error_status_and_handles_timeouts():
    import httpx

    mod = _load_agent(UPSTREAM_VLLM_URL="http://upstream.invalid")

    def _mock_transport(handler):
        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    with _client(mod) as c:
        # MockTransport returning 429 on streaming request should propagate 429, not 200.
        mod.upstream_client = _mock_transport(
            lambda req: httpx.Response(429, json={"error": "rate limited"})
        )
        r = c.post(
            "/v1/chat/completions",
            json={"model": "qwen", "messages": [{"role": "user", "content": "hi"}], "stream": True},
        )
        assert r.status_code == 429
        assert r.json()["error"] == "rate limited"

        # TimeoutException should map to 504 Gateway Timeout.
        def _timeout_handler(req):
            raise httpx.ReadTimeout("timed out", request=req)

        mod.upstream_client = _mock_transport(_timeout_handler)
        r_timeout = c.post(
            "/v1/chat/completions",
            json={"model": "qwen", "messages": [{"role": "user", "content": "hi"}], "stream": False},
        )
        assert r_timeout.status_code == 504

        # ConnectError / RequestError should map to 502 Bad Gateway.
        def _conn_err_handler(req):
            raise httpx.ConnectError("refused", request=req)

        mod.upstream_client = _mock_transport(_conn_err_handler)
        r_err = c.post(
            "/v1/chat/completions",
            json={"model": "qwen", "messages": [{"role": "user", "content": "hi"}], "stream": True},
        )
        assert r_err.status_code == 502


def test_pure_get_routes_do_not_amplify_hardware_collection():
    mod = _load_agent(DEFAULT_SERVING_MODE="online", UPSTREAM_VLLM_URL="")
    calls = 0

    class CountingCollector(mod.BaseHardwareCollector):
        def collect(self, cfg, state):
            nonlocal calls
            calls += 1
            return mod.HardwareSample(0.42, 16 * mod.GIB, 64 * mod.GIB, 180.0)

    mod.collector = CountingCollector()
    mod._last_sample = None
    mod._last_sample_ts = 0.0

    with _client(mod) as c:
        # lifespan startup runs refresh_metrics() exactly once.
        assert calls == 1
        # Pure-read GET /health and GET /admin/backend_state must NOT trigger extra collect() calls.
        for _ in range(5):
            assert c.get("/health").status_code == 200
            st = c.get("/admin/backend_state")
            assert st.status_code == 200
            assert st.json()["gpu_util_ratio"] == 0.42
        assert calls == 1

        # Rapid /metrics scrapes within HARDWARE_SAMPLE_TTL_S reuse the cached snapshot.
        for _ in range(4):
            assert c.get("/metrics").status_code == 200
        assert calls == 1


def test_mock_reports_cumulative_usage():
    import json

    mod = _load_agent()
    with _client(mod) as client:
        response = client.post("/v1/chat/completions", json={
            "model": mod.cfg.served_models[0],
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 3, "stream": True,
            "stream_options": {"include_usage": True, "continuous_usage_stats": True},
        })
    assert response.status_code == 200
    chunks = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: {")]
    counts = [chunk["usage"]["completion_tokens"] for chunk in chunks if chunk.get("usage")]
    assert len(counts) > 1
    assert counts[:-1] == list(range(1, counts[-1] + 1))


def test_deployments_only_describe_served_models(monkeypatch):
    monkeypatch.setenv("SERVED_MODELS", "vision,bad")
    monkeypatch.setenv(
        "MODEL_DEPLOYMENTS",
        '{"vision":{"required_vram_gb":28,"offload":"cpu","quantization":"Q4","tpot_ms":11.0,"prefill_ms_per_tok":0.062},'
        '"bad":{"required_vram_gb":-1},"other":{"required_vram_gb":16}}',
    )
    mod = _load_agent()
    response = _client(mod).get("/health")
    assert response.status_code == 200
    assert response.json()["model_deployments"] == {
        "vision": {
            "required_vram_gb": 28,
            "offload": "cpu",
            "quantization": "Q4",
            "tpot_ms": 11.0,
            "prefill_ms_per_tok": 0.062,
        }
    }

    # 非正或非数字时延覆盖应被忽略，不影响显存声明生效。
    monkeypatch.setenv("SERVED_MODELS", "m1")
    monkeypatch.setenv("MODEL_DEPLOYMENTS", '{"m1":{"required_vram_gb":36,"tpot_ms":-5,"prefill_ms_per_tok":"bad"}}')
    mod2 = _load_agent()
    resp2 = _client(mod2).get("/health")
    assert resp2.status_code == 200
    assert resp2.json()["model_deployments"] == {
        "m1": {"required_vram_gb": 36, "offload": "", "quantization": ""}
    }


def test_node_load_is_independent_of_model_alias_count():
    import math

    mod = _load_agent(SERVED_MODELS="a,b,c", UPSTREAM_VLLM_URL="http://engine")
    labels = (mod.cfg.node_id, mod.cfg.gpu_model, mod.cfg.vendor, mod.cfg.mode)
    mod._sync_upstream_vllm_metrics("vllm:num_requests_running 4\nvllm:num_requests_waiting 2")
    assert mod.NODE_RUNNING.labels(*labels)._value.get() == 4
    assert mod.NODE_WAITING.labels(*labels)._value.get() == 2
    mod._sync_upstream_vllm_metrics("vllm:num_requests_running 0")
    assert mod.NODE_RUNNING.labels(*labels)._value.get() == 0
    assert math.isnan(mod.NODE_WAITING.labels(*labels)._value.get())
    mod.cfg.upstream_vllm_url = ""
    mod.state.model_running = {"a": 1, "b": 3, "c": 2}
    mod._apply_state_metrics()
    assert mod.NODE_RUNNING.labels(*labels)._value.get() == 6


def test_sync_upstream_vllm_metrics_supports_v1_kv_cache_name():
    mod = _load_agent(SERVED_MODELS="qwen", UPSTREAM_VLLM_URL="")
    prom_v1 = "\n".join([
        'vllm:num_requests_running{model_name="qwen"} 3',
        'vllm:num_requests_waiting{model_name="qwen"} 1',
        'vllm:kv_cache_usage_perc{model_name="qwen"} 0.82',
    ])
    mod._sync_upstream_vllm_metrics(prom_v1)
    labels = (mod.cfg.node_id, mod.cfg.gpu_model, "qwen")
    assert mod.VLLM_RUNNING.labels(*labels)._value.get() == 3.0
    assert mod.VLLM_WAITING.labels(*labels)._value.get() == 1.0
    assert mod.VLLM_KV_USAGE.labels(*labels)._value.get() == 0.82

    # 兼容旧版指标名及下划线形式，多行同时出现时取最大值。
    prom_mixed = "\n".join([
        'vllm:gpu_cache_usage_perc{model_name="qwen"} 0.35',
        'vllm_kv_cache_usage_perc{model_name="qwen"} 0.64',
    ])
    mod._sync_upstream_vllm_metrics(prom_mixed)
    assert mod.VLLM_KV_USAGE.labels(*labels)._value.get() == 0.64


def test_proxy_metrics_do_not_mix_hardware_and_engine_samples(monkeypatch):
    import httpx
    import math

    mod = _load_agent(SERVED_MODELS="qwen", UPSTREAM_VLLM_URL="http://engine")
    labels = (mod.cfg.node_id, mod.cfg.gpu_model, "qwen")
    calls = []

    def upstream(req):
        calls.append(req.url.path)
        if req.url.path == "/metrics":
            if calls.count("/metrics") > 1:
                return httpx.Response(503)
            return httpx.Response(200, text='vllm:kv_cache_usage_perc{model="test model"} 0.84 123456\\n')
        return httpx.Response(200, json={})

    with _client(mod) as client:
        async def fetch(url, **kwargs):
            req = httpx.Request("GET", url)
            response = upstream(req)
            response.request = req
            return response

        monkeypatch.setattr(mod.upstream_client, "get", fetch)
        assert client.get("/health").json()["proxy_enabled"]
        assert "/metrics" not in calls
        assert client.get("/metrics").status_code == 200
        assert calls.count("/metrics") == 1
        mod.refresh_metrics()
        kv = mod.VLLM_KV_USAGE.labels(*labels)
        assert kv._value.get() == 0.84
        for invalid in ("", "NaN", "+Inf", "-1", "1.1"):
            mod._sync_upstream_vllm_metrics("vllm:kv_cache_usage_perc " + invalid)
            assert math.isnan(kv._value.get())
        mod._sync_upstream_vllm_metrics("vllm:kv_cache_usage_perc 0")
        assert kv._value.get() == 0
        assert client.get("/metrics").status_code == 503
        health = client.get("/health")
        assert health.status_code == 200 and health.json()["ready"]


def test_hardware_fallback_is_marked_as_simulated(monkeypatch):
    mod = _load_agent(AGENT_MODE="metax", UPSTREAM_VLLM_URL="")

    def unavailable(*args, **kwargs):
        raise OSError("mx-smi unavailable")

    monkeypatch.setattr(mod.subprocess, "check_output", unavailable)
    assert mod.refresh_metrics().simulated
    labels = (mod.cfg.node_id, mod.cfg.gpu_model, mod.cfg.vendor, mod.cfg.mode)
    assert mod.HETERO_GPU_REAL.labels(*labels)._value.get() == 0


def test_mock_warmup_window_blocks_serving_until_ready():
    import time

    mod = _load_agent(DEFAULT_SERVING_MODE="offline", MOCK_WARMUP_SECONDS="0.25")
    c = _client(mod)
    assert c.post("/admin/backend_state", json={"serving_mode": "online"}).status_code == 200
    h = c.get("/health")
    assert h.status_code == 200
    assert h.json()["serving_mode"] == "online" and h.json()["ready"] is False
    assert "loading" in h.json()["not_ready_reason"]
    chat = c.post("/v1/chat/completions", json={"model": mod.cfg.served_models[0], "messages": [{"role": "user", "content": "hi"}], "max_tokens": 2})
    assert chat.status_code == 503
    time.sleep(0.3)
    h2 = c.get("/health")
    assert h2.status_code == 200 and h2.json()["ready"] is True


def test_mock_injected_error_code_and_recovery():
    mod = _load_agent(DEFAULT_SERVING_MODE="online")
    c = _client(mod)
    assert c.post("/admin/backend_state", json={"injected_error_code": 503}).status_code == 200
    assert c.get("/health").status_code == 200
    assert c.get("/health").json()["ready"] is False
    chat = c.post("/v1/chat/completions", json={"model": mod.cfg.served_models[0], "messages": [{"role": "user", "content": "hi"}], "max_tokens": 2})
    assert chat.status_code == 503
    assert c.post("/admin/backend_state", json={"injected_error_code": 0}).status_code == 200
    assert c.get("/health").json()["ready"] is True


def test_mock_prefix_cache_reports_cached_tokens():
    mod = _load_agent(DEFAULT_SERVING_MODE="online", MOCK_PREFIX_DISCOUNT="0.7", SIM_RTT_MS="0", TPOT_MS="1")
    c = _client(mod)
    payload = {
        "model": mod.cfg.served_models[0],
        "messages": [{"role": "system", "content": "shared prefix " * 40}, {"role": "user", "content": "q1"}],
        "max_tokens": 2,
    }
    r1 = c.post("/v1/chat/completions", json=payload)
    assert r1.status_code == 200
    assert r1.json()["usage"]["prompt_tokens_details"]["cached_tokens"] == 0
    r2 = c.post("/v1/chat/completions", json=payload)
    assert r2.status_code == 200
    assert r2.json()["usage"]["prompt_tokens_details"]["cached_tokens"] > 0


def test_mock_max_running_tracks_real_waiting():
    import asyncio
    import httpx

    mod = _load_agent(DEFAULT_SERVING_MODE="online", MOCK_MAX_RUNNING="1", SIM_RTT_MS="80", TPOT_MS="10")

    async def exercise():
        transport = httpx.ASGITransport(app=mod.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            body = {"model": mod.cfg.served_models[0], "messages": [{"role": "user", "content": "hi"}], "max_tokens": 4}
            t1 = asyncio.create_task(client.post("/v1/chat/completions", json=body))
            t2 = asyncio.create_task(client.post("/v1/chat/completions", json=body))
            await asyncio.sleep(0.03)
            saw_waiting = mod.state.real_waiting >= 1
            r1, r2 = await asyncio.gather(t1, t2)
            assert r1.status_code == 200 and r2.status_code == 200
            assert saw_waiting
            assert mod.state.real_waiting == 0 and mod.state.active_requests == 0

    asyncio.run(exercise())
