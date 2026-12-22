import asyncio
from types import SimpleNamespace

import httpx
import pytest

from runners.cluster.run_routing_comparison import candidates, compare, payload, request, summarize


def test_eligible_nodes_and_prefix_trace():
    nodes = [dict(endpoint=dict(node_id=name, gpu_model="gpu"), healthy=True, ready=True,
                  serving_mode="online", served_models=["demo"], vram_total_gb=40) for name in ("a", "b")]
    assert set(candidates(nodes, "demo")) == {"a", "b"}
    nodes[1]["model_deployments"] = {"demo": {"required_vram_gb": 60}}
    with pytest.raises(ValueError, match="REQUIRES_CLUSTER"):
        candidates(nodes, "demo")
    args = SimpleNamespace(model="demo", repeats=128, tokens=64)
    assert payload(args, 0) == payload(args, 0)
    assert payload(args, 0)["messages"][0]["content"][:512] != payload(args, 1)["messages"][0]["content"][:512]


def test_cache_reporting_is_independent_of_routing():
    rows = [dict(node="a", prefix=1, sent_ms=i, output_tokens=20, ttft_ms=i,
                 cached_tokens=None, error=None) for i in range(2)]
    assert summarize(rows, 2, None)["usd_per_million_output_tokens"] is None
    missing = summarize(rows, 2, 3.6)
    assert missing["same_node"] == 1
    assert missing["requests_with_cached_tokens"] is None
    rows[0]["cached_tokens"] = 0
    rows[1]["cached_tokens"] = 8
    result = summarize(rows + [{"error": "http"}], 2, 3.6)
    assert result["requests_with_cached_tokens"] == 1
    assert result["reported_cached_tokens"] == 8
    assert result["output_tokens_per_s"] == 20
    assert result["usd_per_million_output_tokens"] == pytest.approx(50)
    assert result["failure_rate"] == pytest.approx(1 / 3)
    failed = summarize([{"error": "timeout"}], 2, 3.6)
    assert failed["ttft_ms"]["p95"] is None and failed["usd_per_million_output_tokens"] is None


@pytest.mark.parametrize("end, expected", [
    ("", "missing_done"),
    ('data: {"error":{"message":"failed"}}\n\n', "upstream"),
    ('data: {"choices":[{"delta":{"content":"more"}}]}\n\ndata: [DONE]\n\n', "missing_usage_or_delta"),
    ("data: [DONE]\n\n", None),
])
def test_response_accounting(end, expected):
    def reply(req):
        assert req.headers["X-Routing-Policy"] == "least-conn"
        return httpx.Response(200, headers={"X-Selected-Node": "a", "X-Routing-Policy": "least-conn"},
                              text='data: {"choices":[{"delta":{"reasoning":"step"}}]}\n\n'
                                   'data: {"usage":{"prompt_tokens":8,"completion_tokens":2,'
                                   '"prompt_tokens_details":{"cached_tokens":4}}}\n\n' + end)

    async def send():
        async with httpx.AsyncClient(base_url="http://test", transport=httpx.MockTransport(reply)) as client:
            return await request(client, {}, 0, "least-conn")

    row = asyncio.run(send())
    assert row["error"] == expected
    if not expected:
        assert row["cached_tokens"] == 4 and row["ttft_ms"] >= 0


def test_reject_mismatched_comparisons():
    reports = [dict(settings=dict(policy=p, cache="cold", requests=1), nodes={}, checks_passed=True,
                    rows=[dict(index=0, due_ms=0, prefix=0, prompt_tokens=20, output_tokens=10)], summary={})
               for p in ("auto", "round-robin", "least-conn")]
    assert len(compare(reports)) == 3
    reports[1]["rows"][0]["prompt_tokens"] += 1
    with pytest.raises(ValueError, match="token counts differ"):
        compare(reports)
    reports[1]["checks_passed"] = False
    with pytest.raises(ValueError, match="incomplete run"):
        compare(reports)


def test_mixed_trace():
    from runners.cluster.run_routing_comparison import trace_for

    args = SimpleNamespace(requests=100, prefixes=3, repeats=300, short_repeats=10, tokens=16, model="demo")
    trace = trace_for(args)
    assert trace == trace_for(args)
    assert sum(k == "short" for k, _ in trace) == 70
    assert [i for k, i in trace if k == "long"] == [0, 1, 2] * 10
    assert len(payload(args, 0, "short")["messages"][0]["content"]) < len(
        payload(args, 0, "long")["messages"][0]["content"])


def test_ablation_requires_baseline_and_unique_factor():
    reports = [dict(settings=dict(policy="auto", omit=factor, requests=1), nodes={}, checks_passed=True,
                    rows=[dict(index=0, due_ms=0, prefix=0, prompt_tokens=20, output_tokens=10)], summary={})
               for factor in ("", "prefix", "queue")]
    assert set(compare(reports)) == {"auto", "auto-prefix", "auto-queue"}
    with pytest.raises(ValueError):
        compare(reports[1:])
    with pytest.raises(ValueError):
        compare(reports + reports[:1])


def test_local_feedback_ablation():
    from runners.cluster.run_routing_comparison import factor_value

    score = dict(observed_running=1, local_inflight=4, running=4)
    assert factor_value(score, "local") == 3
    assert factor_value(dict(score, running=1), "local") == 0
    with pytest.raises(ValueError, match="invalid local"):
        factor_value(dict(score, running=5), "local")
    with pytest.raises(ValueError, match="missing local"):
        factor_value({}, "local")


def test_kv_ablation_needs_measured_pressure():
    def report(omit, kv):
        score = dict(kv=kv, rtt=1, queue=0, price=1, prefill=1, prefix_discount=0, total=3 + kv,
                     kv_usage=0.8 if kv else 0, kv_observed=True, real_gpu=True, rtt_source="http_health")
        row = dict(index=0, due_ms=0, prefix=1, node="a", prompt_tokens=10, output_tokens=4,
                   route_score=str(3 + kv), candidates=[dict(score, node=n) for n in "ab"])
        return dict(settings=dict(require_telemetry=True, requests=1, policy="auto", omit=omit),
                    checks_passed=True, nodes={"a": {}, "b": {}}, summary={}, rows=[row])

    baseline, disabled = report("", 6.25), report("kv", 0)
    assert set(compare([baseline, disabled])) == {"auto", "auto-kv"}
    with pytest.raises(ValueError, match="never active"):
        compare([report("", 0), disabled])
    with pytest.raises(ValueError, match="still active"):
        compare([baseline, report("kv", 6.25)])
    mixed = report("kv", 0)
    mixed["rows"][0]["candidates"][1]["rtt_source"] = "tcp_info"
    with pytest.raises(ValueError, match="mixed RTT"):
        compare([baseline, mixed])
    for field in ("real_gpu", "kv_observed", "load_observed", "metrics_valid"):
        bad = report("kv", 0)
        bad["rows"][0]["candidates"][1][field] = False
        with pytest.raises(ValueError, match="missing device"):
            compare([baseline, bad])
