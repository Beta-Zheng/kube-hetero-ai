import asyncio
from types import SimpleNamespace

import httpx
import pytest

from runners.cluster import run_a100_e3_colocation as e3
from runners.cluster import run_e4_kueue_5stage as e4
from runners.cluster import run_e6_failover as e6
from engine_metadata import engine_flags
from runners.cluster.run_gce_gateway_audit_gemma4 import reconcile
from runners.cluster.run_routing_comparison import complete_trace


def test_metadata_filters_secrets():
    argv = ["--api-key", "secret", "--port=123", "--served-model-name", "model", "--enforce-eager"]
    assert engine_flags(argv, 123, "model") == {"enforce_eager": True}
    with pytest.raises(ValueError):
        engine_flags(argv, 124, "model")


def test_fallback_score():
    row = dict(node="b", route_score="2.00",
               candidates=[dict(node=name, running=n, waiting=0, total=n) for n, name in enumerate("ab", 1)])
    assert complete_trace(row, "ab", "least-conn")
    row["route_score"] = "1.00"
    assert not complete_trace(row, "ab", "least-conn")


def test_same_total_does_not_prove_settlement():
    usage = dict(prompt_tokens=3, completion_tokens=2, total_tokens=5)
    rows = [dict(request_id="a", status=200, done=True, aborted_by_client=False, usage=usage),
            dict(request_id="b", status=200, done=False, aborted_by_client=True, case="content_disconnect")]
    pg = [dict(request_id=k, status_code=499 if cut else 200, disconnected=cut,
               settlement_state="SETTLED", charged_tokens=5, **usage) for k, cut in (("a", False), ("b", True))]
    acct = dict(frozen=0, pending=0, used=10, balance=90)
    assert reconcile(rows, pg, acct, 100)["zero_diff_ok"]
    for change in (dict(request_id="a"), dict(request_id="x"), dict(disconnected=False),
                   dict(charged_tokens=None), dict(status_code=200), dict(settlement_state="UNKNOWN")):
        assert not reconcile(rows, [pg[0], {**pg[1], **change}], acct, 100)["zero_diff_ok"]
    assert not reconcile(rows, pg, dict(acct, pending=1), 100)["zero_diff_ok"]
    rows[0]["usage"] = dict(usage, prompt_tokens=4)
    assert not reconcile(rows, pg, acct, 100)["zero_diff_ok"]


def test_colocation_counts_drain(tmp_path, monkeypatch):
    async def send(client, model, prompt, tokens):
        if prompt.startswith("Offline"):
            await asyncio.sleep(0.03)
        return dict(status=200, done=True, usage=dict(prompt_tokens=64, completion_tokens=tokens), elapsed_ms=1, ttft_ms=1)

    monkeypatch.setattr(e3, "sample_gpu", lambda: {})
    monkeypatch.setattr(e3, "send_completion", send)
    args = SimpleNamespace(group="B", online_url="http://test", offline_url="", model="m", offline_model="m",
                           online_rps=1, duration_s=1, offline_concurrency=1, online_prompt=64, offline_prompt=64,
                           online_tokens=5, offline_tokens=10, output=tmp_path / "run.json")
    result = asyncio.run(e3.run_group(args))
    assert result["valid"] and result["drain_s"] > 0
    assert result["total_output_tok_s"] == round(15 / result["duration_s"], 2)
    assert all(0 <= r["start_s"] <= r["end_s"] <= result["duration_s"] for r in result["offline_rows"])


def test_terminating_pod_is_active():
    pod = {"metadata": {"ownerReferences": [{"uid": "u"}], "deletionTimestamp": "now"},
           "status": {"phase": "Running"}}
    assert e4.active_pods([pod, dict(pod, status={"phase": "Failed"})], "u") == [pod]


def test_restore_after_wrong_inference_node(monkeypatch):
    scales = []
    args = SimpleNamespace(namespace="ns", lease_deployment="dep", gpu_allocation="allocation", offline_job="offline",
                           surge_replicas=4, node_id="a", agent_url="http://agent", gw_url="http://gw",
                           api_key="test", model="m")

    async def kube(ns, action, kind, *params):
        active = scales == [4]
        if action == "scale":
            scales.append(int(params[0].split("=")[1]))
        elif kind == "gpuallocation":
            spec = dict(leaseDeployment="dep", surgeReplicas=4, offlineJobLabel="test=y",
                        node={"registration": {"node_id": "a"}})
            return dict(spec=spec, status=dict(phase="Online" if active else "Offline", surgeJobUID="u"))
        elif kind == "jobs":
            return dict(items=[dict(metadata=dict(name="offline", uid="job"), spec=dict(suspend=active))])
        elif kind == "pods":
            return dict(items=[] if active else [
                dict(metadata=dict(uid=str(len(scales)), ownerReferences=[dict(uid="job")]),
                     status=dict(phase="Running", conditions=[dict(type="Ready", status="True")]))])
        elif kind == "deploy/dep":
            return dict(spec=dict(replicas=scales[-1] if scales else 3))
        else:
            return dict(items=[])

    def reply(req):
        active = scales == [4]
        if req.method == "POST":
            return httpx.Response(200, json={"choices": [{}]}, headers={"X-Selected-Node": "wrong"})
        if req.url.host == "agent":
            return httpx.Response(200, json=dict(node_id="a", serving_mode="online" if active else "offline", ready=active))
        return httpx.Response(200, json=dict(backends=[dict(endpoint=dict(node_id="a"), healthy=active, ready=active)]))

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            await e4.switch(args, client, report)

    monkeypatch.setattr(e4, "kubectl", kube)
    report = dict(cumulative_ms_from_trigger={})
    with pytest.raises(RuntimeError, match="target node"):
        asyncio.run(run())
    assert scales == [4, 3] and report["restored"]


def test_restore_after_failed_drain():
    modes = []
    args = SimpleNamespace(gw_url="http://gw", fault_node="a", fault_agent_url="http://agent",
                           model="m", api_key="test")
    report = dict(rows=[], metrics_ms={})

    def reply(req):
        node = dict(node_id="a", ready=True, healthy=True, serving_mode="online", served_models=["m"])
        if req.url.path == "/health":
            return httpx.Response(200, json=node)
        if req.url.path == "/admin/backends":
            return httpx.Response(200, json=dict(backends=[dict(node, endpoint=dict(node_id=k)) for k in "ab"]))
        if req.url.host == "agent":
            modes.append(req.content)
            return httpx.Response(503 if len(modes) == 1 else 200, json=node)
        return httpx.Response(200, json={"choices": [{}]}, headers={"X-Selected-Node": "ab"[len(report["rows"]) % 2]})

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            await e6.drain(args, client, report)

    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(run())
    assert len(modes) == 2 and b"online" in modes[-1] and report["restored"]


def test_archive_checks_primary_entries(tmp_path):
    from verify_results import check_archive

    (tmp_path / "a.json").write_text("{}")
    index = tmp_path / "ARCHIVE.md"
    index.write_text("| [a](a.json) | [replacement](a.json) |")
    check_archive(tmp_path)
    index.write_text("- [extra](extra.csv)")
    with pytest.raises(ValueError, match="missing=.*a.json.*stale=.*extra.csv"):
        check_archive(tmp_path)
    index.write_text("- [a](a.json) [a](a.json)")
    with pytest.raises(ValueError, match="duplicate=.*a.json"):
        check_archive(tmp_path)


def test_fixed_load_rejects_short_output_and_missing_input():
    row = dict(status=200, done=True, ttft_ms=1, usage=dict(prompt_tokens=120, completion_tokens=8))
    assert e3.complete(row, 8)
    assert not e3.complete(row, 16)
    assert not e3.complete(dict(row, usage={"completion_tokens": 8}), 8)


def test_colocation_rejects_mislabeled_groups():
    for group, offline in (("B", "http://other"), ("C", "http://same/")):
        args = SimpleNamespace(group=group, online_url="http://same", offline_url=offline,
                               model="m", offline_model="m", online_rps=1, duration_s=1, offline_concurrency=1)
        with pytest.raises(ValueError, match="Group"):
            asyncio.run(e3.run_group(args))
