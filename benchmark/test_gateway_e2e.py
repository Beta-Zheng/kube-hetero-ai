"""End-to-end verification suite for KubeHetero-AI Go Gateway & FinOps Engine."""

from __future__ import annotations

import asyncio
import os
import time
import httpx
import psycopg
import redis

GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://127.0.0.1:30080")
MOCK_C500_URL = os.environ["MOCK_C500_URL"]
MOCK_A100_URL = os.environ["MOCK_A100_URL"]
PG_DSN = os.environ["PG_DSN"]
REDIS_HOST = os.environ["REDIS_HOST"]
PROM_URL = os.environ["PROM_URL"]
ONLINE_KEY = "sk-hetero-online-dev"


def wait_gateway_ready() -> None:
    with httpx.Client(timeout=5.0) as client:
        for _ in range(25):
            r = client.get(f"{GATEWAY_URL}/admin/backends")
            if r.status_code == 200:
                backends = r.json().get("backends", [])
                healthy = [b for b in backends if b.get("healthy")]
                if len(healthy) >= 2:
                    print(f"[OK] Gateway healthy with {len(healthy)} backends")
                    return
            time.sleep(0.5)
    raise RuntimeError("Gateway did not observe 2 healthy backends in time")


def test_smart_routing_and_affinity() -> None:
    print("\n=== Test 1: Smart Routing, KV Overflow & Hardware Affinity ===")
    with httpx.Client(timeout=15.0) as client:
        # 1a. Low-RTT short request -> C500
        r = client.post(
            f"{GATEWAY_URL}/v1/chat/completions",
            headers={"Authorization": f"Bearer {ONLINE_KEY}", "X-SLA": "realtime"},
            json={
                "model": "Qwen3.5-9B",
                "messages": [{"role": "user", "content": "ping"}],
                "max_tokens": 8,
            },
        )
        assert r.status_code == 200, r.text
        assert r.headers.get("X-Selected-Node") == "moark-c500-mock", r.headers
        print("[OK] Short realtime routed to moark-c500-mock")

        # 1b. Overload C500 -> automatic overflow to A100
        client.post(
            f"{MOCK_C500_URL}/admin/backend_state",
            json={"injected_kv_cache_ratio": 0.92, "injected_waiting": 15},
        ).raise_for_status()
        time.sleep(2.0)

        r_over = client.post(
            f"{GATEWAY_URL}/v1/chat/completions",
            headers={"Authorization": f"Bearer {ONLINE_KEY}", "X-SLA": "realtime"},
            json={
                "model": "Qwen3.5-9B",
                "messages": [{"role": "user", "content": "overflow test"}],
                "max_tokens": 8,
            },
        )
        assert r_over.status_code == 200, r_over.text
        assert r_over.headers.get("X-Selected-Node") == "colab-a100-mock", r_over.headers
        print("[OK] Overloaded C500 overflowed to colab-a100-mock")

        # Reset C500
        client.post(
            f"{MOCK_C500_URL}/admin/backend_state",
            json={"injected_kv_cache_ratio": 0.0, "injected_waiting": 0},
        ).raise_for_status()
        time.sleep(1.8)

        # 1c. Precision & VRAM affinity
        r_bf16 = client.post(
            f"{GATEWAY_URL}/v1/chat/completions",
            headers={"Authorization": f"Bearer {ONLINE_KEY}"},
            json={
                "model": "Qwen3.8-27B",
                "messages": [{"role": "user", "content": "27B BF16"}],
                "max_tokens": 8,
            },
        )
        assert r_bf16.status_code == 200, r_bf16.text
        assert r_bf16.headers.get("X-Selected-Node") == "colab-a100-mock", r_bf16.headers

        r_w8 = client.post(
            f"{GATEWAY_URL}/v1/chat/completions",
            headers={"Authorization": f"Bearer {ONLINE_KEY}"},
            json={
                "model": "Qwen3.8-27B-W8A8",
                "messages": [{"role": "user", "content": "27B W8A8"}],
                "max_tokens": 8,
            },
        )
        assert r_w8.status_code == 200, r_w8.text
        assert r_w8.headers.get("X-Selected-Node") == "moark-c500-mock", r_w8.headers
        print("[OK] 27B-BF16 -> colab-a100-mock & 27B-W8A8 -> moark-c500-mock")


async def test_100_concurrency_zero_oversell() -> None:
    print("\n=== Test 2: 100-Concurrency Zero-Oversell Quota Test ===")
    tenant_id = "tenant-oversell-e2e"
    api_key = "sk-oversell-test"
    initial_balance = 2000

    async with httpx.AsyncClient(timeout=20.0) as client:
        rr = await client.post(
            f"{GATEWAY_URL}/admin/tenants/{tenant_id}/quota",
            json={
                "api_key": api_key,
                "rpm_limit": 10000,
                "tpm_limit": 5000000,
                "balance_tokens": initial_balance,
            },
        )
        rr.raise_for_status()

        async def fire_one(i: int) -> int:
            resp = await client.post(
                f"{GATEWAY_URL}/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={
                    "model": "Qwen3.5-9B",
                    "messages": [{"role": "user", "content": f"race-{i}"}],
                    "max_tokens": 16,
                    "stream": False,
                },
            )
            return resp.status_code

        statuses = await asyncio.gather(*(fire_one(i) for i in range(100)))
    ok_cnt = sum(1 for s in statuses if s == 200)
    rej_cnt = sum(1 for s in statuses if s == 429)
    print(f"Concurrency results: 200 OK={ok_cnt}, 429 Rejected={rej_cnt}")
    assert ok_cnt > 0 and rej_cnt > 0 and (ok_cnt + rej_cnt == 100), statuses

    await asyncio.sleep(1.0)
    rdb = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    acct = rdb.hgetall(f"quota:{tenant_id}:acct")
    r_bal, r_frz, r_used = int(acct["balance"]), int(acct["frozen"]), int(acct["used"])
    assert r_bal >= 0, f"Oversell detected in Redis: {acct}"
    assert r_frz == 0, f"Frozen token leak in Redis: {acct}"
    assert r_bal + r_used == initial_balance, f"Conservation violated in Redis: {acct}"

    with psycopg.connect(PG_DSN) as conn:
        row = conn.execute(
            "SELECT balance_tokens, frozen_tokens, total_used_tokens FROM tenant_quotas WHERE tenant_id = %s",
            (tenant_id,),
        ).fetchone()
        assert row is not None
        p_bal, p_frz, p_used = row
        assert p_bal == r_bal and p_frz == 0 and p_used == r_used, (row, acct)
    print(f"[OK] Zero oversell verified: balance={r_bal}, used={r_used}, frozen={r_frz}")


async def test_sse_midstream_disconnect() -> None:
    print("\n=== Test 3: SSE Mid-Stream Disconnect Accounting ===")
    tenant_id = "tenant-disconnect-e2e"
    api_key = "sk-disconnect-test"
    initial_balance = 10000

    async with httpx.AsyncClient(timeout=20.0) as client:
        rr = await client.post(
            f"{GATEWAY_URL}/admin/tenants/{tenant_id}/quota",
            json={
                "api_key": api_key,
                "rpm_limit": 1000,
                "tpm_limit": 500000,
                "balance_tokens": initial_balance,
            },
        )
        rr.raise_for_status()

        req_id = None
        content_chunks = 0
        async with client.stream(
            "POST",
            f"{GATEWAY_URL}/v1/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": "Qwen3.5-9B",
                "messages": [{"role": "user", "content": "stream disconnect test"}],
                "max_tokens": 48,
                "stream": True,
            },
        ) as resp:
            assert resp.status_code == 200
            req_id = resp.headers.get("X-Request-ID")
            async for line in resp.aiter_lines():
                if line.startswith("data:") and '"content"' in line:
                    content_chunks += 1
                    if content_chunks >= 3:
                        break

    assert req_id, "Missing X-Request-ID header"
    await asyncio.sleep(1.2)

    with psycopg.connect(PG_DSN) as conn:
        rec = conn.execute(
            "SELECT prompt_tokens, completion_tokens, total_tokens, disconnected, status_code FROM usage_records WHERE request_id = %s",
            (req_id,),
        ).fetchone()
        assert rec is not None, f"Usage record missing for {req_id}"
        p_tok, c_tok, t_tok, disc, status = rec
        assert disc is True, f"Expected disconnected=True, got {rec}"
        assert 1 <= c_tok <= 12, f"Expected partial completion tokens in [1..12], got {c_tok}"
        # SSE 已发出 HTTP 200，账单记录客户端中途断连的最终结果。
        assert status == 499, f"Expected client disconnect in ledger, got {rec}"

        bal_row = conn.execute(
            "SELECT balance_tokens, frozen_tokens, total_used_tokens FROM tenant_quotas WHERE tenant_id = %s",
            (tenant_id,),
        ).fetchone()
        assert bal_row is not None
        assert bal_row[1] == 0 and bal_row[0] + bal_row[2] == initial_balance, bal_row
    print(f"[OK] Disconnect settled accurately: request_id={req_id}, prompt={p_tok}, completion={c_tok}, total={t_tok}")


def test_spot_failover_and_prometheus() -> None:
    print("\n=== Test 4: Spot Preemption Failover (<3s) & Prometheus Scrape ===")
    with httpx.Client(timeout=15.0) as client:
        # Force A100 to be chosen first by raising C500 cost temporarily
        client.post(
            f"{MOCK_C500_URL}/admin/backend_state",
            json={"injected_kv_cache_ratio": 0.92, "injected_waiting": 15},
        ).raise_for_status()
        time.sleep(1.8)

        # Immediately kill A100 right before request -> tests passive circuit-breaker + transparent retry
        client.post(f"{MOCK_A100_URL}/admin/backend_state", json={"serving_mode": "offline"}).raise_for_status()
        r = client.post(
            f"{GATEWAY_URL}/v1/chat/completions",
            headers={"Authorization": f"Bearer {ONLINE_KEY}"},
            json={
                "model": "Qwen3.5-9B",
                "messages": [{"role": "user", "content": "spot preemption failover"}],
                "max_tokens": 8,
            },
        )
        assert r.status_code == 200, r.text
        assert r.headers.get("X-Selected-Node") == "moark-c500-mock", r.headers

        # Confirm A100 marked unhealthy within < 3s
        t0 = time.monotonic()
        evicted = False
        while time.monotonic() - t0 < 3.0:
            backends = client.get(f"{GATEWAY_URL}/admin/backends").json()["backends"]
            a100 = next(b for b in backends if b["endpoint"]["node_id"] == "colab-a100-mock")
            if not a100["healthy"]:
                evicted = True
                break
            time.sleep(0.2)
        assert evicted, "A100 was not marked unhealthy within 3s"
        print(f"[OK] Spot failover & <3s eviction verified ({time.monotonic() - t0:.2f}s)")

        # Restore both nodes
        client.post(f"{MOCK_C500_URL}/admin/backend_state", json={"injected_kv_cache_ratio": 0.0, "injected_waiting": 0}).raise_for_status()
        client.post(f"{MOCK_A100_URL}/admin/backend_state", json={"serving_mode": "online"}).raise_for_status()
        wait_gateway_ready()

        # Verify Prometheus scrape for gateway metrics
        series = []
        for _ in range(12):
            pr = client.get(f"{PROM_URL}/api/v1/query", params={"query": "hetero_gateway_requests_total"})
            pr.raise_for_status()
            series = pr.json().get("data", {}).get("result", [])
            if series:
                break
            time.sleep(2.0)
        assert len(series) > 0, "Prometheus did not scrape hetero_gateway_requests_total"
        print(f"[OK] Prometheus scraped {len(series)} hetero_gateway_requests_total series")


def main() -> None:
    wait_gateway_ready()
    test_smart_routing_and_affinity()
    asyncio.run(test_100_concurrency_zero_oversell())
    asyncio.run(test_sse_midstream_disconnect())
    test_spot_failover_and_prometheus()
    print("\nALL_GATEWAY_E2E_CHECKS_PASSED")


if __name__ == "__main__":
    main()
