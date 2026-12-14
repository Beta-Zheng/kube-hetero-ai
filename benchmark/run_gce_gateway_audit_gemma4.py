"""REQUIRES_CLUSTER: Item 1 (truly alternating, cache-busted Gateway overhead + embedded Redis/PG disconnect audit)
and Item 2 (Gemma-4-26B-A4B-it multimodal image token metering) against GCE Gateway + real A100."""
import argparse
import base64
import json
import math
import struct
import subprocess
import time
import uuid
import zlib
from pathlib import Path

import httpx


def percentile(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    return round(s[math.ceil(p * len(s) / 100) - 1], 3)


def make_png_b64(width, height, seed=1):
    raw = bytearray()
    for y in range(height):
        raw.append(0)
        for x in range(width):
            raw.append((x * 7 + y * 13 + seed * 31) & 0xFF)
            raw.append((x * 3 + y * 5) & 0xFF)
            raw.append((y * 11 + seed) & 0xFF)

    def chunk(tag, data):
        return struct.pack("!I", len(data)) + tag + data + struct.pack("!I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    ihdr = struct.pack("!IIBBBBB", width, height, 8, 2, 0, 0, 0)
    png = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(bytes(raw), level=1)) + chunk(b"IEND", b"")
    return "data:image/png;base64," + base64.b64encode(png).decode("ascii")


def stream_chat(client, url, headers, body, disconnect_on=None, disconnect_after=5):
    row = {
        "disconnect_on": disconnect_on,
        "reasoning_chunks": 0,
        "content_chunks": 0,
        "done": False,
        "aborted_by_client": False,
    }
    t0 = time.perf_counter()
    try:
        with client.stream("POST", url, headers=headers, json=body) as resp:
            row["status"] = resp.status_code
            row["request_id"] = resp.headers.get("X-Request-ID")
            row["selected_node"] = resp.headers.get("X-Selected-Node")
            if resp.status_code != 200:
                row["error"] = resp.read().decode("utf-8", "ignore")[:300]
                return row
            for line in resp.iter_lines():
                if not line.startswith("data:"):
                    continue
                raw = line[5:].strip()
                if raw == "[DONE]":
                    row["done"] = True
                    break
                ev = json.loads(raw)
                if ev.get("usage"):
                    row["usage"] = ev["usage"]
                for ch in ev.get("choices") or []:
                    d = ch.get("delta") or {}
                    now = round((time.perf_counter() - t0) * 1000, 3)
                    rtxt = d.get("reasoning") or d.get("reasoning_content") or ""
                    ctxt = d.get("content") or ""
                    if rtxt:
                        row.setdefault("ttft_first_ms", now)
                        row["reasoning_chunks"] += 1
                        if disconnect_on == "reasoning" and row["reasoning_chunks"] >= disconnect_after:
                            row["aborted_by_client"] = True
                            break
                    if ctxt:
                        row.setdefault("ttft_first_ms", now)
                        row.setdefault("ttft_content_ms", now)
                        row["content_chunks"] += 1
                        if disconnect_on == "content" and row["content_chunks"] >= disconnect_after:
                            row["aborted_by_client"] = True
                            break
                if row["aborted_by_client"]:
                    break
    except Exception as exc:
        row["error"] = f"{type(exc).__name__}: {exc}"
    row["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 3)
    return row


def query_redis_acct(tenant_id, namespace="kube-hetero-ai"):
    pod = subprocess.check_output(
        ["kubectl", "-n", namespace, "get", "pods", "-o", "name"], text=True
    ).splitlines()
    redis_pod = next(p.split("/", 1)[1] for p in pod if p.startswith("pod/redis-"))
    raw = subprocess.check_output(
        ["kubectl", "-n", namespace, "exec", redis_pod, "--", "redis-cli", "HGETALL", f"quota:{tenant_id}:acct"],
        text=True,
    ).splitlines()
    acct = {}
    for i in range(0, len(raw) - 1, 2):
        k, v = raw[i].strip(), raw[i + 1].strip()
        try:
            acct[k] = int(v)
        except ValueError:
            acct[k] = v
    return acct


def query_pg_records(tenant_id, namespace="kube-hetero-ai"):
    sql = (
        "SELECT json_agg(row_to_json(t)) FROM ("
        "SELECT request_id, prompt_tokens, completion_tokens, total_tokens, charged_tokens, "
        "settlement_state, usage_source, upstream_prompt_tokens, upstream_completion_tokens, "
        "disconnected, status_code FROM usage_records "
        f"WHERE tenant_id='{tenant_id}' ORDER BY id"
        ") t;"
    )
    out = subprocess.check_output(
        ["kubectl", "-n", namespace, "exec", "deploy/postgres", "--", "psql", "-U", "hetero", "-d", "hetero_ai", "-t", "-A", "-c", sql],
        text=True,
    ).strip()
    return json.loads(out) if out and out != "null" else []


def run_item1(gw_url, direct_url, api_key, model):
    headers = {"Authorization": f"Bearer {api_key}", "X-Routing-Policy": "auto"}
    direct_headers = {}
    nonce = uuid.uuid4().hex[:8]
    prompt = "Reply with a short 2-sentence explanation of why Kubernetes liveness probes differ from readiness probes."

    with httpx.Client(timeout=180.0) as client:
        # Warmup both paths once to establish TCP/HTTP pools before timing
        warm_body = {
            "model": model,
            "messages": [{"role": "user", "content": f"[Warm-{nonce}] Say ok."}],
            "max_tokens": 8,
            "temperature": 0,
            "stream": True,
            "stream_options": {"include_usage": True},
            "chat_template_kwargs": {"enable_thinking": False},
        }
        stream_chat(client, direct_url + "/v1/chat/completions", direct_headers, warm_body)
        stream_chat(client, gw_url + "/v1/chat/completions", headers, warm_body)

        # 1a. Truly alternating pairs with unique non-shared prompts (no prefix-cache bias)
        gw_ttfts, dir_ttfts, pair_rows = [], [], []
        for i in range(10):
            body_dir = {
                "model": model,
                "messages": [{"role": "user", "content": f"[Overhead-{nonce}-dir-{i}-{uuid.uuid4().hex[:6]}] " + prompt}],
                "max_tokens": 32,
                "temperature": 0,
                "stream": True,
                "stream_options": {"include_usage": True},
                "chat_template_kwargs": {"enable_thinking": False},
            }
            body_gw = {
                "model": model,
                "messages": [{"role": "user", "content": f"[Overhead-{nonce}-gw-{i}-{uuid.uuid4().hex[:6]}] " + prompt}],
                "max_tokens": 32,
                "temperature": 0,
                "stream": True,
                "stream_options": {"include_usage": True},
                "chat_template_kwargs": {"enable_thinking": False},
            }
            if i % 2 == 0:
                r_dir = stream_chat(client, direct_url + "/v1/chat/completions", direct_headers, body_dir)
                r_gw = stream_chat(client, gw_url + "/v1/chat/completions", headers, body_gw)
                order = "direct_first"
            else:
                r_gw = stream_chat(client, gw_url + "/v1/chat/completions", headers, body_gw)
                r_dir = stream_chat(client, direct_url + "/v1/chat/completions", direct_headers, body_dir)
                order = "gateway_first"
            if "ttft_first_ms" in r_dir:
                dir_ttfts.append(r_dir["ttft_first_ms"])
            if "ttft_first_ms" in r_gw:
                gw_ttfts.append(r_gw["ttft_first_ms"])
            pair_rows.append({
                "pair": i,
                "order": order,
                "direct_ttft_ms": r_dir.get("ttft_first_ms"),
                "gateway_ttft_ms": r_gw.get("ttft_first_ms"),
                "gw_request_id": r_gw.get("request_id"),
            })

        # 1b. Per-request disconnect billing audit (5 normal, 5 reasoning-disconnect, 5 content-disconnect)
        audit_rows = []
        math_q = "Solve step by step: A cluster has 7 nodes with 64GB VRAM each and 5 nodes with 80GB VRAM each. If each job uses 24GB and cannot split across nodes, what is the maximum number of jobs?"
        for kind, enable_think, disc_on in (
            ("normal", False, None),
            ("reasoning_disconnect", True, "reasoning"),
            ("content_disconnect", False, "content"),
        ):
            for i in range(5):
                body = {
                    "model": model,
                    "messages": [{"role": "user", "content": f"[{nonce}-{kind}-{i}] " + math_q}],
                    "max_tokens": 256,
                    "temperature": 0,
                    "stream": True,
                    "stream_options": {"include_usage": True},
                    "chat_template_kwargs": {"enable_thinking": enable_think},
                }
                row = stream_chat(client, gw_url + "/v1/chat/completions", headers, body, disconnect_on=disc_on, disconnect_after=5)
                row["case"] = kind
                audit_rows.append(row)

        backends = client.get(gw_url + "/admin/backends").json()

    return {
        "overhead": {
            "pairs": len(gw_ttfts),
            "alternating_order": True,
            "unique_prompts_per_call": True,
            "direct_ttft_p50_ms": percentile(dir_ttfts, 50),
            "direct_ttft_p95_ms": percentile(dir_ttfts, 95),
            "gateway_ttft_p50_ms": percentile(gw_ttfts, 50),
            "gateway_ttft_p95_ms": percentile(gw_ttfts, 95),
            "delta_p50_ms": round(percentile(gw_ttfts, 50) - percentile(dir_ttfts, 50), 3) if gw_ttfts and dir_ttfts else None,
            "pair_rows": pair_rows,
        },
        "audit_rows": audit_rows,
        "backends_after": backends,
    }


def run_item2(gw_url, api_key, model):
    headers = {"Authorization": f"Bearer {api_key}", "X-Routing-Policy": "auto"}
    cases = [
        ("1x_512x512", [(512, 512)]),
        ("1x_1024x1024", [(1024, 1024)]),
        ("1x_1344x1344", [(1344, 1344)]),
        ("2x_512x512", [(512, 512), (512, 512)]),
        ("2x_1024x1024", [(1024, 1024), (1024, 1024)]),
    ]
    rows = []
    with httpx.Client(timeout=180.0) as client:
        for label, dims in cases:
            content = [{"type": "text", "text": f"[{label}-{uuid.uuid4().hex[:6]}] Describe the dominant color pattern in one sentence."}]
            for idx, (w, h) in enumerate(dims):
                content.append({"type": "image_url", "image_url": {"url": make_png_b64(w, h, seed=idx + 1)}})
            body = {
                "model": model,
                "messages": [{"role": "user", "content": content}],
                "max_tokens": 48,
                "temperature": 0,
                "stream": True,
                "stream_options": {"include_usage": True},
                "chat_template_kwargs": {"enable_thinking": False},
            }
            r = stream_chat(client, gw_url + "/v1/chat/completions", headers, body)
            r["case"] = label
            r["num_images"] = len(dims)
            r["gateway_fixed_img_est"] = len(dims) * 1024
            rows.append(r)
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--gw-url", required=True)
    parser.add_argument("--direct-url", required=True)
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--tenant-id", required=True)
    parser.add_argument("--initial-balance", type=int, default=500000)
    parser.add_argument("--model", default="gemma-4-26B-A4B-it")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    item1 = run_item1(args.gw_url, args.direct_url, args.api_key, args.model)
    item2 = run_item2(args.gw_url, args.api_key, args.model)

    # Wait for async ledger flush, then query Redis + PostgreSQL directly and embed reconciliation in JSON.
    time.sleep(4.5)
    redis_acct = query_redis_acct(args.tenant_id)
    pg_rows = query_pg_records(args.tenant_id)
    pg_sum_total = sum(r["total_tokens"] for r in pg_rows)
    pg_sum_charged = sum((r["charged_tokens"] or 0) for r in pg_rows)
    pg_disc_rows = sum(1 for r in pg_rows if r["disconnected"])
    redis_used = redis_acct.get("used", -1)
    redis_bal = redis_acct.get("balance", -1)
    redis_frozen = redis_acct.get("frozen", -1)
    reconciliation = {
        "tenant_id": args.tenant_id,
        "initial_balance": args.initial_balance,
        "redis_acct": redis_acct,
        "pg_row_count": len(pg_rows),
        "pg_sum_total_tokens": pg_sum_total,
        "pg_sum_charged_tokens": pg_sum_charged,
        "pg_disconnected_rows": pg_disc_rows,
        "zero_diff_ok": (
            redis_frozen == 0
            and redis_bal + redis_used == args.initial_balance
            and redis_used == pg_sum_charged
            and pg_sum_total == pg_sum_charged
            and len(pg_rows) > 0
        ),
        "pg_rows": pg_rows,
    }

    out = {
        "model": args.model,
        "item1_gateway_audit": item1,
        "item2_multimodal": item2,
        "ledger_reconciliation": reconciliation,
    }
    Path(args.output).write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print("OVERHEAD:", json.dumps({k: v for k, v in item1["overhead"].items() if k != "pair_rows"}))
    print("RECONCILE:", json.dumps({k: v for k, v in reconciliation.items() if k != "pg_rows"}))
    for r in item2:
        pt = (r.get("usage") or {}).get("prompt_tokens")
        print(f"MM {r['case']:14s} | status={r.get('status')} prompt_tokens={pt} gw_img_est={r['gateway_fixed_img_est']} ttft={r.get('ttft_first_ms')}ms")


if __name__ == "__main__":
    main()
