"""Replay the same open-loop JSON trace through the SSH-forwarded gateway."""
import argparse
import asyncio
import hashlib
import json
import math
import os
import time
from pathlib import Path

import httpx

NODES = ("c500-real-0", "c500-real-1", "a100-real-0", "a100-real-1")


def nodes_for(cards=4):
    if cards not in (3, 4):
        raise ValueError("expected 3 or 4 cards")
    return NODES[:cards]


async def check(client, model, nodes=NODES):
    states = []
    for port, node in enumerate(nodes, 18001):
        state = (await client.get(f"http://127.0.0.1:{port}/health")).raise_for_status().json()
        if (state["hardware_sample_real"] is not True
                or state["mode"] != ("metax" if port <= 18002 else "nvidia")
                or state["node_id"] != node or state["proxy_enabled"] is not True
                or model not in state["served_models"] or state["vram_total_gb"] <= 0
                or (node != nodes[-1] and state["ready"] is not True)):
            raise ValueError(f"unexpected Agent at {port}: {node}")
        states.append(state)
    return states


async def send(client, model, event, start, allowed):
    due = start + event["at"]
    await asyncio.sleep(max(0, due - time.monotonic()))
    sent = time.monotonic()
    row = dict(at=event["at"], sent=time.time(), lag_ms=(sent-due)*1000, ok=False)
    try:
        async with client.stream("POST", "/v1/chat/completions", json={
                "model": model, "messages": [{"role": "user", "content": event["prompt"]}],
                "max_tokens": event["tokens"], "stream": True, "temperature": 0}) as r:
            row.update(status=r.status_code, node=r.headers.get("X-Selected-Node"),
                       request_id=r.headers.get("X-Request-Id"))
            r.raise_for_status()
            async for line in r.aiter_lines():
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    row["ok"] = "ttft_ms" in row and row["node"] in allowed
                    break
                chunk = json.loads(data)
                if "error" in chunk:
                    raise ValueError("SSE error")
                for choice in chunk.get("choices", []):
                    if choice.get("delta", {}).get("content"):
                        row.setdefault("ttft_ms", (time.monotonic()-sent)*1000)
    except (httpx.HTTPError, ValueError, AttributeError, TypeError) as exc:
        row["error"] = type(exc).__name__
    row["duration_ms"] = (time.monotonic()-sent)*1000
    return row


def summary(rows, slo):
    times = sorted(r["ttft_ms"] for r in rows if r["ok"])
    return dict(total=len(rows), completed=len(times), within_slo=sum(t <= slo for t in times),
                ttft_p95_ms=times[math.ceil(.95*len(times))-1] if times else None)


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("model")
    p.add_argument("arm", choices=["check", "A", "B", "C", "D"])
    p.add_argument("--trace", type=Path)
    p.add_argument("--out", type=Path)
    p.add_argument("--slo-ms", type=float)
    p.add_argument("--cards", type=int, choices=[3, 4], default=4)
    args = p.parse_args()
    nodes = nodes_for(args.cards)
    async with httpx.AsyncClient(trust_env=False) as client:
        states = await check(client, args.model, nodes=nodes)
    if args.arm == "check":
        print(json.dumps(states))
        return
    if not args.trace or not args.out or not args.slo_ms or not 0 < args.slo_ms < math.inf:
        p.error("provide --trace --out --slo-ms")
    if states[-1]["ready"] is not (args.arm == "A"):
        p.error("check initial elastic node readiness")
    raw = args.trace.read_bytes()
    trace = json.loads(raw)
    if not trace or not all(0 <= e["at"] < math.inf and e["prompt"] and e["tokens"] > 0 for e in trace):
        p.error("invalid trace")
    headers = {"Authorization": "Bearer " + os.environ["GATEWAY_KEY"]}
    allowed = nodes[:-1] if args.arm == "B" else nodes
    async with httpx.AsyncClient(base_url="http://127.0.0.1:30080", headers=headers,
                                 timeout=120, trust_env=False, limits=httpx.Limits(max_connections=None)) as client:
        with args.out.open("x", encoding="utf8") as out:
            print(json.dumps(dict(arm=args.arm, model=args.model, trace=hashlib.sha256(raw).hexdigest(),
                                  slo_ms=args.slo_ms, states=states, start=time.time())), file=out, flush=True)
            start = time.monotonic()
            rows = []
            for task in asyncio.as_completed([send(client, args.model, e, start, allowed) for e in trace]):
                row = await task
                print(json.dumps(row), file=out, flush=True)
                rows.append(row)
            report = summary(rows, args.slo_ms)
            print(json.dumps(report), file=out)
            print(report)


if __name__ == "__main__":
    asyncio.run(main())
