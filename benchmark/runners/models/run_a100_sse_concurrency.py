"""Run inside the isolated Colab test instance with the benchmark tenant."""
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier


URL = "http://127.0.0.1:18080"
FILL = "A GPU scheduler allocates memory to tasks and tracks resource usage. "
TASK = "What is 12 + 13? Then list the integers from 1 to 80 in order. Do not explain."


def chat(index, mode, long_input, phase, barrier):
    import requests

    prompt = (FILL * 320 if long_input else "") + f"Trial {index}. " + TASK
    # 推理可能占满输出上限。正文断连组禁用推理，确保能收到正文。
    thinking = phase != "content"
    body = dict(model="qwen", messages=[dict(role="user", content=prompt)],
                max_tokens=768, temperature=0, stream=True,
                chat_template_kwargs={"enable_thinking": thinking})
    if os.environ.get("BENCH_TOKEN_IDS") == "1":
        body["return_token_ids"] = True
    counts = {"reasoning": 0, "content": 0}
    last = None
    received_ids = 0
    done = False
    barrier.wait(timeout=20)
    start = time.monotonic()
    first = None
    with requests.post(URL + "/v1/chat/completions", json=body,
                       headers={"Authorization": "Bearer " + os.environ["BENCH_KEY"]},
                       stream=True, timeout=120) as resp:
        resp.raise_for_status()
        rid = resp.headers["X-Request-ID"]
        # 逐字节读取长 prompt_token_ids 会拖慢客户端，保留该模式用于慢读对照。
        chunk_size = 1 if os.environ.get("BENCH_BYTEWISE") == "1" else None
        for line in resp.iter_lines(chunk_size=chunk_size):
            if not line.startswith(b"data: "):
                continue
            if line == b"data: [DONE]":
                done = True
                break
            event = json.loads(line[6:])
            if event.get("usage"):
                last = event["usage"]
            for choice in event["choices"]:
                received_ids += len(choice.get("token_ids") or [])
                delta = choice["delta"]
                if delta.get("reasoning") or delta.get("reasoning_content"):
                    counts["reasoning"] += 1
                if delta.get("content"):
                    counts["content"] += 1
            if first is None and any(counts.values()):
                first = round(1000 * (time.monotonic() - start), 2)
            if phase != "complete" and counts[phase] >= 8:
                break
    return dict(id=rid, index=index, continuous=mode, long_input=long_input,
                phase=phase, thinking=thinking, received_ids=received_ids, done=done, counts=counts, last=last, first_delta_ms=first,
                elapsed_ms=round(1000 * (time.monotonic() - start), 2))

def verify(report):
    rows = report["rows"]
    if len(rows) != 48 or len({r["id"] for r in rows}) != 48:
        raise ValueError("expected 48 distinct requests")
    for r in rows:
        bill = r["bill"]
        cut = r["phase"] != "complete"
        if r["done"] == cut or (cut and r["counts"][r["phase"]] != 8):
            raise ValueError(f"missed requested stream boundary: {r['id']}")
        if bill["status_code"] != (499 if cut else 200) or bill["disconnected"] != cut:
            raise ValueError(f"unexpected stream status: {r['id']}")
        if (bill["settlement_state"] != "SETTLED" or
                bill["charged_tokens"] != bill["prompt_tokens"] + bill["completion_tokens"]):
            raise ValueError(f"unconfirmed or partial charge: {r['id']}")
    total = sum(r["bill"]["charged_tokens"] for r in rows)
    before, after = report["before"], report["after"]
    if (int(after["used"]) - int(before["used"]) != total or
            int(before["balance"]) - int(after["balance"]) != total or
            list(report["pg_account"]) != [int(after[k]) for k in ("balance", "frozen", "used")]):
        raise ValueError("Redis and PostgreSQL account mismatch")
    if int(after["frozen"]) or report["pending"] or report["backlog"]:
        raise ValueError("outstanding reservations or usage events")
    if not report["backend"]["healthy"] or not report["backend"]["ready"]:
        raise ValueError("backend unhealthy or not ready after disconnects")
    print("Verified", len(rows), "requests and", total, "charged tokens")


def main():
    import psycopg2
    import redis
    import requests

    cache = redis.Redis(port=6381, decode_responses=True)
    pg = psycopg2.connect("dbname=kha user=root host=/var/run/postgresql")
    pg.autocommit = True
    c = pg.cursor()
    rows = []
    account = "quota:tenant-bench:acct"
    before = cache.hgetall(account)
    path = Path(os.environ.get("RESULT_PATH", "/tmp/qwen4-usage.json"))
    if path.exists():
        raise FileExistsError(path)
    for mode in (False, True):
        endpoint = dict(node_id="a100", url="http://127.0.0.1:18001",
                        gpu_model=os.environ["GPU_MODEL"], vendor="nvidia", continuous_usage=mode)
        requests.post(URL + "/admin/nodes/register", json=endpoint, timeout=20).raise_for_status()
        for long_input in (False, True):
            for phase in ("reasoning", "content", "complete"):
                barrier = Barrier(4)
                with ThreadPoolExecutor(max_workers=4) as pool:
                    futures = [pool.submit(chat, i, mode, long_input, phase, barrier) for i in range(4)]
                    batch = [f.result() for f in futures]
                for _ in range(100):
                    c.execute("""SELECT request_id,status_code,disconnected,prompt_tokens,
                        completion_tokens,charged_tokens,usage_source,settlement_state,
                        upstream_prompt_tokens,upstream_completion_tokens
                        FROM usage_records WHERE request_id=ANY(%s)""", ([r["id"] for r in batch],))
                    bills = {r[0]: dict(zip([col.name for col in c.description[1:]], r[1:]))
                             for r in c.fetchall()}
                    if len(bills) == len(batch):
                        break
                    time.sleep(.1)
                for r in batch:
                    r["bill"] = bills[r["id"]]
                rows.extend(batch)
                print(mode, long_input, phase, [(r["bill"]["status_code"], r["counts"]["reasoning"],
                      r["counts"]["content"], r["bill"]["completion_tokens"]) for r in batch], flush=True)
                c.execute("""SELECT balance_tokens,frozen_tokens,total_used_tokens
                             FROM tenant_quotas WHERE tenant_id='tenant-bench'""")
                report = dict(before=before, after=cache.hgetall(account), pg_account=c.fetchone(),
                              pending=cache.zcard("quota:tenant-bench:pending"),
                              backlog=cache.xlen("ledger:usage:v1"), rows=rows,
                              backend=requests.get(URL + "/admin/backends", timeout=10).json()["backends"][0])
                path.write_text(json.dumps(report, indent=2) + "\n")

    verify(report)


if __name__ == "__main__":
    main()
