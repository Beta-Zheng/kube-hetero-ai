"""Run one ordered batch per durable SQLite file. Input is a JSON array of prompts."""
import argparse
import asyncio
import hashlib
import json
import os
import signal
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import httpx


async def run(client, db, prompts, model, limit, stop):
    if not isinstance(prompts, list) or not prompts or not all(isinstance(p, str) and p for p in prompts):
        raise ValueError("expected a nonempty array of prompts")
    digest = hashlib.sha256(json.dumps([model, limit, prompts]).encode()).hexdigest()
    db.execute("CREATE TABLE IF NOT EXISTS job(id INTEGER PRIMARY KEY, digest TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS results(item INTEGER PRIMARY KEY, output TEXT, tokens INTEGER, finished REAL)")
    with db:
        db.execute("INSERT OR IGNORE INTO job VALUES(1, ?)", (digest,))
        if db.execute("SELECT digest FROM job WHERE id=1").fetchone()[0] != digest:
            raise ValueError("checkpoint belongs to another workload")
    i = 0
    while i < len(prompts):
        prompt = prompts[i]
        if stop.is_set():
            break
        if db.execute("SELECT 1 FROM results WHERE item=?", (i,)).fetchone():
            i += 1
            continue
        request = asyncio.create_task(client.post("/v1/chat/completions", json={
            "model": model, "messages": [{"role": "user", "content": prompt}],
            "max_tokens": limit, "temperature": 0, "stream": False}))
        cancel = asyncio.create_task(stop.wait())
        try:
            await asyncio.wait([request, cancel], return_when=asyncio.FIRST_COMPLETED)
            if not request.done():
                break
            result = request.result()
            if result.status_code == 503 and client.headers.get("X-Batch-Pod"):
                try:
                    await asyncio.wait_for(stop.wait(), 1)
                except asyncio.TimeoutError:
                    pass
                continue
            body = result.raise_for_status().json()
            choice = body["choices"][0]
            tokens = body["usage"]["completion_tokens"]
            if (choice["finish_reason"] not in ("stop", "length") or not choice["message"]["content"]
                    or not isinstance(tokens, int) or tokens <= 0):
                raise ValueError("incomplete inference")
            # A crash before commit can repeat inference. Only committed items count.
            with db:
                db.execute("INSERT INTO results VALUES(?,?,?,?)",
                           (i, choice["message"]["content"], tokens, time.time()))
            i += 1
        finally:
            cancel.cancel()
            request.cancel()
            await asyncio.gather(request, cancel, return_exceptions=True)
    return db.execute("SELECT count(*), coalesce(sum(tokens),0) FROM results").fetchone()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument("model")
    parser.add_argument("input", type=Path)
    parser.add_argument("checkpoint")
    parser.add_argument("--tokens", type=int, required=True)
    args = parser.parse_args()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop.set))
    key = os.getenv("BATCH_KEY")
    headers = {"Authorization": f"Bearer {key}"} if key else {}
    if os.getenv("POD_UID"):
        headers["X-Batch-Pod"] = os.environ["POD_UID"]
    async with httpx.AsyncClient(base_url=args.url, headers=headers, trust_env=False, timeout=120) as client:
        with closing(sqlite3.connect(args.checkpoint)) as db:
            prompts = json.loads(args.input.read_text("utf8"))
            completed, tokens = await run(client, db, prompts, args.model, args.tokens, stop)
            print(completed, tokens)
            if completed != len(prompts):
                raise SystemExit(143)


if __name__ == "__main__":
    asyncio.run(main())
