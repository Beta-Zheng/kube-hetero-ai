import asyncio
import sqlite3
import time

import httpx
import pytest

from runners.cluster.four_gpu import batch, device_queue, replay


def test_batch_interrupt_resume():
    db = sqlite3.connect(":memory:")
    stop = asyncio.Event()
    calls = []

    async def respond(request):
        calls.append(request.content)
        if len(calls) == 2:
            stop.set()
            await asyncio.Event().wait()
        return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
                                         "usage": {"completion_tokens": 1}})

    async def scenario():
        async with httpx.AsyncClient(base_url="http://mock", transport=httpx.MockTransport(respond)) as client:
            args = (client, db, ["one", "two"], "model", 10, stop)
            assert await batch.run(*args) == (1, 1)
            stop.clear()
            assert await batch.run(*args) == (2, 2)
            assert await batch.run(*args) == (2, 2)
            assert len(calls) == 3 and calls[1] == calls[2]
            with pytest.raises(ValueError):
                await batch.run(client, db, ["changed"], "model", 10, stop)

    asyncio.run(scenario())
    db.close()


def test_sse_requires_completion_and_known_node():
    async def scenario():
        rows = []
        for node, done in [(replay.NODES[0], True), ("mock", True), (replay.NODES[0], False)]:
            body = 'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'
            if done:
                body += "data: [DONE]\n\n"
            transport = httpx.MockTransport(lambda r: httpx.Response(200, text=body, headers={"X-Selected-Node": node}))
            async with httpx.AsyncClient(base_url="http://mock", transport=transport) as client:
                rows.append(await replay.send(client, "m", dict(at=0, prompt="test", tokens=2),
                                              time.monotonic(), replay.NODES))
        assert [r["ok"] for r in rows] == [True, False, False]
        assert replay.summary(rows, rows[0]["ttft_ms"])["within_slo"] == 1
    asyncio.run(scenario())


def test_check_rejects_fallback_sample():
    def serve(request):
        index = request.url.port - 18001
        return httpx.Response(200, json=dict(node_id=replay.NODES[index], hardware_sample_real=index != 3,
                                             mode="metax" if index < 2 else "nvidia", ready=True,
                                             proxy_enabled=True, served_models=["m"], vram_total_gb=32))

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            with pytest.raises(ValueError, match="18004"):
                await replay.check(client, "m")

    asyncio.run(scenario())


def test_render_device_queue():
    device = "GPU-12345678-aaaa-bbbb-cccc-123456789abc"
    manifest = device_queue.render(device)
    assert "hetero.ai/elastic-gpu" not in manifest
    assert manifest.count("hetero.ai/" + device.lower()) == 4
    assert manifest.count("hetero.ai/device: " + device.lower()) == 2
    assert "name: batch-" + device.lower() in manifest
    with pytest.raises(ValueError):
        device_queue.render("shared")
