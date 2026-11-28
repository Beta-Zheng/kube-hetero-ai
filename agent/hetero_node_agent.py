"""Unified heterogeneous GPU node agent (Mock / NVIDIA / MetaX C500)."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, AsyncGenerator, Dict, List, Literal, Optional

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
import httpx
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

GIB = 1024 * 1024 * 1024


@dataclass
class AgentConfig:
    """Runtime configuration loaded from environment variables."""

    mode: Literal["mock", "nvidia", "metax"] = os.getenv("AGENT_MODE", "mock").lower()  # type: ignore[assignment]
    node_id: str = os.getenv("NODE_ID", "mock-node-0")
    gpu_model: str = os.getenv("GPU_MODEL", "MetaX-C500-64G")
    vendor: str = os.getenv("VENDOR", "metax")
    vram_total_gb: float = float(os.getenv("VRAM_TOTAL_GB", "64"))
    sim_rtt_ms: float = float(os.getenv("SIM_RTT_MS", "30"))
    served_models: List[str] = field(
        default_factory=lambda: [
            m.strip()
            for m in os.getenv("SERVED_MODELS", "Qwen3.5-9B,Qwen3-4B").split(",")
            if m.strip()
        ]
    )
    slot_count: int = int(os.getenv("SLOT_COUNT", "2"))
    tpot_ms: float = float(
        os.getenv("TPOT_MS", "18" if os.getenv("VENDOR", "metax") == "nvidia" else "26")
    )
    base_power_watts: float = float(os.getenv("BASE_POWER_WATTS", "95"))
    stage_download_seconds: float = float(os.getenv("STAGE_DOWNLOAD_SECONDS", "0"))
    engine_load_seconds: float = float(os.getenv("ENGINE_LOAD_SECONDS", "12.5"))
    upstream_vllm_url: str = os.getenv("UPSTREAM_VLLM_URL", "").strip().rstrip("/")


@dataclass
class SlotRuntimeState:
    """Mutable runtime state used for live simulation and KEDA/Gateway control."""

    slot_mode: Literal["online", "offline", "sleeping"] = "online"
    active_requests: int = 0
    injected_waiting: int = 0
    injected_kv_cache_ratio: Optional[float] = None
    sim_rtt_ms: float = 30.0
    slot_count: int = 2
    model_running: Dict[str, int] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass
class HardwareSample:
    """Normalized GPU telemetry snapshot across vendors."""

    util_ratio: float
    mem_used_bytes: float
    mem_total_bytes: float
    power_watts: float


class BaseHardwareCollector:
    """Abstract hardware telemetry collector."""

    def collect(self, cfg: AgentConfig, state: SlotRuntimeState) -> HardwareSample:
        raise NotImplementedError


class MockCollector(BaseHardwareCollector):
    """High-fidelity synthetic telemetry collector for zero-GPU dev and testing."""

    def collect(self, cfg: AgentConfig, state: SlotRuntimeState) -> HardwareSample:
        total_bytes = cfg.vram_total_gb * GIB
        if state.slot_mode == "offline":
            return HardwareSample(0.0, 0.0, total_bytes, 35.0)
        if state.slot_mode == "sleeping":
            return HardwareSample(0.02, 1.5 * GIB, total_bytes, 45.0)

        base_weights_gb = min(cfg.vram_total_gb * 0.35, 20.0)
        kv_ratio = (
            state.injected_kv_cache_ratio
            if state.injected_kv_cache_ratio is not None
            else min(0.95, state.active_requests * 0.08)
        )
        mem_used = min(
            total_bytes * 0.96,
            (base_weights_gb + (cfg.vram_total_gb - base_weights_gb) * kv_ratio) * GIB,
        )
        util = min(0.99, 0.08 + state.active_requests * 0.14 + state.injected_waiting * 0.03)
        power = cfg.base_power_watts + util * 210.0
        return HardwareSample(util, mem_used, total_bytes, power)


class NvidiaCollector(BaseHardwareCollector):
    """NVIDIA collector backed by pynvml with nvidia-smi CLI fallback."""

    def __init__(self) -> None:
        self._nvml = None
        try:
            import pynvml  # type: ignore

            pynvml.nvmlInit()
            self._nvml = pynvml
        except Exception:
            self._nvml = None

    def collect(self, cfg: AgentConfig, state: SlotRuntimeState) -> HardwareSample:
        if self._nvml is not None:
            try:
                handle = self._nvml.nvmlDeviceGetHandleByIndex(0)
                util = self._nvml.nvmlDeviceGetUtilizationRates(handle).gpu / 100.0
                mem = self._nvml.nvmlDeviceGetMemoryInfo(handle)
                power = self._nvml.nvmlDeviceGetPowerUsage(handle) / 1000.0
                return HardwareSample(util, float(mem.used), float(mem.total), power)
            except Exception:
                pass

        try:
            out = subprocess.check_output(
                [
                    "nvidia-smi",
                    "--query-gpu=utilization.gpu,memory.used,memory.total,power.draw",
                    "--format=csv,noheader,nounits",
                ],
                text=True,
                timeout=3,
            ).strip()
            line = out.splitlines()[0].split(",")
            return HardwareSample(
                util_ratio=float(line[0].strip()) / 100.0,
                mem_used_bytes=float(line[1].strip()) * 1024 * 1024,
                mem_total_bytes=float(line[2].strip()) * 1024 * 1024,
                power_watts=float(line[3].strip()),
            )
        except Exception:
            return MockCollector().collect(cfg, state)


class MetaxCollector(BaseHardwareCollector):
    """MetaX C500 collector parsing mx-smi output (supports both full 64GB and sGPU 32GB slices)."""

    def collect(self, cfg: AgentConfig, state: SlotRuntimeState) -> HardwareSample:
        try:
            out = subprocess.check_output(["mx-smi"], text=True, timeout=3)
            # Prefer sGPU slice telemetry when sGPU-M is enabled (e.g. "| 002 0 0 50% | 0/32000 MiB | 0% |")
            sgpu_m = re.search(
                r"\|\s*\d+\s+\d+\s+\d+\s+\d+%\s*\|\s*(\d+(?:\.\d+)?)\s*/\s*(\d+(?:\.\d+)?)\s*(MiB|GiB|MB|GB)\s*\|\s*(\d+(?:\.\d+)?)%",
                out,
                re.I,
            )
            pwr_m = re.search(r"(\d+(?:\.\d+)?)\s*W\b", out, re.I)
            if sgpu_m:
                scale = GIB if "g" in sgpu_m.group(3).lower() else 1024 * 1024
                return HardwareSample(
                    util_ratio=float(sgpu_m.group(4)) / 100.0,
                    mem_used_bytes=float(sgpu_m.group(1)) * scale,
                    mem_total_bytes=float(sgpu_m.group(2)) * scale,
                    power_watts=float(pwr_m.group(1)) if pwr_m else cfg.base_power_watts,
                )

            util_m = re.search(r"\|\s*(\d+(?:\.\d+)?)\s*%\s+", out) or re.search(
                r"GPU\s+Util(?:ization)?\s*[:|]\s*(\d+(?:\.\d+)?)\s*%", out, re.I
            )
            mem_m = re.search(
                r"(\d+(?:\.\d+)?)\s*(MiB|GiB|MB|GB)?\s*/\s*(\d+(?:\.\d+)?)\s*(MiB|GiB|MB|GB)",
                out,
                re.I,
            )
            if util_m and mem_m:
                tot_unit = mem_m.group(4).lower()
                used_unit = (mem_m.group(2) or tot_unit).lower()
                used_val = float(mem_m.group(1))
                tot_val = float(mem_m.group(3))
                scale = lambda u: GIB if "g" in u else 1024 * 1024
                return HardwareSample(
                    util_ratio=float(util_m.group(1)) / 100.0,
                    mem_used_bytes=used_val * scale(used_unit),
                    mem_total_bytes=tot_val * scale(tot_unit),
                    power_watts=float(pwr_m.group(1)) if pwr_m else cfg.base_power_watts,
                )
        except Exception:
            pass
        return MockCollector().collect(cfg, state)


def build_collector(mode: str) -> BaseHardwareCollector:
    collectors = {
        "mock": MockCollector,
        "nvidia": NvidiaCollector,
        "metax": MetaxCollector,
    }
    return collectors.get(mode, MockCollector)()


# Unified Prometheus Metrics Schema (project-proposal.md §5.1)
NODE_LABELS = ["node_id", "gpu_model", "vendor", "mode"]
MODEL_LABELS = ["node_id", "gpu_model", "model_name"]

HETERO_GPU_UTIL = Gauge("hetero_gpu_util_ratio", "Normalized GPU utilization [0-1]", NODE_LABELS)
HETERO_MEM_USED = Gauge("hetero_gpu_mem_used_bytes", "Used GPU memory in bytes", NODE_LABELS)
HETERO_MEM_TOTAL = Gauge("hetero_gpu_mem_total_bytes", "Total GPU memory in bytes", NODE_LABELS)
HETERO_POWER_WATTS = Gauge("hetero_gpu_power_watts", "GPU power draw in watts", NODE_LABELS)
HETERO_NODE_RTT_MS = Gauge("hetero_node_rtt_ms", "Observed node RTT in ms", NODE_LABELS)
STAGE_DOWNLOAD_SECONDS = Gauge("stage_download_seconds", "Drive to NVMe warm-up duration", NODE_LABELS)
ENGINE_LOAD_SECONDS = Gauge("engine_load_seconds", "Inference engine startup duration", NODE_LABELS)

VLLM_RUNNING = Gauge("vllm:num_requests_running", "Running inference requests", MODEL_LABELS)
VLLM_WAITING = Gauge("vllm:num_requests_waiting", "Waiting inference requests", MODEL_LABELS)
VLLM_KV_USAGE = Gauge("vllm:gpu_cache_usage_perc", "KV cache utilization ratio [0-1]", MODEL_LABELS)
VLLM_TTFT = Histogram(
    "vllm:time_to_first_token_seconds",
    "Time to first token in seconds",
    MODEL_LABELS,
    buckets=[0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)
VLLM_TPOT = Histogram(
    "vllm:time_per_output_token_seconds",
    "Time per output token in seconds",
    MODEL_LABELS,
    buckets=[0.005, 0.01, 0.02, 0.03, 0.05, 0.1, 0.2],
)

cfg = AgentConfig()
state = SlotRuntimeState(
    sim_rtt_ms=cfg.sim_rtt_ms,
    slot_count=cfg.slot_count,
    model_running={m: 0 for m in cfg.served_models},
)
collector = build_collector(cfg.mode)


def refresh_metrics() -> HardwareSample:
    """Synchronize Prometheus gauges with current hardware and slot state."""
    sample = collector.collect(cfg, state)
    n_labels = (cfg.node_id, cfg.gpu_model, cfg.vendor, cfg.mode)
    HETERO_GPU_UTIL.labels(*n_labels).set(sample.util_ratio)
    HETERO_MEM_USED.labels(*n_labels).set(sample.mem_used_bytes)
    HETERO_MEM_TOTAL.labels(*n_labels).set(sample.mem_total_bytes)
    HETERO_POWER_WATTS.labels(*n_labels).set(sample.power_watts)
    HETERO_NODE_RTT_MS.labels(*n_labels).set(state.sim_rtt_ms)
    STAGE_DOWNLOAD_SECONDS.labels(*n_labels).set(cfg.stage_download_seconds)
    ENGINE_LOAD_SECONDS.labels(*n_labels).set(cfg.engine_load_seconds)

    kv_ratio = (
        state.injected_kv_cache_ratio
        if state.injected_kv_cache_ratio is not None
        else min(0.95, state.active_requests * 0.08)
    )
    for model in cfg.served_models:
        m_labels = (cfg.node_id, cfg.gpu_model, model)
        VLLM_RUNNING.labels(*m_labels).set(state.model_running.get(model, 0))
        VLLM_WAITING.labels(*m_labels).set(state.injected_waiting)
        VLLM_KV_USAGE.labels(*m_labels).set(kv_ratio)
    return sample


upstream_client: Optional[httpx.AsyncClient] = None


def _sync_upstream_vllm_metrics(prom_text: str) -> None:
    """Parse upstream vLLM /metrics text and update normalized vLLM gauges."""
    running_total = 0.0
    waiting_max = 0.0
    kv_max = 0.0
    for line in prom_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        metric_name = parts[0].split("{", 1)[0]
        try:
            val = float(parts[-1])
        except ValueError:
            continue
        if metric_name in ("vllm:num_requests_running", "vllm_num_requests_running"):
            running_total += val
        elif metric_name in ("vllm:num_requests_waiting", "vllm_num_requests_waiting"):
            waiting_max = max(waiting_max, val)
        elif metric_name in ("vllm:gpu_cache_usage_perc", "vllm_gpu_cache_usage_perc"):
            kv_max = max(kv_max, val)

    for model in cfg.served_models:
        m_labels = (cfg.node_id, cfg.gpu_model, model)
        VLLM_RUNNING.labels(*m_labels).set(running_total)
        VLLM_WAITING.labels(*m_labels).set(waiting_max)
        VLLM_KV_USAGE.labels(*m_labels).set(kv_max)


async def _refresh_upstream_state() -> bool:
    """Probe upstream vLLM health, models, and metrics when running in proxy mode."""
    if not cfg.upstream_vllm_url or upstream_client is None:
        return True
    try:
        h_resp = await upstream_client.get(f"{cfg.upstream_vllm_url}/health", timeout=2.5)
        if h_resp.status_code != 200:
            return False
        m_resp = await upstream_client.get(f"{cfg.upstream_vllm_url}/v1/models", timeout=2.5)
        if m_resp.status_code == 200:
            models = [d.get("id") for d in m_resp.json().get("data", []) if d.get("id")]
            if models:
                cfg.served_models = models
        met_resp = await upstream_client.get(f"{cfg.upstream_vllm_url}/metrics", timeout=2.5)
        if met_resp.status_code == 200:
            _sync_upstream_vllm_metrics(met_resp.text)
        return True
    except Exception:
        return False


@asynccontextmanager
async def lifespan(_: FastAPI):
    global upstream_client
    if cfg.upstream_vllm_url:
        upstream_client = httpx.AsyncClient(timeout=httpx.Timeout(180.0, connect=5.0))
    refresh_metrics()
    yield
    if upstream_client is not None:
        await upstream_client.aclose()
        upstream_client = None


app = FastAPI(title="KubeHetero-AI Node Agent", version="0.1.0", lifespan=lifespan)


class ChatMessage(BaseModel):
    role: str
    content: Any


class StreamOptions(BaseModel):
    include_usage: bool = False


class ChatCompletionRequest(BaseModel):
    model: str
    messages: List[ChatMessage]
    max_tokens: int = Field(default=64, ge=1, le=8192)
    temperature: float = 0.7
    stream: bool = False
    stream_options: Optional[StreamOptions] = None


class SlotStatePatch(BaseModel):
    slot_mode: Optional[Literal["online", "offline", "sleeping"]] = None
    injected_waiting: Optional[int] = Field(default=None, ge=0, le=500)
    injected_kv_cache_ratio: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    sim_rtt_ms: Optional[float] = Field(default=None, ge=0.0, le=5000.0)
    slot_count: Optional[int] = Field(default=None, ge=1, le=8)


def _estimate_prompt_tokens(messages: List[ChatMessage]) -> int:
    text = " ".join(
        m.content if isinstance(m.content, str) else json.dumps(m.content, ensure_ascii=False)
        for m in messages
    )
    return max(8, len(text) // 3)


def _synthesize_tokens(model: str, count: int) -> List[str]:
    vocab = [
        "KubeHetero-AI ",
        "routes ",
        "this ",
        "inference ",
        "request ",
        "across ",
        f"{cfg.gpu_model} ",
        f"({cfg.vendor}) ",
        "with ",
        "token-level ",
        "FinOps ",
        "accounting. ",
    ]
    return [vocab[i % len(vocab)] for i in range(count)]


@app.get("/health")
async def health() -> JSONResponse:
    if state.slot_mode == "offline":
        raise HTTPException(status_code=503, detail="node slot is offline")
    if cfg.upstream_vllm_url:
        ok = await _refresh_upstream_state()
        if not ok:
            raise HTTPException(status_code=503, detail="upstream vLLM engine not ready")
    sample = refresh_metrics()
    return JSONResponse(
        {
            "status": "ok",
            "node_id": cfg.node_id,
            "mode": cfg.mode,
            "slot_mode": state.slot_mode,
            "gpu_model": cfg.gpu_model,
            "vendor": cfg.vendor,
            "vram_total_gb": round(sample.mem_total_bytes / GIB, 2),
            "sim_rtt_ms": state.sim_rtt_ms,
            "served_models": cfg.served_models,
        }
    )


@app.get("/metrics")
async def metrics() -> Response:
    refresh_metrics()
    if cfg.upstream_vllm_url:
        await _refresh_upstream_state()
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/models")
async def list_models() -> Dict[str, Any]:
    if cfg.upstream_vllm_url and upstream_client is not None:
        try:
            r = await upstream_client.get(f"{cfg.upstream_vllm_url}/v1/models", timeout=5.0)
            if r.status_code == 200:
                return r.json()
        except Exception:
            pass
    now = int(time.time())
    return {
        "object": "list",
        "data": [
            {
                "id": model,
                "object": "model",
                "created": now,
                "owned_by": cfg.vendor,
                "meta": {"node_id": cfg.node_id, "gpu_model": cfg.gpu_model},
            }
            for model in cfg.served_models
        ],
    }


@app.get("/admin/slot_state")
async def get_slot_state() -> Dict[str, Any]:
    sample = refresh_metrics()
    return {
        "node_id": cfg.node_id,
        "gpu_model": cfg.gpu_model,
        "slot_mode": state.slot_mode,
        "active_requests": state.active_requests,
        "injected_waiting": state.injected_waiting,
        "injected_kv_cache_ratio": state.injected_kv_cache_ratio,
        "sim_rtt_ms": state.sim_rtt_ms,
        "slot_count": state.slot_count,
        "gpu_util_ratio": round(sample.util_ratio, 4),
    }


@app.post("/admin/slot_state")
async def update_slot_state(patch: SlotStatePatch) -> Dict[str, Any]:
    async with state._lock:
        if patch.slot_mode is not None:
            state.slot_mode = patch.slot_mode
        if patch.injected_waiting is not None:
            state.injected_waiting = patch.injected_waiting
        if patch.injected_kv_cache_ratio is not None:
            state.injected_kv_cache_ratio = patch.injected_kv_cache_ratio
        if patch.sim_rtt_ms is not None:
            state.sim_rtt_ms = patch.sim_rtt_ms
        if patch.slot_count is not None:
            state.slot_count = patch.slot_count
    return await get_slot_state()


async def _proxy_chat_completions(raw_request: Request) -> Any:
    assert upstream_client is not None
    raw_body = await raw_request.body()
    try:
        payload = json.loads(raw_body)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"invalid JSON body: {exc}") from exc

    is_stream = bool(payload.get("stream", False))
    target_url = f"{cfg.upstream_vllm_url}/v1/chat/completions"

    if not is_stream:
        r = await upstream_client.post(
            target_url,
            content=raw_body,
            headers={"Content-Type": "application/json"},
        )
        return Response(
            content=r.content,
            status_code=r.status_code,
            media_type=r.headers.get("content-type", "application/json"),
        )

    async def upstream_sse() -> AsyncGenerator[bytes, None]:
        async with upstream_client.stream(
            "POST",
            target_url,
            content=raw_body,
            headers={"Content-Type": "application/json"},
        ) as resp:
            if resp.status_code != 200:
                err = await resp.aread()
                yield err
                return
            async for chunk in resp.aiter_bytes():
                if await raw_request.is_disconnected():
                    break
                if chunk:
                    yield chunk

    return StreamingResponse(upstream_sse(), media_type="text/event-stream")


@app.post("/v1/chat/completions")
async def chat_completions(raw_request: Request) -> Any:
    if state.slot_mode != "online":
        raise HTTPException(status_code=503, detail=f"slot unavailable: {state.slot_mode}")
    if cfg.upstream_vllm_url and upstream_client is not None:
        return await _proxy_chat_completions(raw_request)

    req = ChatCompletionRequest.model_validate(await raw_request.json())
    if req.model not in cfg.served_models:
        raise HTTPException(status_code=404, detail=f"model {req.model} not served on {cfg.node_id}")

    req_id = f"chatcmpl-{uuid.uuid4().hex[:16]}"
    prompt_tokens = _estimate_prompt_tokens(req.messages)
    out_tokens_target = min(req.max_tokens, 64)
    tokens = _synthesize_tokens(req.model, out_tokens_target)

    async with state._lock:
        state.active_requests += 1
        state.model_running[req.model] = state.model_running.get(req.model, 0) + 1
    refresh_metrics()

    prefill_delay_s = (
        state.sim_rtt_ms / 1000.0
        + min(1.5, prompt_tokens / 12000.0)
        + max(0, state.active_requests - 1) * 0.015
    )
    tpot_s = cfg.tpot_ms / 1000.0
    m_labels = (cfg.node_id, cfg.gpu_model, req.model)

    async def release_slot() -> None:
        async with state._lock:
            state.active_requests = max(0, state.active_requests - 1)
            state.model_running[req.model] = max(0, state.model_running.get(req.model, 1) - 1)
        refresh_metrics()

    if not req.stream:
        try:
            t0 = time.perf_counter()
            await asyncio.sleep(prefill_delay_s)
            VLLM_TTFT.labels(*m_labels).observe(time.perf_counter() - t0)
            await asyncio.sleep(tpot_s * len(tokens))
            VLLM_TPOT.labels(*m_labels).observe(tpot_s)
            return {
                "id": req_id,
                "object": "chat.completion",
                "created": int(time.time()),
                "model": req.model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "".join(tokens)},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": len(tokens),
                    "total_tokens": prompt_tokens + len(tokens),
                },
                "x_hetero_node": cfg.node_id,
                "x_gpu_model": cfg.gpu_model,
            }
        finally:
            await release_slot()

    include_usage = bool(req.stream_options and req.stream_options.include_usage)

    async def sse_stream() -> AsyncGenerator[str, None]:
        t0 = time.perf_counter()
        try:
            await asyncio.sleep(prefill_delay_s)
            VLLM_TTFT.labels(*m_labels).observe(time.perf_counter() - t0)
            created = int(time.time())
            for idx, tok in enumerate(tokens):
                if await raw_request.is_disconnected():
                    break
                if idx > 0:
                    await asyncio.sleep(tpot_s)
                    VLLM_TPOT.labels(*m_labels).observe(tpot_s)
                chunk = {
                    "id": req_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": req.model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": tok} if idx == 0 else {"content": tok},
                            "finish_reason": None,
                        }
                    ],
                }
                yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"

            finish_chunk = {
                "id": req_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": req.model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
            yield f"data: {json.dumps(finish_chunk, ensure_ascii=False)}\n\n"

            if include_usage:
                usage_chunk = {
                    "id": req_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": req.model,
                    "choices": [],
                    "usage": {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": len(tokens),
                        "total_tokens": prompt_tokens + len(tokens),
                    },
                }
                yield f"data: {json.dumps(usage_chunk, ensure_ascii=False)}\n\n"

            yield "data: [DONE]\n\n"
        finally:
            await release_slot()

    return StreamingResponse(sse_stream(), media_type="text/event-stream")
