"""统一的异构 GPU 节点 Agent（支持 Mock / NVIDIA / MetaX C500 三种采集后端）。

本模块以 FastAPI 服务的形式运行在每一个异构 GPU 节点上，主要职责包括：

1. 硬件遥测采集：通过可插拔的采集器（见 ``BaseHardwareCollector``）上报
   GPU 利用率、显存占用与功耗，并归一化为 ``HardwareSample``。
2. Prometheus 指标暴露：按项目提案 §5.1 的统一指标 schema 暴露节点级与
   模型级指标（``/metrics``），供调度器与 KEDA 做弹性伸缩决策。
3. 推理接口：提供 OpenAI 兼容的 ``/v1/chat/completions``，既可在未接入
   真实引擎时按配置参数模拟生成，也可在配置 ``UPSTREAM_VLLM_URL`` 时把请求
   转发到上游 vLLM。
4. 节点状态控制：通过 ``/admin/backend_state`` 暴露接流模式（仅 online 接收新推理请求）、并发数、
   KV 缓存比例、RTT 等状态，供 Gateway / Controller 动态注入与观测。

采集器与上游探测均带降级逻辑（失败时回退到 Mock 或跳过），以保证 Agent
在无 GPU 的开发环境或部分依赖缺失时仍能正常启动并提供数据。
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import hashlib
import json
import math
import logging
import os
import re
import subprocess
import sys
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, AsyncGenerator, Dict, List, Literal, Optional, Tuple

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
import httpx
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field

# 1 GiB 对应的字节数，用于把“GB / MiB”等显存单位统一换算为字节。
GIB = 1024 * 1024 * 1024
MIB = 1024 * 1024
VALID_SERVING_MODES = ("online", "offline", "sleeping")
# 真实硬件采集节流 TTL 与后台采样间隔（秒），防止高频轮询放大 nvidia-smi/mx-smi 子进程调用。
HARDWARE_SAMPLE_TTL_S = float(os.getenv("HARDWARE_SAMPLE_TTL_S", "1.0"))
HARDWARE_POLL_INTERVAL_S = float(os.getenv("HARDWARE_POLL_INTERVAL_S", "1.5"))

logger = logging.getLogger("hetero_node_agent")


def _load_deployments() -> Dict[str, Dict[str, Any]]:
    # 规格只描述上游已接受的模型名，不替上游添加别名。
    try:
        raw = json.loads(os.getenv("MODEL_DEPLOYMENTS", "{}"))
    except ValueError:
        logger.warning("Invalid MODEL_DEPLOYMENTS JSON")
        return {}
    if not isinstance(raw, dict):
        logger.warning("MODEL_DEPLOYMENTS must be an object")
        return {}
    deployments = {}
    for alias, spec in raw.items():
        if not alias.strip() or not isinstance(spec, dict):
            logger.warning("Invalid model deployment entry")
            continue
        size = spec.get("required_vram_gb")
        if (type(size) not in (int, float) or not 0 < size <= sys.float_info.max
                or not all(isinstance(spec.get(k, ""), str) for k in ("quantization", "offload"))):
            logger.warning("Invalid model deployment fields")
            continue
        entry: Dict[str, Any] = {
            "required_vram_gb": size,
            "quantization": spec.get("quantization", ""),
            "offload": spec.get("offload", ""),
        }
        for key in ("tpot_ms", "prefill_ms_per_tok", "tpot_slope_ms"):
            val = spec.get(key)
            if val is not None:
                is_num = type(val) in (int, float)
                min_ok = is_num and ((0 <= val) if key == "tpot_slope_ms" else (0 < val))
                if min_ok and val <= sys.float_info.max:
                    entry[key] = float(val)
                else:
                    logger.warning("Invalid %s in MODEL_DEPLOYMENTS for %s", key, alias)
        deployments[alias] = entry
    return deployments


@dataclass
class AgentConfig:
    """运行期配置，全部由环境变量注入（在模块导入时读取一次）。

    字段含义：

    * ``mode``：采集器模式，``mock`` / ``nvidia`` / ``metax``，决定使用哪个
      ``BaseHardwareCollector`` 实现。
    * ``node_id`` / ``gpu_model`` / ``vendor``：节点身份标签，用于 Prometheus
      指标和响应体，供调度侧识别异构资源。
    * ``vram_total_gb``：显存总量（GB），Mock 模式下作为合成遥测的基准。
    * ``sim_rtt_ms``：模拟的节点网络往返时延，参与首 token 延迟计算。
    * ``served_models``：本节点声称可服务的模型列表；代理模式下会被上游
      ``/v1/models`` 的返回结果动态覆盖。
    * ``instance_count``：兼容字段，仅记录配置的逻辑实例数，不分配设备资源。
    * ``tpot_ms``：每输出 token 耗时（毫秒），模拟模式下的生成节奏。
    * ``base_power_watts``：空载功耗基准，合成遥测的功耗基线。
    * ``stage_download_seconds`` / ``engine_load_seconds``：模型下载与推理
      引擎加载耗时，作为指标上报以反映冷启动开销。
    * ``upstream_vllm_url``：上游 vLLM 引擎地址；非空时 Agent 进入代理模式。
    """

    mode: Literal["mock", "nvidia", "metax"] = os.getenv("AGENT_MODE", "mock").lower()  # type: ignore[assignment]
    node_id: str = os.getenv("NODE_ID", "mock-node-0")
    gpu_model: str = os.getenv("GPU_MODEL", "MetaX-C500-64G")
    vendor: str = os.getenv("VENDOR", "metax")
    vram_total_gb: float = float(os.getenv("VRAM_TOTAL_GB", "64"))
    sim_rtt_ms: float = float(os.getenv("SIM_RTT_MS", "30"))
    # 按逗号切分模型列表并丢弃空片段，避免空模型名进入服务列表。
    deployments: Dict[str, Dict[str, Any]] = field(default_factory=_load_deployments)
    served_models: List[str] = field(
        default_factory=lambda: [
            m.strip()
            for m in os.getenv("SERVED_MODELS", "Qwen3.5-9B,Qwen3-4B").split(",")
            if m.strip()
        ]
    )
    instance_count: int = int(os.getenv("INSTANCE_COUNT", "2"))
    # 不同厂商的默认生成节奏不同：NVIDIA 更快（18ms），其余（MetaX）取 26ms。
    tpot_ms: float = float(
        os.getenv("TPOT_MS", "18" if os.getenv("VENDOR", "metax") == "nvidia" else "26")
    )
    base_power_watts: float = float(os.getenv("BASE_POWER_WATTS", "95"))
    stage_download_seconds: float = float(os.getenv("STAGE_DOWNLOAD_SECONDS", "0"))
    engine_load_seconds: float = float(os.getenv("ENGINE_LOAD_SECONDS", "12.5"))
    # 去掉尾部斜杠，保证后续拼接 "/health" 等路径时不会出现 "//"。
    upstream_vllm_url: str = os.getenv("UPSTREAM_VLLM_URL", "").strip().rstrip("/")
    # Mode the backend boots in. An always-on backend boots "online"; an elastic backend that Kueue lends to
    # offline workloads must boot "offline" (fail closed), because serving_mode lives in memory and a
    # restarted agent would otherwise re-advertise a backend that may currently belong to someone else.
    default_serving_mode: Literal["online", "offline", "sleeping"] = os.getenv(
        "DEFAULT_SERVING_MODE", "online"
    ).strip().lower()  # type: ignore[assignment]
    # Mock 模式的可选负载与延迟模拟参数（默认关闭，不影响原有单测）。
    mock_max_running: int = int(os.getenv("MOCK_MAX_RUNNING", "0"))
    mock_warmup_seconds: float = float(os.getenv("MOCK_WARMUP_SECONDS", "0"))
    mock_prefix_discount: float = float(os.getenv("MOCK_PREFIX_DISCOUNT", "0"))
    mock_kv_capacity_tokens: int = int(os.getenv("MOCK_KV_CAPACITY_TOKENS", "0"))
    mock_tpot_slope_ms: float = float(os.getenv("MOCK_TPOT_SLOPE_MS", "0"))

    def __post_init__(self) -> None:
        # Never boot an elastic backend online because its old environment was ignored.
        if "DEFAULT_SLOT_MODE" in os.environ:
            raise ValueError("replace DEFAULT_SLOT_MODE with DEFAULT_SERVING_MODE")
        if self.default_serving_mode not in VALID_SERVING_MODES:
            raise ValueError(
                f"invalid DEFAULT_SERVING_MODE={self.default_serving_mode!r}, expected one of {VALID_SERVING_MODES}"
            )
        if self.vram_total_gb <= 0:
            raise ValueError(f"VRAM_TOTAL_GB must be > 0, got {self.vram_total_gb}")
        if self.instance_count < 1:
            raise ValueError(f"INSTANCE_COUNT must be >= 1, got {self.instance_count}")


@dataclass
class BackendRuntimeState:
    """可变运行时状态，供实时模拟以及 KEDA / Gateway 控制使用。

    这是全进程共享的单实例（见模块下方的 ``state``）。由于 FastAPI 以异步
    并发方式处理请求，任何对多个字段的复合更新都必须在 ``_lock`` 保护下
    进行，以避免竞态。

    字段含义：

    * ``serving_mode``：后端接流模式，sleeping 也只阻止接流，不调用引擎休眠接口。``offline`` 时 ``/health`` 仍返回 200（``ready=False``），
      ``/ready`` 与推理接口返回 503 且模拟遥测归零；``sleeping`` 时保留少量基础占用；
      ``online`` 时正常服务。
    * ``active_requests``：当前进行中的模拟请求数。
    * ``injected_waiting``：由外部注入的“排队中请求数”，用于模拟拥塞。
    * ``injected_kv_cache_ratio``：外部注入的 KV 缓存占用比例；``None`` 表示
      未注入，此时按 ``active_requests`` 估算。
    * ``sim_rtt_ms``：当前生效的模拟 RTT。
    * ``instance_count``：配置的逻辑实例数。
    * ``model_running``：每个模型正在运行的请求数。
    * ``_lock``：保护上述字段的 ``asyncio.Lock``。
    """

    serving_mode: Literal["online", "offline", "sleeping"] = "online"
    active_requests: int = 0
    inflight_requests: int = 0
    real_waiting: int = 0
    active_kv_tokens: int = 0
    ready_after_monotonic: float = 0.0
    injected_error_code: Optional[int] = None
    injected_waiting: int = 0
    injected_kv_cache_ratio: Optional[float] = None
    sim_rtt_ms: float = 30.0
    instance_count: int = 2
    model_running: Dict[str, int] = field(default_factory=dict)
    prefix_cache: "OrderedDict[str, int]" = field(default_factory=OrderedDict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass
class HardwareSample:
    """跨厂商归一化后的 GPU 遥测快照。

    所有采集器都把各自厂商的原始输出转换成这一统一结构，使上层指标与
    状态逻辑无需关心底层差异。

    * ``util_ratio``：GPU 利用率，归一化到 [0, 1]。
    * ``mem_used_bytes`` / ``mem_total_bytes``：已用 / 总显存，单位为字节。
    * ``power_watts``：当前功耗，单位为瓦。
    """

    util_ratio: float
    mem_used_bytes: float
    mem_total_bytes: float
    power_watts: float
    simulated: bool = False
    measured_power: bool = True


class BaseHardwareCollector:
    """硬件遥测采集器的抽象基类。

    子类只需实现 ``collect``，把厂商特定的采集方式（API、CLI 或合成数据）
    转换为统一的 ``HardwareSample``。
    """

    def collect(self, cfg: AgentConfig, state: BackendRuntimeState) -> HardwareSample:
        """采集一次硬件遥测快照。

        :param cfg: 运行期配置，提供显存总量、功耗基准等参数。
        :param state: 运行时状态，模拟采集器据此生成随负载变化的遥测。
        :return: 归一化后的硬件采样结果。
        """
        raise NotImplementedError


class MockCollector(BaseHardwareCollector):
    """无 GPU 环境下使用的合成遥测采集器。

    根据接流模式与并发数合成出随负载变化的利用率、显存与功耗，用于开发、
    测试以及真实采集器不可用时的降级回退。
    """

    def collect(self, cfg: AgentConfig, state: BackendRuntimeState) -> HardwareSample:
        """按当前接流模式与负载合成一份遥测快照。"""
        total_bytes = cfg.vram_total_gb * GIB
        # 离线时完全不占用算力，仅保留总量信息；休眠时保留极低利用率与
        # 固定的基础显存（模拟常驻权重），避免指标出现突变式的零值。
        if state.serving_mode == "offline":
            return HardwareSample(0.0, 0.0, total_bytes, 35.0, simulated=True)
        if state.serving_mode == "sleeping":
            return HardwareSample(0.02, 1.5 * GIB, total_bytes, 45.0, simulated=True)

        # 权重占用按显存的 35% 估算，但封顶 20GB，防止大显存卡失真。
        base_weights_gb = min(cfg.vram_total_gb * 0.35, 20.0)
        # 外部注入值优先；其次按 KV token 容量计算；否则按并发数估算并封顶 0.95。
        kv_ratio = _compute_mock_kv_ratio(cfg, state)
        # 显存占用 = 权重 + 剩余显存 × KV 比例，并限制在总量的 96% 以内，
        # 为系统预留余量，避免合成出“显存打满”的不真实结果。
        mem_used = min(
            total_bytes * 0.96,
            (base_weights_gb + (cfg.vram_total_gb - base_weights_gb) * kv_ratio) * GIB,
        )
        # 利用率由基础值 + 并发贡献 + 排队贡献组成，封顶 0.99；功耗随
        # 利用率线性增长（210W 为满载增量）。
        total_waiting = state.real_waiting + state.injected_waiting
        util = min(0.99, 0.08 + state.active_requests * 0.14 + total_waiting * 0.03)
        power = cfg.base_power_watts + util * 210.0
        return HardwareSample(util, mem_used, total_bytes, power, simulated=True)


class NvidiaCollector(BaseHardwareCollector):
    """NVIDIA GPU 采集器：优先使用 pynvml，失败时回退到 nvidia-smi 命令行。

    采用两级降级：pynvml（进程内调用、开销小）→ nvidia-smi CLI → 合成数据，
    任一层出错都不会让 Agent 崩溃，只是遥测精度逐步下降。
    """

    def __init__(self) -> None:
        self._nvml = None
        # pynvml 属于可选依赖：导入或初始化失败时保持 _nvml 为 None，
        # 后续 collect 会自然退到命令行方案。
        try:
            import pynvml  # type: ignore

            pynvml.nvmlInit()
            self._nvml = pynvml
        except Exception as exc:
            logger.debug("pynvml unavailable, falling back to nvidia-smi: %s", exc)
            self._nvml = None

    def collect(self, cfg: AgentConfig, state: BackendRuntimeState) -> HardwareSample:
        """采集 NVIDIA GPU 遥测；全程失败时回退到 MockCollector。"""
        if self._nvml is not None:
            try:
                handle = (self._nvml.nvmlDeviceGetHandleByUUID(engine.device)
                          if engine else self._nvml.nvmlDeviceGetHandleByIndex(0))
                # NVML 返回百分比 / 毫瓦，这里统一换算为比率与瓦特。
                util = self._nvml.nvmlDeviceGetUtilizationRates(handle).gpu / 100.0
                mem = self._nvml.nvmlDeviceGetMemoryInfo(handle)
                power = self._nvml.nvmlDeviceGetPowerUsage(handle) / 1000.0
                return HardwareSample(util, float(mem.used), float(mem.total), power)
            except Exception as exc:
                # NVML 调用偶尔会因驱动状态失败，记录日志并走 CLI 回退。
                logger.warning("pynvml collect failed, falling back to nvidia-smi: %s", exc)

        try:
            # nvidia-smi 以 MiB 为单位输出显存，需乘以 1024*1024 转为字节；
            # timeout 防止命令卡死拖垮指标拉取。
            out = subprocess.check_output(
                [
                    "nvidia-smi",
                    *(["-i", engine.device] if engine else []),
                    "--query-gpu=utilization.gpu,memory.used,memory.total,power.draw",
                    "--format=csv,noheader,nounits",
                ],
                text=True,
                timeout=3,
            ).strip()
            line = out.splitlines()[0].split(",")
            return HardwareSample(
                util_ratio=float(line[0].strip()) / 100.0,
                mem_used_bytes=float(line[1].strip()) * MIB,
                mem_total_bytes=float(line[2].strip()) * MIB,
                power_watts=float(line[3].strip()),
            )
        except Exception as exc:
            # 连 CLI 也不可用时（如无 GPU 的开发机），返回合成数据兜底。
            logger.warning("nvidia-smi collect failed, falling back to MockCollector: %s", exc)
            return MockCollector().collect(cfg, state)


def _unit_scale(unit: str) -> int:
    """将显存单位字符串换算为字节乘数（GiB/GB vs MiB/MB）。"""
    return GIB if "g" in unit.lower() else MIB


class MetaxCollector(BaseHardwareCollector):
    """沐曦（MetaX）C500 采集器，解析 ``mx-smi`` 命令输出。

    同时支持两种输出形态：启用 sGPU-M 切片时的 32GB 分片视图，以及整卡
    64GB 视图；解析失败时同样回退到合成数据。
    """

    def collect(self, cfg: AgentConfig, state: BackendRuntimeState) -> HardwareSample:
        """解析 mx-smi 文本，优先匹配 sGPU 切片行，再匹配整卡行。"""
        try:
            out = subprocess.check_output(["mx-smi"], text=True, timeout=3)
            # 优先匹配 sGPU 切片遥测（例如 "| 002 0 0 50% | 0/32000 MiB | 0% |"）：
            # 切片模式下这是调度真正关心的资源视图，故优先级高于整卡行。
            sgpu_m = re.search(
                r"\|\s*\d+\s+\d+\s+\d+\s+\d+%\s*\|\s*(\d+(?:\.\d+)?)\s*/\s*(\d+(?:\.\d+)?)\s*(MiB|GiB|MB|GB)\s*\|\s*(\d+(?:\.\d+)?)%",
                out,
                re.I,
            )
            # 功耗字段是可选的，缺失时用配置中的功耗基线。
            pwr_m = re.search(r"(\d+(?:\.\d+)?)\s*W\b", out, re.I)
            if sgpu_m:
                scale = _unit_scale(sgpu_m.group(3))
                return HardwareSample(
                    util_ratio=float(sgpu_m.group(4)) / 100.0,
                    mem_used_bytes=float(sgpu_m.group(1)) * scale,
                    mem_total_bytes=float(sgpu_m.group(2)) * scale,
                    power_watts=float(pwr_m.group(1)) if pwr_m else cfg.base_power_watts,
                    measured_power=pwr_m is not None,
                )

            # 整卡视图：利用率可能以表格列或 "GPU Util: xx%" 文本形式出现，
            # 因此准备两种正则依次尝试。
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
                # 已用显存的单位可能被省略，此时沿用总量单位。
                used_unit = (mem_m.group(2) or tot_unit).lower()
                used_val = float(mem_m.group(1))
                tot_val = float(mem_m.group(3))
                return HardwareSample(
                    util_ratio=float(util_m.group(1)) / 100.0,
                    mem_used_bytes=used_val * _unit_scale(used_unit),
                    mem_total_bytes=tot_val * _unit_scale(tot_unit),
                    power_watts=float(pwr_m.group(1)) if pwr_m else cfg.base_power_watts,
                    measured_power=pwr_m is not None,
                )
        except Exception as exc:
            # mx-smi 缺失或输出格式变化时不让指标接口报错，记录日志并降级。
            logger.warning("mx-smi collect failed, falling back to MockCollector: %s", exc)
        return MockCollector().collect(cfg, state)


def build_collector(mode: str) -> BaseHardwareCollector:
    """按配置中的模式名创建对应的采集器实例。

    :param mode: ``mock`` / ``nvidia`` / ``metax``；未知值统一回退到 Mock，
        保证历史或手误的配置不会导致启动失败。
    :return: 采集器实例。
    """
    collectors = {
        "mock": MockCollector,
        "nvidia": NvidiaCollector,
        "metax": MetaxCollector,
    }
    return collectors.get(mode, MockCollector)()


# 统一 Prometheus 指标 schema（见项目提案 project-proposal.md §5.1）。
# 标签分两类：NODE_LABELS 描述节点级异构属性，MODEL_LABELS 在其基础上
# 增加模型名，便于按模型下钻推理指标。
NODE_LABELS = ["node_id", "gpu_model", "vendor", "mode"]
MODEL_LABELS = ["node_id", "gpu_model", "model_name"]

# 节点级硬件与冷启动指标：利用率 / 显存 / 功耗 / RTT / 下载与加载耗时。
HETERO_GPU_UTIL = Gauge("hetero_gpu_util_ratio", "Normalized GPU utilization [0-1]", NODE_LABELS)
HETERO_MEM_USED = Gauge("hetero_gpu_mem_used_bytes", "Used GPU memory in bytes", NODE_LABELS)
HETERO_MEM_TOTAL = Gauge("hetero_gpu_mem_total_bytes", "Total GPU memory in bytes", NODE_LABELS)
HETERO_POWER_WATTS = Gauge("hetero_gpu_power_watts", "GPU power draw in watts", NODE_LABELS)
HETERO_GPU_REAL = Gauge("hetero_gpu_sample_real", "Hardware sample from a device collector", NODE_LABELS)
HETERO_NODE_RTT_MS = Gauge("hetero_node_rtt_ms", "Configured mock RTT in ms", NODE_LABELS)
NODE_RUNNING = Gauge("hetero_node_requests_running", "Running requests across engines", NODE_LABELS)
NODE_WAITING = Gauge("hetero_node_requests_waiting", "Largest engine queue", NODE_LABELS)
NODE_KV = Gauge("hetero_node_kv_cache_usage_ratio", "Maximum engine KV usage", NODE_LABELS)
STAGE_DOWNLOAD_SECONDS = Gauge("stage_download_seconds", "Drive to NVMe warm-up duration", NODE_LABELS)
ENGINE_LOAD_SECONDS = Gauge("engine_load_seconds", "Inference engine startup duration", NODE_LABELS)

# 模型级推理指标：请求数、KV 缓存使用率，以及 TTFT / TPOT 延迟直方图。
# bucket 区间参考 vLLM 常用分布，便于直接对接现有 Grafana 面板。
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

# 进程级单例：配置在导入时读取；运行状态以配置为初值，并按预置模型
# 初始化每个模型的运行请求数为 0。
cfg = AgentConfig()
engine = None
if os.getenv("ENGINE_GPU_UUID"):
    import hmac
    import secrets
    if __package__:
        from .managed_engine import ManagedEngine
    else:
        from managed_engine import ManagedEngine
    engine = ManagedEngine(cfg)
state = BackendRuntimeState(
    serving_mode=cfg.default_serving_mode,
    sim_rtt_ms=cfg.sim_rtt_ms,
    instance_count=cfg.instance_count,
    model_running={m: 0 for m in cfg.served_models},
)
collector = build_collector(cfg.mode)
_last_sample: Optional[HardwareSample] = None
_last_sample_ts: float = 0.0
_sample_lock: Optional[asyncio.Lock] = None
_mock_sem: Optional[asyncio.Semaphore] = None


def _compute_mock_kv_ratio(c: AgentConfig, st: BackendRuntimeState) -> float:
    if st.injected_kv_cache_ratio is not None:
        return st.injected_kv_cache_ratio
    if c.mock_kv_capacity_tokens > 0:
        return min(0.98, st.active_kv_tokens / float(c.mock_kv_capacity_tokens))
    return min(0.95, st.active_requests * 0.08)


def _get_mock_semaphore() -> Optional[asyncio.Semaphore]:
    global _mock_sem
    if cfg.mock_max_running <= 0:
        return None
    if _mock_sem is None:
        _mock_sem = asyncio.Semaphore(cfg.mock_max_running)
    return _mock_sem


def _apply_hardware_sample(sample: HardwareSample) -> HardwareSample:
    """将硬件采样快照写入节点级 Prometheus 仪表。"""
    n_labels = (cfg.node_id, cfg.gpu_model, cfg.vendor, cfg.mode)
    HETERO_GPU_REAL.labels(*n_labels).set(int(not sample.simulated and cfg.mode != "mock"))
    HETERO_GPU_UTIL.labels(*n_labels).set(sample.util_ratio)
    HETERO_MEM_USED.labels(*n_labels).set(sample.mem_used_bytes)
    HETERO_MEM_TOTAL.labels(*n_labels).set(sample.mem_total_bytes)
    HETERO_POWER_WATTS.labels(*n_labels).set(sample.power_watts)
    STAGE_DOWNLOAD_SECONDS.labels(*n_labels).set(cfg.stage_download_seconds)
    ENGINE_LOAD_SECONDS.labels(*n_labels).set(cfg.engine_load_seconds)
    return sample


def _apply_state_metrics() -> None:
    """将内存态的 RTT 与排队/KV 指标同步到 Prometheus 仪表（不触发硬件子进程）。"""
    n_labels = (cfg.node_id, cfg.gpu_model, cfg.vendor, cfg.mode)
    if cfg.mode == "mock":
        HETERO_NODE_RTT_MS.labels(*n_labels).set(state.sim_rtt_ms)

    # 代理模式只使用上游样本，后台硬件轮询不得覆盖正在上报的负载。
    if cfg.upstream_vllm_url:
        return

    # KV 比例与 MockCollector 使用同一套估算规则，确保指标之间自洽。
    kv_ratio = _compute_mock_kv_ratio(cfg, state)
    total_waiting = state.real_waiting + state.injected_waiting
    NODE_RUNNING.labels(*n_labels).set(sum(state.model_running.values()))
    NODE_WAITING.labels(*n_labels).set(total_waiting)
    NODE_KV.labels(*n_labels).set(kv_ratio)
    # 同一等待数 / KV 比例会写到每个模型上：单模型节点语义等价，
    # 多模型场景下表示各模型共享节点级拥塞信号。
    for model in cfg.served_models:
        m_labels = (cfg.node_id, cfg.gpu_model, model)
        VLLM_RUNNING.labels(*m_labels).set(state.model_running.get(model, 0))
        VLLM_WAITING.labels(*m_labels).set(total_waiting)
        VLLM_KV_USAGE.labels(*m_labels).set(kv_ratio)


def _current_sample() -> HardwareSample:
    """纯读当前硬件快照（无副作用，不触发外部采集子进程，不改写全局 Gauge）。"""
    if isinstance(collector, MockCollector):
        return collector.collect(cfg, state)
    if _last_sample is not None:
        return _last_sample
    return HardwareSample(0.0, 0.0, cfg.vram_total_gb * GIB, cfg.base_power_watts)


def refresh_metrics() -> HardwareSample:
    """同步刷新硬件快照与所有 Prometheus 仪表（用于启动期初始化）。"""
    global _last_sample, _last_sample_ts
    sample = collector.collect(cfg, state)
    _last_sample = sample
    _last_sample_ts = time.monotonic()
    _apply_hardware_sample(sample)
    _apply_state_metrics()
    return sample


async def refresh_metrics_async(force: bool = False) -> HardwareSample:
    """异步刷新 Prometheus 仪表，并对真实硬件采集执行 TTL 节流。

    把可能触发阻塞子进程（``nvidia-smi`` / ``mx-smi``）的 ``collector.collect``
    放入线程池执行，并在 ``HARDWARE_SAMPLE_TTL_S`` 窗口内复用快照，防止多路
    ``/metrics`` 并发抓取把采集放大成 N 倍。
    """
    global _last_sample, _last_sample_ts, _sample_lock
    if isinstance(collector, MockCollector):
        sample = collector.collect(cfg, state)
        _last_sample = sample
        _last_sample_ts = time.monotonic()
        _apply_hardware_sample(sample)
        _apply_state_metrics()
        return sample

    if _sample_lock is None:
        _sample_lock = asyncio.Lock()

    async with _sample_lock:
        now = time.monotonic()
        if force or _last_sample is None or (now - _last_sample_ts) >= HARDWARE_SAMPLE_TTL_S:
            sample = await asyncio.to_thread(collector.collect, cfg, state)
            _last_sample = sample
            _last_sample_ts = time.monotonic()
            _apply_hardware_sample(sample)
        else:
            sample = _last_sample
    _apply_state_metrics()
    return sample


upstream_client: Optional[httpx.AsyncClient] = None


def _sync_upstream_vllm_metrics(prom_text: str) -> None:
    """解析上游 vLLM 的 ``/metrics`` 文本并更新归一化后的 vLLM 仪表。

    :param prom_text: 上游返回的 Prometheus 文本（含 ``# HELP`` 等注释行）。
    :return: 更新节点总量和兼容旧面板的模型序列。

    同时兼容带冒号与不带冒号（``vllm:xxx`` / ``vllm_xxx``）两种指标名。
    """
    running_total = None
    waiting_max = None
    kv_max = None
    for line in prom_text.splitlines():
        line = line.strip()
        # 跳过空行与 "# HELP / # TYPE" 注释行。
        if not line or line.startswith("#"):
            continue
        # 样本值后可能附带时间戳，标签值中也可能包含空格。
        parts = line.rsplit("}", 1)[-1].split() if "{" in line else line.split()[1:]
        if not parts:
            continue
        # 去掉标签部分（"{...}"），只保留指标名用于匹配。
        metric_name = line.split()[0].split("{", 1)[0]
        try:
            val = float(parts[0])
            if not math.isfinite(val) or val < 0:
                continue
        except ValueError:
            continue
        # running 取求和：多行累加得到节点总并发数；waiting 与 KV 比例取
        # 最大值，反映最拥塞实例而不被平均值稀释。
        if metric_name in ("vllm:num_requests_running", "vllm_num_requests_running"):
            running_total = (running_total or 0.0) + val
        elif metric_name in ("vllm:num_requests_waiting", "vllm_num_requests_waiting"):
            waiting_max = max(waiting_max or 0.0, val)
        # vLLM V1 将 KV 缓存使用率改名为 kv_cache_usage_perc，需同时兼容旧名。
        elif metric_name in (
            "vllm:gpu_cache_usage_perc",
            "vllm_gpu_cache_usage_perc",
            "vllm:kv_cache_usage_perc",
            "vllm_kv_cache_usage_perc",
        ):
            if val <= 1:
                kv_max = max(kv_max or 0.0, val)

    # 多个模型别名可能指向同一引擎，网关优先使用无模型标签的节点总量。
    labels = (cfg.node_id, cfg.gpu_model, cfg.vendor, cfg.mode)
    running_total = running_total if running_total is not None else math.nan
    waiting_max = waiting_max if waiting_max is not None else math.nan
    NODE_RUNNING.labels(*labels).set(running_total)
    NODE_WAITING.labels(*labels).set(waiting_max)
    NODE_KV.labels(*labels).set(kv_max if kv_max is not None else math.nan)
    # 保留旧面板使用的模型标签。
    for model in cfg.served_models:
        m_labels = (cfg.node_id, cfg.gpu_model, model)
        VLLM_RUNNING.labels(*m_labels).set(running_total)
        VLLM_WAITING.labels(*m_labels).set(waiting_max)
        VLLM_KV_USAGE.labels(*m_labels).set(kv_max if kv_max is not None else math.nan)


async def _refresh_upstream_state() -> bool:
    """探测失败只影响就绪状态，存活探针仍返回 200。"""
    if not cfg.upstream_vllm_url or upstream_client is None:
        return True
    try:
        # 先探活：不健康则直接判定失败，不再请求后续接口。
        h_resp = await upstream_client.get(f"{cfg.upstream_vllm_url}/health", timeout=2.5)
        if h_resp.status_code != 200:
            return False
        m_resp = await upstream_client.get(f"{cfg.upstream_vllm_url}/v1/models", timeout=2.5)
        if m_resp.status_code == 200:
            models = [d.get("id") for d in m_resp.json().get("data", []) if d.get("id")]
            # 仅在上游确实返回模型时才覆盖，避免空列表误清空本地服务列表。
            if engine:
                return engine.model in models
            if models:
                cfg.served_models = models
        elif engine:
            return False
        return True
    except Exception as exc:
        # 网络抖动等异常一律视为上游不可用，并记录告警便于排查。
        logger.warning("upstream vLLM health probe failed: %s", exc)
        return False


async def _hardware_poll_loop() -> None:
    """后台定时刷新真实硬件采样快照，让 GET 路由纯读缓存且不放大子进程调用。"""
    while True:
        await asyncio.sleep(HARDWARE_POLL_INTERVAL_S)
        try:
            await refresh_metrics_async()
        except Exception as exc:
            logger.warning("background hardware poll failed: %s", exc)


@asynccontextmanager
async def lifespan(_: FastAPI):
    """FastAPI 生命周期钩子：启动时准备代理客户端、初始化指标并启动后台采样，关闭时释放资源。"""
    global upstream_client
    if engine:
        engine.acquire()
    if cfg.upstream_vllm_url:
        upstream_client = httpx.AsyncClient(timeout=httpx.Timeout(180.0, connect=5.0))
    refresh_metrics()
    poll_task: Optional[asyncio.Task[None]] = None
    if not isinstance(collector, MockCollector):
        poll_task = asyncio.create_task(_hardware_poll_loop())
    try:
        yield
    finally:
        if engine:
            await engine.close()
        if poll_task is not None:
            poll_task.cancel()
            try:
                await poll_task
            except asyncio.CancelledError:
                pass
        if upstream_client is not None:
            await upstream_client.aclose()
            upstream_client = None


# 全局 FastAPI 应用：所有路由通过装饰器注册到该实例，由 uvicorn 加载。
app = FastAPI(title="KubeHetero-AI Node Agent", version="0.1.0", lifespan=lifespan)


class InferenceDrain:
    """ASGI 调用覆盖响应体发送和流式断连清理。每个后端使用单进程 Agent。"""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] != "/v1/chat/completions":
            return await self.app(scope, receive, send)
        # 同一事件循环内检查模式与引擎就绪状态并占用名额，中间不能 await。
        if state.serving_mode != "online" or (engine and engine.snapshot()["engine_phase"] != "Ready"):
            response = JSONResponse({"detail": f"inference unavailable: {state.serving_mode}"}, status_code=503)
            return await response(scope, receive, send)
        if state.injected_error_code is not None:
            response = JSONResponse(
                {"detail": f"injected error: {state.injected_error_code}"},
                status_code=state.injected_error_code,
            )
            return await response(scope, receive, send)
        if state.ready_after_monotonic > 0 and time.monotonic() < state.ready_after_monotonic:
            response = JSONResponse({"detail": "mock engine loading"}, status_code=503)
            return await response(scope, receive, send)
        state.inflight_requests += 1
        try:
            await self.app(scope, receive, send)
        finally:
            state.inflight_requests -= 1


app.add_middleware(InferenceDrain)


class ChatMessage(BaseModel):
    """OpenAI 兼容的聊天消息：``role`` 为角色，``content`` 可为文本或结构化内容。"""

    role: str
    content: Any


class StreamOptions(BaseModel):
    """流式响应选项：``include_usage`` 为 True 时在末尾附带 usage 数据块。"""

    include_usage: bool = False
    continuous_usage_stats: bool = False


class ChatCompletionRequest(BaseModel):
    """聊天补全请求体（OpenAI 兼容子集）。

    ``max_tokens`` 限制在 1..8192；``stream`` 决定返回普通 JSON 还是 SSE
    流；``stream_options`` 控制是否逐块或在结束时报告用量。
    """

    model: str
    messages: List[ChatMessage]
    max_tokens: int = Field(default=64, ge=1, le=8192)
    temperature: float = 0.7
    stream: bool = False
    stream_options: Optional[StreamOptions] = None


class BackendStatePatch(BaseModel):
    """``/admin/backend_state`` 的部分更新请求体。

    所有字段均可选：请求中缺省的字段保持原值；数值字段带范围约束
    （等待数 0..500、KV 比例 0..1、RTT 0..5000ms、逻辑实例数 1..8），防止外部
    控制器注入越界值破坏模拟数据。
    """

    model_config = ConfigDict(extra="forbid")
    serving_mode: Optional[Literal["online", "offline", "sleeping"]] = None
    injected_waiting: Optional[int] = Field(default=None, ge=0, le=500)
    injected_kv_cache_ratio: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    injected_error_code: Optional[int] = Field(default=None, ge=0, le=599)
    sim_rtt_ms: Optional[float] = Field(default=None, ge=0.0, le=5000.0)
    instance_count: Optional[int] = Field(default=None, ge=1, le=8)


def _estimate_prompt_tokens(messages: List[ChatMessage]) -> int:
    """粗略估算提示词 token 数（模拟场景无需精确分词）。

    先把非字符串内容序列化为 JSON 再拼接；按“约 3 个字符一个 token”的
    经验值折算，并设下限 8，避免极短输入得到 0。
    """
    text = " ".join(
        m.content if isinstance(m.content, str) else json.dumps(m.content, ensure_ascii=False)
        for m in messages
    )
    return max(8, len(text) // 3)


def _synthesize_tokens(model: str, count: int) -> List[str]:
    """生成 ``count`` 个用于模拟的 token 片段（循环取词表）。

    片段内容带上了节点 GPU 型号与厂商，使响应体本身也携带异构环境标识；
    ``model`` 参数保留以贴合真实引擎接口形态，当前不参与生成。

    :param model: 请求模型名（当前未使用）。
    :param count: 需要生成的 token 个数。
    :return: 长度恰为 ``count`` 的字符串片段列表。
    """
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


async def _serving_status() -> Tuple[bool, str]:
    """Whether this agent currently serves inference, and why not if it does not."""
    if engine and engine.snapshot()["engine_phase"] != "Ready":
        return False, "engine not ready"
    if state.serving_mode != "online":
        return False, f"inference unavailable: {state.serving_mode}"
    if state.injected_error_code is not None:
        return False, f"injected error: {state.injected_error_code}"
    if state.ready_after_monotonic > 0 and time.monotonic() < state.ready_after_monotonic:
        return False, "mock engine loading"
    if cfg.upstream_vllm_url and not await _refresh_upstream_state():
        return False, "upstream vLLM engine not ready"
    return True, ""


@app.get("/experiment/device")
async def experiment_device():
    if os.getenv("EXPERIMENT_DEVICE_CHECK") != "1" or cfg.mode not in ("metax", "nvidia"):
        raise HTTPException(404, "device checks disabled")

    def inspect():
        if cfg.mode == "metax":
            from metax_probe import collect
            sample = collect(external=True)
            sample.pop("pids")
            return sample
        raw = subprocess.check_output(["nvidia-smi", "--query-gpu=uuid,name,memory.used,memory.total",
                                       "--format=csv,noheader,nounits"], text=True, timeout=4)
        device, name, used, total = map(str.strip, raw.strip().split(","))
        if "A100" not in name or not device.startswith("GPU-") or not 0 <= int(used) <= int(total):
            raise ValueError("unexpected A100 evidence")
        return dict(uuid=device, used_mib=int(used), total_mib=int(total), shared=False)

    try:
        data = await asyncio.to_thread(inspect)
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        raise HTTPException(503, "device identity or telemetry unavailable") from exc
    return dict(data, node_id=cfg.node_id)


@app.get("/health")
async def health() -> JSONResponse:
    """进程存活检查（Liveness）：进程可达即返回 200。

    接流模式与上游就绪状态通过响应体中的 `serving_mode` 与 `ready` 字段返回，避免将进程存活探针与接流模式绑定，
    防止 offline 后端被 kubelet 误重启后回落默认在线状态。
    """
    ready, reason = await _serving_status()
    sample = _current_sample()
    body = {
        "status": "ok",
        "node_id": cfg.node_id,
        "mode": cfg.mode,
        "gpu_util_ratio": sample.util_ratio,
        "power_watts": sample.power_watts if _last_sample and sample.measured_power and not sample.simulated else None,
        "sample_age_s": time.monotonic() - _last_sample_ts if _last_sample is not None else None,
        "hardware_sample_real": _last_sample is not None and not sample.simulated and cfg.mode != "mock",
        "proxy_enabled": bool(cfg.upstream_vllm_url),
        "inflight_requests": state.inflight_requests,
        "serving_mode": state.serving_mode,
        "ready": ready,
        "gpu_model": cfg.gpu_model,
        "vendor": cfg.vendor,
        "vram_total_gb": round(sample.mem_total_bytes / GIB, 2),
        "sim_rtt_ms": state.sim_rtt_ms,
        "served_models": cfg.served_models,
        "model_deployments": {
            name: cfg.deployments[name] for name in cfg.served_models if name in cfg.deployments
        },
    }
    if engine:
        body.update(engine.snapshot())
    if reason:
        body["not_ready_reason"] = reason
    return JSONResponse(body)


@app.get("/ready")
async def readiness() -> JSONResponse:
    """Readiness for an always-on backend: 503 until inference can actually be served.

    Do not wire this to the Service of an elastic backend: the control plane has to reach the agent
    precisely while the backend is offline, and a not-ready endpoint is removed from the Service.
    """
    ready, reason = await _serving_status()
    if not ready:
        raise HTTPException(status_code=503, detail=reason)
    return JSONResponse({"status": "ready", "node_id": cfg.node_id, "serving_mode": state.serving_mode})


@app.get("/metrics")
async def metrics() -> Response:
    """Prometheus 拉取端点：先刷新本地与上游指标，再返回最新快照。

    ``generate_latest`` 序列化 prometheus_client 注册表中的所有指标；
    ``CONTENT_TYPE_LATEST`` 保证返回正确的文本格式 Content-Type。
    """
    await refresh_metrics_async()
    # 引擎停止或加载时仍需抓取本地阶段耗时。
    if cfg.upstream_vllm_url and (not engine or engine.snapshot()["engine_phase"] == "Ready"):
        # 网关并行请求 /health 和 /metrics，只有后者触发上游指标抓取。
        if upstream_client is None:
            raise HTTPException(status_code=503, detail="upstream client unavailable")
        try:
            resp = await upstream_client.get(f"{cfg.upstream_vllm_url}/metrics", timeout=2.5)
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            logger.warning("upstream metrics unavailable: %s", exc)
            raise HTTPException(status_code=503, detail="upstream metrics unavailable") from exc
        _sync_upstream_vllm_metrics(resp.text)
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/models")
async def list_models() -> Dict[str, Any]:
    """返回 OpenAI 兼容的模型列表。

    代理模式下优先转发上游响应；上游不可达或本地模拟模式下，用
    ``cfg.served_models`` 现场构造列表。``created`` 使用当前时间戳，
    因为模拟模型没有真实的创建时间。
    """
    if cfg.upstream_vllm_url and upstream_client is not None:
        try:
            r = await upstream_client.get(f"{cfg.upstream_vllm_url}/v1/models", timeout=5.0)
            if r.status_code == 200:
                return r.json()
        except Exception as exc:
            # 上游短暂不可用时回退到本地列表，不影响调用方枚举模型。
            logger.warning("upstream /v1/models failed, falling back to local list: %s", exc)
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


@app.get("/admin/backend_state")
async def get_backend_state() -> Dict[str, Any]:
    """纯读当前接流模式与最近一次硬件快照（不触发硬件子进程，不改写全局 Gauge）。"""
    sample = _current_sample()
    ready, _ = await _serving_status()
    return {
        "node_id": cfg.node_id,
        "gpu_model": cfg.gpu_model,
        "serving_mode": state.serving_mode,
        "ready": ready,
        "active_requests": state.active_requests,
        "real_waiting": state.real_waiting,
        "injected_waiting": state.injected_waiting,
        "injected_kv_cache_ratio": state.injected_kv_cache_ratio,
        "injected_error_code": state.injected_error_code,
        "sim_rtt_ms": state.sim_rtt_ms,
        "instance_count": state.instance_count,
        "gpu_util_ratio": round(sample.util_ratio, 4),
    }


@app.post("/admin/engine")
async def reconcile_engine(request: Request):
    if engine is None:
        raise HTTPException(409, "engine lifecycle management is disabled on this agent")
    raw = await request.body()
    signature = hmac.digest(engine.token.encode(), raw, "sha256").hex()
    if not secrets.compare_digest(request.headers.get("x-engine-signature", ""), signature):
        raise HTTPException(403, "invalid engine signature")
    body = await request.json()
    if (body.get("device_uuid") != engine.device or body.get("allocation") != engine.owner
            or body.get("revision") != engine.revision or body.get("mode") not in ("online", "offline", "sleep", "batch")):
        raise HTTPException(409, "invalid engine binding or stale command")
    engine.revision = secrets.token_hex(16)
    if body["mode"] == "batch":
        try:
            engine.request_batch(body.get("pod_uid"), state)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
    else:
        engine.request(body["mode"] == "online", state, sleep=body["mode"] == "sleep")
    return engine.snapshot()


@app.post("/batch/v1/chat/completions")
async def batch_inference(request: Request):
    if not engine or not engine.batch_token or not secrets.compare_digest(
            request.headers.get("authorization", ""), "Bearer " + engine.batch_token):
        raise HTTPException(403, "invalid batch credential")
    body = await request.json()
    if not isinstance(body, dict) or body.get("stream"):
        raise HTTPException(400, "only non-streaming batch requests are supported")
    pod = request.headers.get("x-batch-pod")
    if (not pod or pod != engine.batch_pod or not engine.batch_ready
            or time.monotonic() >= engine.batch_deadline or state.serving_mode != "offline"):
        raise HTTPException(503, "batch worker not admitted")
    async with httpx.AsyncClient(timeout=120, trust_env=False) as client:
        try:
            result = await client.post(engine.batch_url + "/v1/chat/completions", json=body)
        except httpx.TransportError as exc:
            raise HTTPException(503, "batch engine interrupted") from exc
    if pod != engine.batch_pod or not engine.batch_ready or time.monotonic() >= engine.batch_deadline:
        raise HTTPException(503, "batch assignment expired")
    return Response(result.content, status_code=result.status_code, media_type="application/json")


@app.post("/admin/backend_state")
async def update_backend_state(patch: BackendStatePatch) -> Dict[str, Any]:
    """更新接流模式和模拟参数，不启动或卸载上游模型。

    只更新请求中显式提供的字段；在 ``state._lock`` 内完成整组赋值，
    保证并发请求看到一致的状态组合而非半更新状态；返回更新后的完整快照。
    """
    async with state._lock:
        if engine and patch.serving_mode is not None:
            raise HTTPException(409, "agent-managed mode requires a signed engine request")
        if patch.serving_mode is not None:
            prev_mode = state.serving_mode
            state.serving_mode = patch.serving_mode
            if patch.serving_mode == "online" and prev_mode != "online" and cfg.mock_warmup_seconds > 0:
                state.ready_after_monotonic = time.monotonic() + cfg.mock_warmup_seconds
            elif patch.serving_mode != "online":
                state.ready_after_monotonic = 0.0
                if patch.serving_mode == "offline":
                    state.prefix_cache.clear()
        if patch.injected_waiting is not None:
            state.injected_waiting = patch.injected_waiting
        if patch.injected_kv_cache_ratio is not None:
            state.injected_kv_cache_ratio = patch.injected_kv_cache_ratio
        if patch.injected_error_code is not None:
            state.injected_error_code = None if patch.injected_error_code == 0 else patch.injected_error_code
        if patch.sim_rtt_ms is not None:
            state.sim_rtt_ms = patch.sim_rtt_ms
        if patch.instance_count is not None:
            state.instance_count = patch.instance_count
    _apply_state_metrics()
    if isinstance(collector, MockCollector):
        _apply_hardware_sample(collector.collect(cfg, state))
    return await get_backend_state()


async def _proxy_chat_completions(raw_request: Request) -> Any:
    """把聊天补全请求透明代理到上游 vLLM，保持请求体与响应体原样转发。

    :param raw_request: 原始 FastAPI 请求；直接读取原始字节，避免重复
        序列化导致字段丢失。
    :return: 非流式返回 ``Response``；流式返回 ``StreamingResponse``。

    流式分支逐块转发，并在客户端断开时提前停止读取，避免无谓消耗上游连接。
    """
    assert upstream_client is not None
    raw_body = await raw_request.body()
    try:
        # 仅解析一次用于判断 stream 标志；转发时仍使用原始字节。
        payload = json.loads(raw_body)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"invalid JSON body: {exc}") from exc

    is_stream = bool(payload.get("stream", False))
    target_url = f"{cfg.upstream_vllm_url}/v1/chat/completions"

    if not is_stream:
        # 非流式：一次性转发并返回原始状态码与 Content-Type，超时/网络错误转为 504/502。
        try:
            r = await upstream_client.post(
                target_url,
                content=raw_body,
                headers={"Content-Type": "application/json"},
            )
        except httpx.TimeoutException as exc:
            logger.warning("upstream non-stream request timed out: %s", exc)
            raise HTTPException(status_code=504, detail=f"upstream timeout: {exc}") from exc
        except httpx.RequestError as exc:
            logger.warning("upstream non-stream request failed: %s", exc)
            raise HTTPException(status_code=502, detail=f"upstream error: {exc}") from exc
        return Response(
            content=r.content,
            status_code=r.status_code,
            media_type=r.headers.get("content-type", "application/json"),
        )

    req = upstream_client.build_request(
        "POST",
        target_url,
        content=raw_body,
        headers={"Content-Type": "application/json"},
    )
    try:
        resp = await upstream_client.send(req, stream=True)
    except httpx.TimeoutException as exc:
        logger.warning("upstream stream request timed out: %s", exc)
        raise HTTPException(status_code=504, detail=f"upstream timeout: {exc}") from exc
    except httpx.RequestError as exc:
        logger.warning("upstream stream request failed: %s", exc)
        raise HTTPException(status_code=502, detail=f"upstream error: {exc}") from exc

    if resp.status_code != 200:
        # 先读取并返回原始 HTTP 状态码与错误体，避免被 StreamingResponse 默认包成 200。
        try:
            err = await resp.aread()
        finally:
            await resp.aclose()
        return Response(
            content=err,
            status_code=resp.status_code,
            media_type=resp.headers.get("content-type", "application/json"),
        )

    async def upstream_sse() -> AsyncGenerator[bytes, None]:
        try:
            async for chunk in resp.aiter_bytes():
                # 客户端已断开则立即停止，避免继续拉取上游数据。
                if await raw_request.is_disconnected():
                    break
                if chunk:
                    yield chunk
        finally:
            await resp.aclose()

    return StreamingResponse(upstream_sse(), media_type="text/event-stream")


def _prefix_key_and_tokens(model: str, messages: List[ChatMessage]) -> Tuple[str, int]:
    if not messages:
        return "", 0
    first = messages[0]
    text = first.content if isinstance(first.content, str) else json.dumps(first.content, ensure_ascii=False)
    if not text.strip():
        return "", 0
    h = hashlib.sha256(f"{len(model)}:{model}{len(first.role)}:{first.role}{len(text)}:{text}".encode("utf-8")).hexdigest()[:32]
    return h, max(8, len(text) // 3)


def _lookup_and_record_prefix(key: str, prefix_tokens: int, prompt_tokens: int) -> int:
    if not key or cfg.mock_prefix_discount <= 0:
        return 0
    cached = state.prefix_cache.get(key)
    if cached is not None:
        state.prefix_cache.move_to_end(key)
        return min(cached, prompt_tokens)
    state.prefix_cache[key] = min(prefix_tokens, prompt_tokens)
    while len(state.prefix_cache) > 2048:
        state.prefix_cache.popitem(last=False)
    return 0


@app.post("/v1/chat/completions")
async def chat_completions(raw_request: Request) -> Any:
    """OpenAI 兼容的聊天补全接口（节点本地模拟 / 上游代理二选一）。

    处理顺序：校验后端在线 → 若配置上游则转发 → 否则解析请求、校验
    模型、等待并发名额、按配置延迟生成响应。

    关键约束：无论正常结束、异常还是客户端中途断开，都必须在 ``finally``
    中归还等待计数、并发信号量与 KV 占用，避免状态泄漏。
    """
    if state.serving_mode != "online":
        raise HTTPException(status_code=503, detail=f"inference unavailable: {state.serving_mode}")
    if state.injected_error_code is not None:
        raise HTTPException(status_code=state.injected_error_code, detail=f"injected error: {state.injected_error_code}")
    if state.ready_after_monotonic > 0 and time.monotonic() < state.ready_after_monotonic:
        raise HTTPException(status_code=503, detail="mock engine loading")
    # 代理模式：直接把请求交给上游，本地不做任何模拟生成。
    if cfg.upstream_vllm_url and upstream_client is not None:
        return await _proxy_chat_completions(raw_request)

    req = ChatCompletionRequest.model_validate(await raw_request.json())
    if req.model not in cfg.served_models:
        raise HTTPException(status_code=404, detail=f"model {req.model} not served on {cfg.node_id}")

    req_id = f"chatcmpl-{uuid.uuid4().hex[:16]}"
    prompt_tokens = _estimate_prompt_tokens(req.messages)
    out_tokens_target = min(req.max_tokens, 64)
    tokens = _synthesize_tokens(req.model, out_tokens_target)
    kv_tokens = prompt_tokens + out_tokens_target

    sem = _get_mock_semaphore()
    acquired_sem = False
    if sem is not None:
        async with state._lock:
            state.real_waiting += 1
        _apply_state_metrics()
        try:
            await sem.acquire()
            acquired_sem = True
        finally:
            async with state._lock:
                state.real_waiting = max(0, state.real_waiting - 1)
            _apply_state_metrics()

    # 在锁内同时更新总并发、模型计数、KV 占用与前缀缓存命中。
    prefix_key, prefix_tokens = _prefix_key_and_tokens(req.model, req.messages)
    async with state._lock:
        state.active_requests += 1
        state.model_running[req.model] = state.model_running.get(req.model, 0) + 1
        state.active_kv_tokens += kv_tokens
        running_now = state.active_requests
        cached_tokens = _lookup_and_record_prefix(prefix_key, prefix_tokens, prompt_tokens)
    _apply_state_metrics()

    dep = cfg.deployments.get(req.model, {})
    base_tpot_ms = float(dep.get("tpot_ms", cfg.tpot_ms))
    tpot_slope_ms = float(dep.get("tpot_slope_ms", cfg.mock_tpot_slope_ms))
    prefill_ms_per_tok = dep.get("prefill_ms_per_tok")
    effective_prompt = max(0, prompt_tokens - int(cached_tokens * cfg.mock_prefix_discount))

    if prefill_ms_per_tok is not None or cfg.mock_prefix_discount > 0 or cfg.mock_max_running > 0:
        slope = float(prefill_ms_per_tok) if prefill_ms_per_tok is not None else (0.05 if cfg.vendor == "nvidia" else 0.09)
        prefill_delay_s = state.sim_rtt_ms / 1000.0 + min(3.0, (effective_prompt * slope) / 1000.0)
    else:
        prefill_delay_s = (
            state.sim_rtt_ms / 1000.0
            + min(1.5, prompt_tokens / 12000.0)
            + max(0, running_now - 1) * 0.015
        )
    tpot_s = (base_tpot_ms + max(0, running_now - 1) * tpot_slope_ms) / 1000.0
    m_labels = (cfg.node_id, cfg.gpu_model, req.model)

    def _build_usage(completion_count: int) -> Dict[str, Any]:
        u: Dict[str, Any] = {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_count,
            "total_tokens": prompt_tokens + completion_count,
        }
        if cfg.mock_prefix_discount > 0:
            u["prompt_tokens_details"] = {"cached_tokens": cached_tokens}
        return u

    released = False

    async def release_request_capacity() -> None:
        """归还本次请求占用的并发额度、KV 占用与信号量。"""
        nonlocal released
        if released:
            return
        released = True
        async with state._lock:
            state.active_requests = max(0, state.active_requests - 1)
            state.model_running[req.model] = max(0, state.model_running.get(req.model, 1) - 1)
            state.active_kv_tokens = max(0, state.active_kv_tokens - kv_tokens)
        if acquired_sem and sem is not None:
            sem.release()
        _apply_state_metrics()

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
                "usage": _build_usage(len(tokens)),
                "x_hetero_node": cfg.node_id,
                "x_gpu_model": cfg.gpu_model,
            }
        finally:
            await release_request_capacity()

    include_usage = bool(req.stream_options and req.stream_options.include_usage)

    async def sse_stream() -> AsyncGenerator[str, None]:
        """按 SSE 协议逐 token 产出数据块，并在结束时归还并发额度。"""
        t0 = time.perf_counter()
        try:
            await asyncio.sleep(prefill_delay_s)
            VLLM_TTFT.labels(*m_labels).observe(time.perf_counter() - t0)
            created = int(time.time())
            for idx, tok in enumerate(tokens):
                if await raw_request.is_disconnected():
                    return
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
                if include_usage and req.stream_options.continuous_usage_stats:
                    chunk["usage"] = _build_usage(idx + 1)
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
                    "usage": _build_usage(len(tokens)),
                }
                yield f"data: {json.dumps(usage_chunk, ensure_ascii=False)}\n\n"

            yield "data: [DONE]\n\n"
        finally:
            await release_request_capacity()

    return StreamingResponse(sse_stream(), media_type="text/event-stream")
