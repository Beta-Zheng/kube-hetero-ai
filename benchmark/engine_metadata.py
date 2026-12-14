"""Read vLLM runtime facts without archiving command lines or credentials."""
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import requests


def engine_flags(argv, port, model):
    options = {}
    for i, arg in enumerate(argv):
        name, _, value = arg.partition("=")
        if name in {"--enforce-eager", "--enable-prefix-caching", "--language-model-only"}:
            options[name[2:].replace("-", "_")] = value.lower() != "false"
        elif name in {"--port", "--served-model-name", "--max-num-seqs", "--max-num-batched-tokens",
                      "--gpu-memory-utilization", "--revision", "--reasoning-parser", "--quantization",
                      "--dtype", "--tensor-parallel-size"}:
            value = value or (argv[i + 1] if i + 1 < len(argv) else "")
            if value and not value.startswith("--"):
                options[name[2:].replace("-", "_")] = value
    if options.pop("port", "8000") != str(port) or options.pop("served_model_name", None) != model:
        raise ValueError("Engine PID does not match the requested port and model alias")
    return options


def runtime(base, model):
    def get(path):
        response = requests.get(base + path, timeout=10)
        response.raise_for_status()
        return response.json()

    models = get("/v1/models")["data"]
    served = next((item for item in models if item["id"] == model), None)
    if not served:
        raise ValueError(f"Model {model} is not served")
    try:
        version = get("/version").get("version")
    except (requests.RequestException, ValueError):
        version = None
    gpu = subprocess.check_output(
        ["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader"],
        text=True, timeout=10).strip()
    flags = {}
    if pid := os.getenv("KHA_ENGINE_PID"):
        argv = Path(f"/proc/{int(pid)}/cmdline").read_bytes().decode().split("\0")
        flags = engine_flags(argv, urlsplit(base).port, model)
    return dict(model=model, gpu=gpu, vllm=version, max_model_len=served.get("max_model_len"),
                started_at=datetime.now(timezone.utc).isoformat(), engine_flags=flags,
                enforce_eager=flags.get("enforce_eager"), rust_frontend=None, revision=flags.get("revision"))
