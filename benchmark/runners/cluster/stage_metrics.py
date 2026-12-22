"""Capture stable per-pod Prometheus counters and summarize a test interval (REQUIRES_CLUSTER)."""
import argparse
import collections
import json
import re
import subprocess
import time
import urllib.request
from pathlib import Path


def snapshot(namespace):
    result = {}
    for service, port in (("gateway", 8080), ("gpu-allocation-controller", 8090)):
        raw = subprocess.check_output(
            ["kubectl", "-n", namespace, "get", "endpoints", service, "-o", "json"],
            timeout=15,
        )
        for subset in json.loads(raw)["subsets"]:
            for addr in subset.get("addresses", []):
                pod = addr["targetRef"]["uid"]
                with urllib.request.urlopen(f"http://{addr['ip']}:{port}/metrics", timeout=8) as resp:
                    lines = resp.read().decode().splitlines()
                values = {}
                for line in lines:
                    if line.startswith(("hetero_gateway_stage_duration_seconds_",
                                        "hetero_controller_stage_duration_seconds_",
                                        "process_start_time_seconds")):
                        key, value = line.split()[:2]
                        values[key] = float(value)
                if "process_start_time_seconds" not in values:
                    raise ValueError(f"Missing process identity for {pod}")
                result[pod] = values
    return {"at": time.time(), "pods": result}


def summarize(first, last):
    before, after = first["pods"], last["pods"]
    if not before or before.keys() != after.keys():
        raise ValueError("Pod set changed during the interval")
    totals = collections.defaultdict(collections.Counter)
    for pod, values in after.items():
        old = before[pod]
        if old["process_start_time_seconds"] != values["process_start_time_seconds"]:
            raise ValueError(f"Process restarted on {pod}")
        for key in old.keys() | values.keys():
            if key == "process_start_time_seconds":
                continue
            diff = values.get(key, 0) - old.get(key, 0)
            if diff < 0:
                raise ValueError(f"Counter reset on {pod}: {key}")
            stage = re.search(r'stage="([^"]+)"', key)[1]
            name, labels = key.split("{")
            field = name.rsplit("_", 1)[1]
            if field == "bucket":
                field = float(re.search(r'le="([^"]+)"', labels)[1])
            totals[name.split("_")[1] + "." + stage][field] += diff
    report = {}
    for stage, data in sorted(totals.items()):
        count = data["count"]
        if not count:
            continue
        buckets = sorted(b for b in data if isinstance(b, float))
        if data[float("inf")] != count:
            raise ValueError(f"Incomplete histogram for {stage}")
        row = {"n": int(count), "mean_ms": data["sum"] * 1000 / count}
        for pct in (50, 95, 99):
            bound = next(b for b in buckets if data[b] * 100 >= count * pct)
            row[f"p{pct}_upper_ms"] = bound * 1000 if bound != float("inf") else None
        report[stage] = row
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", default="kube-hetero-ai")
    parser.add_argument("--diff", nargs=2, type=Path)
    args = parser.parse_args()
    if args.diff:
        output = summarize(*(json.loads(f.read_text()) for f in args.diff))
    else:
        output = snapshot(args.namespace)
    print(json.dumps(output, indent=2, allow_nan=False))
