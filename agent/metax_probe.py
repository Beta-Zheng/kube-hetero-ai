#!/usr/bin/env python3
"""Read-only C500 evidence for one visible device. Never infer idle from failed commands."""
import argparse
import json
import os
import re
import subprocess
import uuid


def command(*args):
    return subprocess.run(["mx-smi", *args], check=True, timeout=3, text=True,
                          capture_output=True).stdout


def identity(listing):
    matches = re.findall(r"UUID\s*:\s*(?:(?:GPU|MX)-)?([a-f0-9-]{36})\b", listing, re.I)
    if len(matches) != 1 or not re.search(r"C5[05]0\b", listing, re.I):
        raise ValueError("expected one visible C500/C550 UUID")
    device = uuid.UUID(matches[0])
    if not device.int:
        raise ValueError("zero device UUID")
    return "MX-" + str(device)


def processes(table, index):
    header = re.search(r"\bGPU\s+PID\s+Process Name\s+GPU Memory", table, re.I)
    if not header:
        raise ValueError("missing GPU process table")
    result = []
    empty = False
    for line in table[header.end():].splitlines():
        line = line.strip(" |")
        if not line or re.fullmatch(r"[-+= ]+|Usage\s*\(MiB\)", line, re.I):
            continue
        if re.fullmatch(r"No (?:running )?process(?:es)?(?: found)?\.?", line, re.I):
            empty = True
            continue
        row = re.fullmatch(r"(\d+)\s+(\d+)\s+.+?\s+\d+(?:\s*MiB)?", line)
        if not row or int(row[1]) != index or int(row[2]) <= 0:
            raise ValueError("unrecognized or foreign GPU process")
        result.append(int(row[2]))
    if empty == bool(result):
        raise ValueError("incomplete GPU process evidence")
    return sorted(set(result))


def collect(expected=None, *, read=command, external=False):
    device = identity(read("-L"))
    if expected and expected.lower() != device.lower():
        raise ValueError("unexpected physical UUID")
    table = read()
    modes = re.findall(r"sgpu mode\s*:\s*(\w+)", read("sgpu", "--show-mode"), re.I)
    if len(modes) != 1:
        raise ValueError("unknown sGPU mode")
    if modes[0].lower() in ("enable", "enabled"):
        rows = re.findall(r"\|\s*\d+\s+\d+\s+\d+\s+\d+%\s*\|\s*(\d+)\s*/\s*(\d+)\s*MiB", table)
        if not external or len(rows) != 1:
            raise ValueError("sGPU cannot provide exclusive handoff evidence")
        used, total = map(int, rows[0])
        pids = None
    else:
        cards = re.findall(r"\|\s*(\d+)\s+(?:MetaX\s*|MX)?C5[05]0\b[^\n]*\bNative\b", table, re.I)
        rows = re.findall(r"\|\s*(\d+)\s*(?:MiB)?\s*/\s*(\d+)\s*MiB\s*\|", table)
        if modes[0].lower() not in ("disable", "disabled") or len(cards) != 1 or len(rows) != 1:
            raise ValueError("expected one native C500/C550 and one memory reading")
        used, total = map(int, rows[0])
        pids = processes(table, int(cards[0]))
        if not external:
            if os.getenv("ENGINE_METAX_EXCLUSIVE") != "1":
                raise ValueError("missing operator confirmation of exclusive allocation")
            for pid in pids:
                os.getpgid(pid)
    if not 0 <= used <= total or not total:
        raise ValueError("invalid device memory")
    return dict(uuid=device, used_mib=used, total_mib=total, pids=pids,
                exclusive=not external, shared=pids is None)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("device", nargs="?")
    parser.add_argument("--external", action="store_true")
    args = parser.parse_args()
    print(json.dumps(collect(args.device, external=args.external)))
