"""Recheck the two SSE runs and both PostgreSQL outages without a live cluster."""
import json
from pathlib import Path

from run_a100_sse_concurrency import verify

RESULTS = Path(__file__).with_name("results")


def check_outage(report, restart):
    rows, bills = report["rows"], report["bills"]
    expected = {r["id"]: r["tokens"] for r in rows}
    actual = {b["request_id"]: b["charged_tokens"] for b in bills if b["settlement_state"] == "SETTLED"}
    if len(rows) != 16 or len(expected) != 16 or len(bills) != 16 or actual != expected:
        raise ValueError("duplicate, missing or incorrect charge")
    if any(sum(r["port"] == port for r in rows) != 8 for port in (18080, 18081)):
        raise ValueError("expected eight requests per replica")
    if report["backlog_during_outage"] != 16 or (restart and report["backlog_after_exit"] != 16):
        raise ValueError("missing events during outage")
    if report["pending"] or report["backlog_after"] or report["account"] != report["pg"]:
        raise ValueError("settlement incomplete")
    _, frozen, used = map(int, report["account"])
    if frozen or used - report["before"] != sum(expected.values()):
        raise ValueError("quota mismatch")
    print("Verified", len(rows), "charges after recovery, restart =", restart)


def main():
    seen = set()
    for name in ("tokenizer_bytewise", "tokenizer_blocks", "replicas", "restart"):
        data = json.loads((RESULTS / f"real_a100_{name}.json").read_text(encoding="utf8"))
        for row in data["rows"]:
            if row["id"] in seen:
                raise ValueError(f"repeated request: {row['id']}")
            seen.add(row["id"])
        if name in ("replicas", "restart"):
            check_outage(data, name == "restart")
            continue
        verify(data)
        rows = data["rows"]
        delta = [r["bill"]["charged_tokens"] - r["last"]["total_tokens"] for r in rows if r["last"]]
        if name == "tokenizer_blocks":
            if any(delta) or any(r["received_ids"] != r["bill"]["completion_tokens"] for r in rows):
                raise ValueError("block reader and gateway disagree")
        print(name, "client usage differences:", [d for d in delta if d])


if __name__ == "__main__":
    main()
