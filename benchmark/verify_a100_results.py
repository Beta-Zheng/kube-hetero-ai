"""Check recorded A100 results without a live cluster."""
import json
from pathlib import Path

from run_a100_sse_concurrency import verify
from run_gsm8k_budget import summarize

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


def check_routes(report):
    runs = report["runs"]
    if [(g["version"], g["policy"]) for g in runs] != [
        ("a9aa7e7", "auto"), ("7f70f42", "auto"),
        ("7f70f42", "round-robin"), ("7f70f42", "least-conn"),
    ]:
        raise ValueError("incomplete policy comparison")
    expected = {}
    for group in runs:
        rows = group["rows"]
        if [r["doc"] for r in rows] != [0, 1, 2] * 4:
            raise ValueError("document order changed")
        nodes = [r["node"] for r in rows]
        if group["policy"] == "round-robin" and nodes != ["a100", "twin"] * 6:
            raise ValueError("round-robin did not alternate")
        for r in rows:
            if r["status"] != 200 or r["usage"]["completion_tokens"] != 12:
                raise ValueError("failed or truncated response")
            expected[r["request_id"]] = r["usage"]["total_tokens"]
    bills = report["bills"]
    actual = {b["request_id"]: b["charged_tokens"] for b in bills if b["settlement_state"] == "SETTLED"}
    if len(expected) != 48 or len(bills) != 48 or actual != expected or report["frozen"] or report["backlog"]:
        raise ValueError("routing charges do not match usage")
    print("Verified 48 routing charges and round-robin order")


def check_context(report):
    rows = report["rows"]
    if [(r["target"], r["attempt"]) for r in rows] != [
        (length, attempt) for length in (29500, 30208, 56000) for attempt in range(3)
    ]:
        raise ValueError("missing context trials")
    for r in rows:
        if r["target"] != r["count"]:
            raise ValueError("incorrect input length")
        if r["count"] > report["max_model_len"]:
            if r["status"] != 400 or "maximum context length" not in r["error"]:
                raise ValueError("unexpected error for oversized prompt")
        elif r["status"] != 200 or not r["hit"] or r["usage"]["prompt_tokens"] != r["count"]:
            raise ValueError("retrieval or token count mismatch")
    print("Verified 6 retrievals and 3 context length errors")


def main():
    budget = json.loads((RESULTS / "real_a100_80g_gemma4_budget.json").read_text(encoding="utf8"))
    if summarize(budget) != budget["summary"]:
        raise ValueError("Gemma budget summary disagrees with individual responses")
    print("Verified 200 Gemma responses on 50 paired questions")
    check_context(json.loads((RESULTS / "real_a100_awq_context.json").read_text(encoding="utf8")))
    check_routes(json.loads((RESULTS / "real_a100_routing_fixed.json").read_text(encoding="utf8")))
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
