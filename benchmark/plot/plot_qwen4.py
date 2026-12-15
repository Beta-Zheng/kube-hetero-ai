"""Plot the three A100 reports from benchmark/results without rerunning inference."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[2]
CHARTS = ROOT / "docs" / "charts"
BLUE, TEAL, ORANGE = "#2656ab", "#08796d", "#c66a1a"


def load(name):
    path = ROOT / "benchmark" / "results" / f"real_a100_qwen4_{name}.json"
    return json.loads(path.read_text(encoding="utf-8"))


def panels(title):
    fig, axes = plt.subplots(1, 2, figsize=(14, 5.4))
    fig.subplots_adjust(left=.075, right=.975, top=.73, bottom=.23, wspace=.29)
    fig.suptitle(f"Qwen4-35B-A3B   /   A100 40 GB   /   {title}", x=.035,
                 ha="left", y=.96, size=17, weight="bold")
    for ax in axes:
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#dce3ea")
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(length=0, pad=6)
    return fig, axes


def save(fig, name, note):
    fig.text(.035, .045, note, fontsize=10, color="#35465c")
    fig.savefig(CHARTS / f"qwen4_{name}.png", dpi=125)
    plt.close(fig)


def rates(ax, rows, labels, fields):
    x = np.arange(len(rows))
    for offset, (key, label, color) in zip([-.19, .19], fields):
        bars = ax.bar(x + offset, [r[key] for r in rows], .36, color=color, label=label)
        ax.bar_label(bars, fmt="%.1f", padding=3, fontsize=9)
    ax.set_xticks(x, labels)
    ax.set_ylabel("Tokens per second")
    ax.margins(y=.18)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1), frameon=False, ncol=2)


def scores(ax, series, tasks):
    x = np.arange(len(tasks))
    for offset, (label, rows, color) in zip([0] if len(series) == 1 else [-.2, .2], series):
        values = [100 * r["hits"] / r["samples"] for r in rows]
        bars = ax.bar(x + offset, values, .37, color=color, label=label)
        ax.bar_label(bars, labels=[f"{r['hits']}/{r['samples']}" for r in rows],
                     fontsize=9, padding=3)
    ax.set_xticks(x, tasks)
    ax.set_ylim(0, 114)
    ax.set_ylabel("Correct answers or valid calls (%)")
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1), frameon=False, ncol=2)


def first_run(awq, bf16):
    tests = awq["capability_benchmarks"]
    tasks = ["ChartQA", "MathVista", "OCRBench", "GSM8K"]
    answers = [tests.get(task) or tests[task + "_max2048"] for task in tasks]
    tools = tests["MultiAgent_3Role_max2048"]
    calls = dict(hits=tools["tool_calls_valid"], samples=tools["tool_calls_total"])
    fig, (left, right) = panels("vLLM AWQ-W4A16")
    bench = awq["vllm_bench_serve_local_a100"]
    rates(left, [bench[k] for k in ("poisson_r2_in1k_out256", "burst_c16_in1k_out256",
                                    "longctx_c4_in4k_out256")],
          ["2 requests/s\n1K input", "16 concurrent\n1K input", "4 concurrent\n4K input"],
          [("output_tok_s", "Mean output rate", BLUE),
           ("peak_output_tok_s", "Peak output rate", TEAL)])
    scores(right, [("Gateway test results", answers + [calls], TEAL)], tasks + ["Tool calls"])
    save(fig, "awq_a100_benchmark",
         "Left: local vLLM, 256 output tokens per request.    Right: correct answers / questions or valid calls / attempts.")

    fig, (left, right) = panels("llama.cpp BF16 with CPU offload")
    rows = sorted(bf16["single_stream_perf"].values(), key=lambda r: r["prompt_tokens"])
    rates(left, rows, [f"{r['prompt_tokens']:,}" for r in rows],
          [("prompt_tok_s", "Prefill", BLUE), ("decode_tok_s", "Decode", TEAL)])
    left.set_xlabel("Input tokens per request")
    scores(right, [("vLLM AWQ", answers, BLUE),
                   ("llama.cpp BF16", [bf16["capabilities_bf16"][t] for t in tasks], TEAL)], tasks)
    agent = bf16["long_horizon_tests"]["agentic_sre_6step"]
    needle = bf16["long_horizon_tests"]["multi_needle_24k"]
    save(fig, "4bit_vs_bf16_a100",
         f"BF16: 256 output tokens.    Valid tool calls: AWQ {calls['hits']}/{calls['samples']}, BF16 {agent['valid_tool_calls']}/{agent['tool_calls']}.    "
         f"Retrieval test ({needle['prompt_tokens']:,} input tokens): "
         + ("passed" if needle["all_clues_and_math_correct"] else "failed"))


def paired_run(data):
    fig, (left, right) = panels("Accuracy and prompt processing speed")
    tasks = ["ChartQA", "GSM8K", "MathVista", "OCRBench"]
    for offset, key, label, color in [
        (-.24, "vllm_awq", "vLLM AWQ", BLUE),
        (0, "llamacpp_q4km", "llama.cpp Q4_K_M", ORANGE),
        (.24, "llamacpp_bf16", "llama.cpp BF16", TEAL),
    ]:
        results = data["paired_accuracy"][key]
        legend_label = label
        for i, task in enumerate(tasks):
            if task not in results:
                continue
            r = results[task]
            y = r["accuracy"] * 100
            lo, hi = np.array(r["ci95"]) * 100
            left.bar(i + offset, y, .22, color=color,
                     label=legend_label)
            legend_label = None
            left.errorbar(i + offset, y, yerr=[[y-lo], [hi-y]], capsize=3, color="#223449")
        if key not in data["de_cached_long_context"]:
            continue
        # Zero input and runtime indicate a missing measurement, not a zero rate.
        rows = [r for r in data["de_cached_long_context"][key].values()
                if r["mean_prompt_tokens"] > 0 and r["mean_wall_s"] > 0]
        x = [r["mean_prompt_tokens"]/1000 for r in rows]
        y = [r["mean_prefill_tok_s"] for r in rows]
        right.errorbar(x, y, yerr=[r["std_prefill_tok_s"] for r in rows],
                       fmt="o-", color=color, label=label, capsize=3)
        for length, rate in zip(x, y):
            right.annotate(f"{rate:,.1f}", (length, rate), xytext=(0, 10),
                           textcoords="offset points", ha="center", color=color)
    left.set_xticks(range(len(tasks)), tasks)
    left.set_ylabel("Accuracy (%) with 95% confidence intervals")
    left.set_ylim(0, 108)
    right.set_yscale("log")
    right.set_ylim(35, 18000)
    right.set_xlim(0, 48)
    right.set_ylabel("Prefill tokens per second (log scale)")
    right.set_xlabel("Mean input length (thousands of tokens)")
    for ax in (left, right):
        ax.legend(loc="lower left", bbox_to_anchor=(0, 1), frameon=False,
                  ncol=3, fontsize=9, columnspacing=1)
    save(fig, "v2_ablation_a100",
         "50 questions per dataset. Q4_K_M ran only on GSM8K and OCRBench.    "
         "Prefill error bars show ±1 SD. AWQ 29.5K: 0/3 correct, no usable timing.")


if __name__ == "__main__":
    CHARTS.mkdir(parents=True, exist_ok=True)
    first_run(load("awq_w4a16"), load("bf16_llamacpp"))
    paired_run(load("v2_ablation"))
