"""Generate publication-quality benchmark and simulation charts in docs/charts/."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, Tuple

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
CHARTS_DIR = ROOT / "docs" / "charts"
CHARTS_DIR.mkdir(parents=True, exist_ok=True)


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def plot_exp1_c500_vs_a100() -> Path:
    c500_data = load_json(ROOT / "sim" / "results" / "c500_calibration.json")
    a100_9b = load_json(ROOT / "benchmark" / "results" / "real_a100_exp1.json")
    a100_4b = load_json(ROOT / "benchmark" / "results" / "real_a100_qwen35_4b.json")

    c500_map: Dict[Tuple[int, int], dict] = {
        (int(c["prompt"]), int(c["concurrency"])): c for c in c500_data["cases"]
    }
    a9b_map: Dict[Tuple[int, int], dict] = {
        (int(c["avg_prompt_tokens"]), int(c["concurrency"])): c for c in a100_9b["cases"]
    }
    a4b_map: Dict[Tuple[int, int], dict] = {
        (int(c["avg_prompt_tokens"]), int(c["concurrency"])): c for c in a100_4b["cases"]
    }

    shared_points = [
        (181, 1, "p=256\nc=1"),
        (181, 4, "p=256\nc=4"),
        (181, 8, "p=256\nc=8"),
        (181, 16, "p=256\nc=16"),
        (1225, 1, "p=2K\nc=1"),
        (3637, 1, "p=6K\nc=1"),
        (3637, 4, "p=6K\nc=4"),
    ]
    labels = [pt[2] for pt in shared_points]
    xs = list(range(len(shared_points)))

    c500_tps = [c500_map[(p, c)]["real_out_tps"] for p, c, _ in shared_points]
    a9b_tps = [a9b_map[(p, c)]["output_throughput_tps"] for p, c, _ in shared_points]
    a4b_tps = [a4b_map[(p, c)]["output_throughput_tps"] if (p, c) in a4b_map else 0.0 for p, c, _ in shared_points]

    c500_ttft = [c500_map[(p, c)]["real_ttft_p50_ms"] for p, c, _ in shared_points]
    a9b_ttft = [a9b_map[(p, c)]["ttft_p50_ms"] for p, c, _ in shared_points]
    a4b_ttft = [a4b_map[(p, c)]["ttft_p50_ms"] if (p, c) in a4b_map else 0.0 for p, c, _ in shared_points]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.2), dpi=150)
    w = 0.26

    b1 = ax1.bar([x - w for x in xs], c500_tps, width=w, label="MetaX C500 (Qwen3.5-9B)", color="#3b82f6")
    b2 = ax1.bar(xs, a9b_tps, width=w, label="A100-40G (Qwen3.5-9B)", color="#10b981")
    b3 = ax1.bar([x + w for x in xs], a4b_tps, width=w, label="A100-40G (Qwen3.5-4B)", color="#f59e0b")
    ax1.set_title("Output Throughput (tok/s) - Real Hardware", fontsize=12, fontweight="bold")
    ax1.set_ylabel("Tokens / sec")
    ax1.set_xticks(xs)
    ax1.set_xticklabels(labels, fontsize=9)
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    ax1.legend(fontsize=8.5)
    for bars in (b1, b2, b3):
        for bar in bars:
            h = bar.get_height()
            if h > 0:
                ax1.text(bar.get_x() + bar.get_width() / 2, h + 12, f"{h:.0f}", ha="center", va="bottom", fontsize=7.5)

    t1 = ax2.bar([x - w for x in xs], c500_ttft, width=w, label="MetaX C500 (Qwen3.5-9B)", color="#3b82f6")
    t2 = ax2.bar(xs, a9b_ttft, width=w, label="A100-40G (Qwen3.5-9B)", color="#10b981")
    t3 = ax2.bar([x + w for x in xs], a4b_ttft, width=w, label="A100-40G (Qwen3.5-4B)", color="#f59e0b")
    ax2.set_title("TTFT P50 (ms) - Real Hardware (Lower is Better)", fontsize=12, fontweight="bold")
    ax2.set_ylabel("TTFT P50 (ms)")
    ax2.set_xticks(xs)
    ax2.set_xticklabels(labels, fontsize=9)
    ax2.grid(axis="y", linestyle="--", alpha=0.35)
    ax2.legend(fontsize=8.5)
    for bars in (t1, t2, t3):
        for bar in bars:
            h = bar.get_height()
            if h > 0:
                ax2.text(bar.get_x() + bar.get_width() / 2, h + 4, f"{h:.0f}", ha="center", va="bottom", fontsize=7.5)

    fig.suptitle("KubeHetero-AI Exp 1: MetaX C500 64G vs NVIDIA A100 40G", fontsize=13.5, fontweight="bold")
    fig.tight_layout()
    out_path = CHARTS_DIR / "exp1_c500_vs_a100.png"
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def plot_exp2_prefill_prefix_cache() -> Path:
    data = load_json(ROOT / "benchmark" / "results" / "real_a100_prefill_agent.json")
    curve = data["prefill_curve"]
    tokens = [row["prompt_tokens"] for row in curve]
    cold = [row["cold_ttft_ms"] for row in curve]
    warm = [row["warm_ttft_ms"] for row in curve]
    drops = [row["ttft_reduction_pct"] for row in curve]

    fig, ax = plt.subplots(figsize=(8.8, 5.0), dpi=150)
    ax.plot(tokens, cold, marker="o", linewidth=2.4, color="#ef4444", label="Cold Prefill (Uncached)")
    ax.plot(tokens, warm, marker="s", linewidth=2.4, color="#10b981", label="Warm Prefill (Prefix Cache Hit)")
    ax.fill_between(tokens, warm, cold, color="#10b981", alpha=0.10)

    for x, c_ms, w_ms, d in zip(tokens, cold, warm, drops):
        ax.annotate(f"{c_ms:.1f}ms\n(-{d:.1f}%)", (x, c_ms), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=8.5, color="#b91c1c")
        ax.annotate(f"{w_ms:.1f}ms", (x, w_ms), textcoords="offset points", xytext=(0, -15), ha="center", fontsize=8.5, color="#047857")

    ax.set_title("A100-40G Prefill Curve via hetero-node-agent: Cold vs Prefix Cache Hit", fontsize=12.5, fontweight="bold")
    ax.set_xlabel("Actual Prompt Tokens")
    ax.set_ylabel("TTFT (ms)")
    ax.set_ylim(0, max(cold) * 1.22)
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(loc="upper left", fontsize=9.5)
    fig.tight_layout()

    out_path = CHARTS_DIR / "exp2_prefill_prefix_cache.png"
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def plot_sim_128gpu_national() -> Path:
    data = load_json(ROOT / "sim" / "results" / "national_128gpu_comparison.json")
    strategies = data["strategies"]
    names = [s["strategy"] for s in strategies]
    p99s = [s["realtime_ttft_p99_ms"] for s in strategies]
    costs = [s["cost_per_1m_tokens_usd"] for s in strategies]
    colors = ["#94a3b8", "#f97316", "#3b82f6", "#10b981"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.8), dpi=150)

    b1 = ax1.bar(names, p99s, color=colors, width=0.55)
    ax1.set_title("Realtime TTFT P99 (ms) - 128-GPU National Sim", fontsize=11.5, fontweight="bold")
    ax1.set_ylabel("TTFT P99 (ms)")
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    for bar in b1:
        h = bar.get_height()
        ax1.text(bar.get_x() + bar.get_width() / 2, h + 5, f"{h:.2f} ms", ha="center", va="bottom", fontsize=9)
    ax1.annotate(
        f"-{data['ttft_p99_drop_vs_rr_pct']}% vs RR",
        xy=(3, p99s[3]),
        xytext=(2.5, max(p99s) * 0.72),
        arrowprops=dict(arrowstyle="->", color="#047857", lw=1.5),
        fontsize=9.5,
        fontweight="bold",
        color="#047857",
        ha="center",
    )

    b2 = ax2.bar(names, costs, color=colors, width=0.55)
    ax2.set_title("Cost per 1M Tokens ($) - Dual-Calibrated Cluster", fontsize=11.5, fontweight="bold")
    ax2.set_ylabel("USD / 1M Tokens")
    ax2.grid(axis="y", linestyle="--", alpha=0.35)
    for bar in b2:
        h = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width() / 2, h + 0.004, f"${h:.4f}", ha="center", va="bottom", fontsize=9)
    ax2.annotate(
        f"-{data['cost_drop_vs_rr_pct']}% vs RR",
        xy=(3, costs[3]),
        xytext=(2.5, max(costs) * 0.72),
        arrowprops=dict(arrowstyle="->", color="#047857", lw=1.5),
        fontsize=9.5,
        fontweight="bold",
        color="#047857",
        ha="center",
    )

    fig.suptitle("31-Province 128-GPU Tidal Extrapolation (96x C500 + 32x A100-40G)", fontsize=13, fontweight="bold")
    fig.tight_layout()
    out_path = CHARTS_DIR / "sim_128gpu_national.png"
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def main() -> None:
    p1 = plot_exp1_c500_vs_a100()
    p2 = plot_exp2_prefill_prefix_cache()
    p3 = plot_sim_128gpu_national()
    for p in (p1, p2, p3):
        print(f"Generated {p} ({p.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
