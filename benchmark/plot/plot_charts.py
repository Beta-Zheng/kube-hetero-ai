"""Generate benchmark and simulation charts in docs/charts/."""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
CHARTS_DIR = ROOT / "docs" / "charts"
CHARTS_DIR.mkdir(parents=True, exist_ok=True)


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def plot_exp1_c500_vs_a100() -> Path:
    def cases(name):
        report = load_json(ROOT / "benchmark" / "results" / f"real_{name}_exp1.json")
        if report["model"] != "Qwen3.5-9B":
            raise ValueError("expected the shared Qwen3.5-9B baseline")
        return {(r["avg_prompt_tokens"], r["concurrency"]): r for r in report["cases"]}

    c500, a100 = cases("c500"), cases("a100")
    if c500.keys() != a100.keys():
        raise ValueError("input lengths and concurrency differ between GPUs")
    points = sorted(c500)
    labels = [f"{p:,} / {c}" for p, c in points]
    fig, axes = plt.subplots(1, 2, figsize=(12, 5.8), sharey=True)
    for ax, (metric, title) in zip(axes, [
        ("output_throughput_tps", "Output tokens per second"),
        ("ttft_p50_ms", "Median time to first token (ms)"),
    ]):
        for name, data, offset, color in [
            ("C500 64 GB", c500, -.18, "#244d76"), ("A100 40 GB", a100, .18, "#008576")
        ]:
            bars = ax.barh([i + offset for i in range(len(points))],
                           [data[k][metric] for k in points], .33, label=name, color=color)
            ax.bar_label(bars, fmt="%.1f", padding=3, fontsize=8)
        ax.margins(x=.17, y=.03)
        ax.spines[:].set_visible(False)
        ax.set_title(title, loc="left", fontsize=11)
        ax.set_axisbelow(True)
        ax.grid(axis="x", color="#dde5ec")
        ax.tick_params(length=0)
    axes[0].set_yticks(range(len(points)), labels)
    axes[0].invert_yaxis()
    axes[0].set_ylabel("Mean input tokens / concurrency", labelpad=10)
    fig.suptitle("Qwen3.5-9B   /   Single-GPU baseline", x=.12, ha="left", weight="bold")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper right", ncol=2, frameon=False)
    fig.tight_layout(rect=(0, 0, 1, .96))
    path = CHARTS_DIR / "exp1_c500_vs_a100.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_exp2_prefill_prefix_cache() -> Path:
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.4), sharey=True)
    for ax, (gpu, filename, key) in zip(axes, [
        ("C500 64 GB", "real_c500_prefill_prefix", "prefill_cache_curve"),
        ("A100 40 GB", "real_a100_prefill_agent", "prefill_curve"),
    ]):
        curve = load_json(ROOT / "benchmark" / "results" / f"{filename}.json")[key]
        tokens = [r["prompt_tokens"] for r in curve]
        for mode, label, color in [("cold", "First request", "#244d76"), ("warm", "Repeat", "#008576")]:
            values = [r[f"{mode}_ttft_ms"] for r in curve]
            ax.plot(tokens, values, "o-", color=color, label=label, linewidth=2)
        ax.set_xticks(tokens)
        ax.tick_params(length=0, labelsize=9)
        ax.grid(axis="y", color="#dde5ec")
        ax.spines[:].set_visible(False)
        ax.set_title(gpu, loc="left")
        ax.set_xlabel("Reported input tokens")
        ax.set_ylim(bottom=0)
    axes[0].set_ylabel("Time to first token (ms)")
    axes[0].legend(frameon=False)
    fig.suptitle("Qwen3.5-9B   /   Repeated prompts", x=.07, ha="left", weight="bold")
    fig.tight_layout()
    path = CHARTS_DIR / "exp2_prefill_prefix_cache.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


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


def plot_exp3_colocation() -> Path:
    data = load_json(ROOT / "benchmark" / "results" / "real_c500_exp3_colocation.json")
    # Read immutable experiment exports created before the backend terminology change.
    if "peak_preemption_dual_backend" not in data:
        data["peak_preemption_dual_backend"] = data["peak_preemption_dual_slot"]
    phases = [
        ("Baseline\n(Unisolated)", data["baseline"]),
        ("Concurrent serving\n(online + batch)", data["isolated_colocation"]),
        ("Peak Preemption\n(Dual-Backend Online)", data["peak_preemption_dual_backend"]),
    ]
    labels = [p[0] for p in phases]
    p50s = [p[1]["online_ttft_p50_ms"] for p in phases]
    p99s = [p[1]["online_ttft_p99_ms"] for p in phases]
    tps = [p[1]["online_output_tps"] for p in phases]
    utils = [p[1]["hardware_snapshot"]["hetero_gpu_util_ratio"] * 100 for p in phases]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.8))
    x = list(range(len(labels)))
    w = 0.34
    b1 = ax1.bar([i - w / 2 for i in x], p50s, width=w, label="Online TTFT P50 (ms)", color="#2563eb")
    b2 = ax1.bar([i + w / 2 for i in x], p99s, width=w, label="Online TTFT P99 (ms)", color="#dc2626")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("TTFT Latency (ms)")
    ax1.set_title("Exp 3: Online TTFT Under Colocation & Preemption", fontsize=11.5, fontweight="bold")
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    ax1.legend()
    for bar in list(b1) + list(b2):
        h = bar.get_height()
        ax1.text(bar.get_x() + bar.get_width() / 2, h + 15, f"{h:.1f}", ha="center", va="bottom", fontsize=8.5)
    drop_pct = data["isolated_colocation"]["online_ttft_p99_drop_pct"]
    ax1.annotate(
        f"-{drop_pct:.2f}% P99",
        xy=(1 + w / 2, p99s[1]),
        xytext=(1.15, p99s[0] * 0.65),
        arrowprops=dict(arrowstyle="->", color="#047857", lw=1.5),
        fontsize=9.5,
        fontweight="bold",
        color="#047857",
        ha="center",
    )

    b3 = ax2.bar([i - w / 2 for i in x], tps, width=w, label="Online Throughput (tok/s)", color="#059669")
    b4 = ax2.bar([i + w / 2 for i in x], utils, width=w, label="GPU Utilization (%)", color="#d97706")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylim(0, max(tps) * 1.2)
    ax2.set_ylabel("Throughput (tok/s) / GPU Util (%)")
    ax2.set_title("Exp 3: Online Throughput & GPU Utilization (C500 64GB)", fontsize=11.5, fontweight="bold")
    ax2.grid(axis="y", linestyle="--", alpha=0.35)
    ax2.legend(loc="upper left")
    for bar in list(b3) + list(b4):
        h = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width() / 2, h + 3, f"{h:.1f}", ha="center", va="bottom", fontsize=8.5)
    sw_s = data["peak_preemption_dual_backend"]["switchover_ms"] / 1000.0
    ax2.text(
        0.56,
        0.72,
        f"Registration + gateway probe: {sw_s:.2f}s",
        transform=ax2.transAxes,
        ha="center",
        fontsize=9,
        bbox=dict(boxstyle="round,pad=0.3", facecolor="#fffbeb", edgecolor="#d97706"),
    )

    fig.suptitle("Experiment 3: Single-GPU Colocation Isolation & Preemptive Switchover (MetaX C500 64GB)", fontsize=12.5, fontweight="bold")
    fig.tight_layout()
    out_path = CHARTS_DIR / "exp3_colocation_isolation.png"
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def plot_exp4_finops_and_failover() -> Path:
    finops = load_json(ROOT / "benchmark" / "results" / "real_c500_exp4_finops.json")
    spot = load_json(ROOT / "benchmark" / "results" / "real_a100_spot_failover.json")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.8))

    race = finops["race_50"]
    q_labels = ["200 OK\n(Admitted)", "429 Rejected\n(Overdraft Guard)", "Frozen Tokens\n(After Settle)"]
    q_vals = [race["ok_200"], race["rejected_429"], race["frozen"]]
    q_colors = ["#10b981", "#f59e0b", "#64748b"]
    b1 = ax1.bar(q_labels, q_vals, color=q_colors, width=0.52)
    ax1.set_ylim(0, max(q_vals) * 1.28)
    ax1.set_title("Exp 4a: 50-Concurrency Atomic Quota Enforcement", fontsize=11.5, fontweight="bold")
    ax1.set_ylabel("Requests / Tokens")
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    for bar in b1:
        h = bar.get_height()
        ax1.text(bar.get_x() + bar.get_width() / 2, h + 0.8, f"{int(h)}", ha="center", va="bottom", fontsize=9.5)
    ax1.text(
        0.65,
        0.88,
        f"Used={race['used']} | Balance={race['balance']} | Overdraft=0",
        transform=ax1.transAxes,
        ha="center",
        fontsize=8.8,
        bbox=dict(boxstyle="round,pad=0.3", facecolor="#ecfdf5", edgecolor="#10b981"),
    )

    streams = spot["inflight_sse_streams"]
    s_labels = ["Health Probe\nDetect"] + [f"SSE #{s['stream_id']}\nConverge" for s in streams]
    s_vals = [spot["fault_detection"]["fault_detection_ms"]] + [s["duration_ms"] for s in streams]
    s_colors = ["#2563eb"] + ["#ef4444"] * len(streams)
    b2 = ax2.bar(s_labels, s_vals, color=s_colors, width=0.55)
    ax2.set_ylim(0, max(s_vals) * 1.22)
    ax2.set_title("Exp 4b: Spot SIGKILL Detection & Stream Convergence (A100)", fontsize=11.5, fontweight="bold")
    ax2.set_ylabel("Latency (ms)")
    ax2.grid(axis="y", linestyle="--", alpha=0.35)
    for bar in b2:
        h = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width() / 2, h + 10, f"{h:.1f}ms", ha="center", va="bottom", fontsize=8.5)
    pre_mem = spot["pre_kill_gpu_snapshot"]["mem_used_mib"]
    post_mem = spot["post_kill_gpu_snapshot"]["mem_used_mib"]
    ax2.text(
        0.28,
        0.88,
        f"HBM Released: {pre_mem:.0f} -> {post_mem:.0f} MiB",
        transform=ax2.transAxes,
        ha="center",
        fontsize=8.8,
        bbox=dict(boxstyle="round,pad=0.3", facecolor="#eff6ff", edgecolor="#2563eb"),
    )

    fig.suptitle("Experiment 4: Concurrent Quota Enforcement & Spot SIGKILL Failover", fontsize=12.5, fontweight="bold")
    fig.tight_layout()
    out_path = CHARTS_DIR / "exp4_quota_and_failover.png"
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def main() -> None:
    generated = [plot_exp1_c500_vs_a100(), plot_exp2_prefill_prefix_cache()]
    if (ROOT / "sim" / "results" / "national_128gpu_comparison.json").exists():
        generated.append(plot_sim_128gpu_national())
    generated.append(plot_exp3_colocation())
    generated.append(plot_exp4_finops_and_failover())
    for p in generated:
        print(f"Generated {p} ({p.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
