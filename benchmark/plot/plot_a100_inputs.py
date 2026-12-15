"""Compare cold and warm TTFT and show where the per-image default misses."""
import json
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]


def rows(name):
    path = ROOT / "benchmark" / "results" / f"real_a100_{name}.json"
    return json.loads(path.read_text(encoding="utf8"))["rows"]


def main():
    pairs = rows("prefix_pairs")
    vision = rows("vision")
    fig, (left, right) = plt.subplots(1, 2, figsize=(11, 4.6))
    fig.subplots_adjust(top=.76, bottom=.20, left=.07, right=.97, wspace=.42)
    fig.text(.07, .9, "A100 80 GB   /   Prompt length and input accounting",
             fontsize=16, weight="bold", color="#19314a")
    for ax in (left, right):
        ax.spines[:].set_visible(False)
        ax.grid(axis="x", color="#dde5ec")
        ax.set_axisbelow(True)
        ax.tick_params(length=0, labelsize=9)
        ax.set_xlabel("Milliseconds" if ax is left else "Estimated minus reported tokens", labelpad=10)
    left.set_title("Qwen3-4B  /  Median time to first content", loc="left", fontsize=11)
    groups = sorted({r["repeat"] for r in pairs})
    for warm, color, label in [(False, "#294c73", "Cold"), (True, "#008576", "Warm")]:
        values = [median(r["ttft_ms"] for r in pairs if r["repeat"] == n and r["warm"] == warm)
                  for n in groups]
        bars = left.barh([i + (.17 if warm else -.17) for i in range(len(groups))],
                         values, .3, color=color, label=label)
        left.bar_label(bars, fmt="%.1f", padding=4, fontsize=9)
    left.set_yticks(range(3), ["1.1k", "4.2k", "7.7k"])
    left.set_xlim(0, 490)
    left.invert_yaxis()
    left.legend(frameon=False, loc="upper right")
    right.set_title("Qwen2.5-VL-3B  /  Fixed image allowance", loc="left", fontsize=11)
    errors = [r["estimate"] - r["prompt_tokens"] for r in vision]
    labels = [" + ".join(str(s[0]) for s in r["sizes"]) or "Text only" for r in vision]
    bars = right.barh(labels, errors, .55, color=["#bc502f" if x < 0 else "#294c73" for x in errors])
    right.bar_label(bars, fmt="%+d", padding=4, fontsize=9)
    right.axvline(0, color="#61768c", lw=.8)
    right.set_xlim(-1750, 1450)
    right.invert_yaxis()
    fig.text(.07, .04, "6 pairs per input length   /   Square PNG sizes in pixels   /   1,024 tokens per image",
             fontsize=9, color="#496078")
    fig.savefig(ROOT / "docs/charts/a100_prompt_accounting.png", dpi=160)


if __name__ == "__main__":
    main()
