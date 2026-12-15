"""T36 (Hoà) — Vẽ hình mục 3.4 từ results/benchmark/benchmark_detail.json.

Chạy: .venv/bin/python scripts/plot_benchmark.py
"""
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

OUT = Path(__file__).resolve().parents[1] / "results" / "benchmark"
TRIGGER_S = 5  # chu kỳ trigger trong src/streaming/sinks.py
INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"
BLUE, ORANGE = "#257de0", "#f47230"


def vn(x: float, digits: int = 1) -> str:
    return f"{x:.{digits}f}".replace(".", ",")


def style(ax, rates) -> None:
    ax.set_xticks(range(len(rates)), [f"{r:,}".replace(",", ".") for r in rates])
    ax.set_xlabel("Tốc độ producer (giao dịch/giây)", color=MUTED)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(colors=MUTED, length=0)
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color(GRID)


def bars(ax, xs, values, color, label=None, width=0.3) -> None:
    ax.bar(xs, values, width, color=color, label=label)
    for x, v in zip(xs, values):
        ax.annotate(vn(v), (x, v), xytext=(0, 3), textcoords="offset points", ha="center", color=INK, fontsize=9)


def main() -> None:
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": INK})
    results = json.loads((OUT / "benchmark_detail.json").read_text())["results"]
    rates = [r["rate_tx_per_s"] for r in results]
    xs = range(len(rates))

    fig, axes = plt.subplots(1, 2, figsize=(8, 3.6), sharey=True)
    for ax, q in zip(axes, ("p50", "p95")):
        bars(ax, [x - 0.165 for x in xs], [r[f"{q}_latency_ms"] / 1000 for r in results], BLUE,
             "Tới lúc bắt đầu micro-batch")
        bars(ax, [x + 0.165 for x in xs], [r[f"{q}_done_latency_ms"] / 1000 for r in results], ORANGE,
             "Tới lúc ghi xong micro-batch")
        style(ax, rates)
        ax.set_title(f"Độ trễ {q}", loc="left", fontsize=11)
    axes[0].set_ylabel("Giây", color=MUTED)
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper center", ncol=2, frameon=False, labelcolor=MUTED)
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    fig.savefig(OUT / "latency.png", dpi=200)

    fig, ax = plt.subplots(figsize=(5.6, 3.4))
    bars(ax, list(xs), [r["avg_batch_seconds"] for r in results], BLUE)
    ax.axhline(TRIGGER_S, color=MUTED, linewidth=1.5, linestyle=(0, (6, 4)))
    ax.annotate(f"Chu kỳ trigger: {TRIGGER_S} giây", (len(rates) - 0.55, TRIGGER_S), xytext=(0, 4),
                textcoords="offset points", ha="right", color=MUTED, fontsize=9)
    style(ax, rates)
    ax.set_ylim(0, 6)
    ax.set_xlim(-0.55, len(rates) - 0.45)
    ax.set_ylabel("Giây", color=MUTED)
    ax.set_title("Thời gian xử lý trung bình mỗi micro-batch", loc="left", fontsize=11)
    fig.tight_layout()
    fig.savefig(OUT / "batch_time.png", dpi=200)


if __name__ == "__main__":
    main()
