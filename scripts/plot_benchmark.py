"""T36 (Hoà) — Vẽ hình mục 3.4 từ các file results/benchmark/*_detail.json.

Màu và cỡ chữ theo docs/style_guide.md. Chạy: .venv/bin/python scripts/plot_benchmark.py
"""
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

OUT = Path(__file__).resolve().parents[1] / "results" / "benchmark"
TRIGGER_S = 5  # chu kỳ trigger mặc định trong src/streaming/sinks.py
TITLE, MUTED, GRID = "#2C2C2A", "#5F5E5A", "#dddcd8"
GREEN, PURPLE = "#0F6E56", "#534AB7"


def load(name: str) -> list[dict]:
    return json.loads((OUT / f"{name}_detail.json").read_text())["results"]


def mean(rows: list[dict], key: str) -> float:
    return sum(r[key] for r in rows) / len(rows)


def by_rate(rows: list[dict]) -> dict[int, list[dict]]:
    return {rate: [r for r in rows if r["rate_tx_per_s"] == rate] for rate in dict.fromkeys(r["rate_tx_per_s"] for r in rows)}


def number(v: float) -> str:
    return f"{v:,}".replace(",", ".")


def style(ax, labels: list[str], xlabel: str, title: str) -> None:
    ax.set_xticks(range(len(labels)), labels)
    ax.set_xlabel(xlabel, color=MUTED)
    ax.set_title(title, loc="left", fontsize=14, fontweight="bold", color=TITLE)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(colors=MUTED, length=0)
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color(GRID)


def bars(ax, xs, values, color, label=None, width=0.3) -> None:
    ax.bar(xs, values, width, color=color, label=label)
    for x, v in zip(xs, values):
        ax.annotate(f"{v:.1f}".replace(".", ","), (x, v), xytext=(0, 3), textcoords="offset points",
                    ha="center", color=TITLE, fontsize=11,
                    bbox={"facecolor": "white", "edgecolor": "none", "pad": 1})


def latency_figure(groups: list[list[dict]], labels: list[str], xlabel: str, name: str) -> None:
    """Hai ô p50, p95; mỗi nhóm hai cột: tới lúc bắt đầu và tới lúc ghi xong micro-batch (trung bình các lần lặp)."""
    fig, axes = plt.subplots(1, 2, figsize=(9.5, 4.2), sharey=True)
    for ax, q in zip(axes, ("p50", "p95")):
        for shift, key, color, label in ((-0.165, f"{q}_latency_ms", GREEN, "Tới lúc bắt đầu micro-batch"),
                                         (0.165, f"{q}_done_latency_ms", PURPLE, "Tới lúc ghi xong micro-batch")):
            bars(ax, [x + shift for x in range(len(groups))], [mean(g, key) / 1000 for g in groups], color, label)
        style(ax, labels, xlabel, f"Độ trễ {q}")
    axes[0].set_ylabel("Giây", color=MUTED)
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper center", ncol=2, frameon=False, labelcolor=MUTED)
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    fig.savefig(OUT / name, dpi=200)
    plt.close(fig)


def batch_time_figure(groups: dict[int, list[dict]]) -> None:
    fig, ax = plt.subplots(figsize=(8, 4.2))
    bars(ax, range(len(groups)), [mean(g, "avg_batch_seconds") for g in groups.values()], GREEN, width=0.4)
    ax.axhline(TRIGGER_S, color=MUTED, linewidth=1.5, linestyle=(0, (6, 4)))
    ax.annotate(f"Chu kỳ trigger: {TRIGGER_S} giây", (-0.5, TRIGGER_S), xytext=(0, 5), textcoords="offset points",
                color=MUTED, fontsize=11)
    style(ax, [number(r) for r in groups], "Tốc độ producer (giao dịch/giây)", "Thời gian trung bình mỗi micro-batch")
    ax.set_xlim(-0.5, len(groups) - 0.5)
    ax.set_ylabel("Giây", color=MUTED)
    fig.tight_layout()
    fig.savefig(OUT / "batch_time.png", dpi=200)
    plt.close(fig)


def main() -> None:
    plt.rcParams.update({"font.family": "sans-serif", "font.sans-serif": ["Helvetica", "Arial", "DejaVu Sans"],
                         "font.size": 12, "text.color": TITLE})
    main_runs = by_rate(load("benchmark"))
    latency_figure(list(main_runs.values()), [number(r) for r in main_runs],
                   "Tốc độ producer (giao dịch/giây)", "latency.png")
    latency_figure([load("trigger_1s"), load("trigger_2s"), main_runs[1000]], ["1 giây", "2 giây", "5 giây"],
                   "Chu kỳ trigger (1.000 giao dịch/giây)", "trigger.png")
    batch_time_figure({**main_runs, **by_rate(load("capacity"))})


if __name__ == "__main__":
    main()
