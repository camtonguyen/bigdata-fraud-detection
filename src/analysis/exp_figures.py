"""T35: vẽ hình so sánh mô hình từ results/experiments/metrics.json theo docs/style_guide.md.

Chạy: python -m src.analysis.exp_figures --positives 1654
Số vụ bỏ sót / báo nhầm suy ra từ Recall, Precision và số vụ gian lận của tập test (bắt buộc `--positives 1654`, lấy từ metrics.md).
"""
import argparse
import json

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

from src.analysis.eda_figures import FRAUD, NORMAL, STYLE, vn
from src.common.config import ROOT

NAMES = {"Rule_isFlaggedFraud": "Luật\nisFlaggedFraud", "Hybrid": "XGBoost +\nae_log_error"}


def counts(m, positives):
    tp = round(m["recall"] * positives)
    return positives - tp, round(tp / m["precision"] - tp)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--positives", type=int, required=True, help="số vụ gian lận trong tập test")
    a = ap.parse_args()
    ms = json.loads((ROOT / "results/experiments/metrics.json").read_text())
    ms = [m for m in ms if m["model"] != "Rule_isFlaggedFraud"]  # luật bỏ sót 1.646 vụ, làm hỏng thang trục
    names = [NAMES.get(m["model"], m["model"]) for m in ms]
    fn, fp = zip(*(counts(m, a.positives) for m in ms))
    plt.rcParams.update(STYLE)
    fig, ax = plt.subplots(figsize=(9, 5))
    x = range(len(ms))
    w = 0.38
    b1 = ax.bar([i - w / 2 for i in x], fn, w, color=FRAUD, label="Bỏ sót (giao dịch gian lận không bị báo)")
    b2 = ax.bar([i + w / 2 for i in x], fp, w, color=NORMAL, label="Báo nhầm (giao dịch bình thường bị báo)")
    for bars in (b1, b2):
        ax.bar_label(bars, labels=[vn(b.get_height()) for b in bars], padding=3, color="#5F5E5A")
    ax.set_xticks(list(x), names)
    ax.set_ylabel("Số giao dịch trên tập test")
    ax.set_title(f"Số vụ bỏ sót và báo nhầm trên {vn(a.positives)} vụ gian lận của tập test")
    ax.legend(loc="upper left")
    out = ROOT / "results/figures"
    out.mkdir(parents=True, exist_ok=True)
    fig.savefig(out / "exp_bo-sot-bao-nham.png", bbox_inches="tight", pad_inches=0.1)
    plt.close(fig)
    print(dict(zip(names, zip(fn, fp))))


if __name__ == "__main__":
    main()
