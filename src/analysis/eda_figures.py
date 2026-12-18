"""T10: vẽ 6 biểu đồ EDA theo docs/style_guide.md từ CSV PaySim.

Chạy ở thư mục gốc repo (sau `make data` hoặc khi đã có CSV trong data/raw/):
    python -m src.analysis.eda_figures
Số liệu dùng trong hình được in ra màn hình để người review đối chiếu.
"""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import FuncFormatter

from src.common.config import ROOT

NORMAL, FRAUD, NEUTRAL = "#0F6E56", "#C0392B", "#5F5E5A"
TITLE, GRID = "#2C2C2A", "#888780"
COLS = ["step", "type", "amount", "oldbalanceOrg", "newbalanceOrig", "isFraud"]

STYLE = {
    "font.family": "sans-serif",
    "font.sans-serif": ["Helvetica", "Arial", "Liberation Sans", "DejaVu Sans"],
    "font.size": 12,
    "axes.titlesize": 14,
    "axes.titleweight": "bold",
    "axes.titlecolor": TITLE,
    "axes.titlepad": 14,
    "axes.labelsize": 12,
    "axes.labelcolor": NEUTRAL,
    "axes.edgecolor": GRID,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "axes.grid.axis": "y",
    "axes.axisbelow": True,
    "grid.color": GRID,
    "grid.alpha": 0.3,
    "grid.linewidth": 0.8,
    "xtick.color": NEUTRAL,
    "ytick.color": NEUTRAL,
    "legend.fontsize": 12,
    "legend.frameon": False,
    "legend.labelcolor": NEUTRAL,
    "figure.facecolor": "white",
    "savefig.dpi": 200,
}


def vn(x, digits=0):
    """Định dạng số kiểu Việt Nam: 6.354.407 và 0,13."""
    return f"{x:,.{digits}f}".translate(str.maketrans(",.", ".,"))


def log_axis(ax, bottom, top):
    ax.set_yscale("log")
    ax.set_ylim(bottom, top)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: vn(v) if v >= 1 else f"{v:g}".replace(".", ",")))
    ax.minorticks_off()


def save(fig, out, name):
    fig.savefig(out / f"eda_{name}.png", bbox_inches="tight", pad_inches=0.1)
    plt.close(fig)


def phan_bo_nhan(df, out):
    n = df.isFraud.value_counts().reindex([0, 1], fill_value=0)
    print("\n[phan-bo-nhan]", n.to_dict())
    fig, ax = plt.subplots(figsize=(10, 4.8))
    bars = ax.bar(["Bình thường", "Gian lận"], n, width=0.4, color=[NORMAL, FRAUD])
    ax.bar_label(bars, [f"{vn(v)}\n({vn(v / len(df) * 100, 2)} %)" for v in n], padding=3, color=NEUTRAL)
    log_axis(ax, 1, n.max() * 30)
    ax.set(title="Phân bố nhãn isFraud", ylabel="Số giao dịch (trục log)")
    save(fig, out, "phan-bo-nhan")


def loai_giao_dich(df, out):
    t = df.groupby("type", observed=True).isFraud.agg(["count", "sum"]).sort_values("count", ascending=False)
    rate = t["sum"] / t["count"] * 100
    print("\n[loai-giao-dich]\n", t.assign(rate_pct=rate.round(4)).to_string())
    fig, (a, b) = plt.subplots(1, 2, figsize=(13, 4.8), layout="constrained")
    x = t.index.astype(str)
    a.bar_label(a.bar(x, t["count"], color=NEUTRAL), [vn(v) for v in t["count"]], padding=3, color=NEUTRAL)
    log_axis(a, 1000, t["count"].max() * 5)
    a.set(title="Số giao dịch theo loại", ylabel="Số giao dịch (trục log)")
    labels = [f"{vn(r, 2)} %\n({vn(s)} vụ)" for r, s in zip(rate, t["sum"])]
    b.bar_label(b.bar(x, rate, color=FRAUD), labels, padding=3, color=NEUTRAL)
    b.set_ylim(0, rate.max() * 1.3)
    b.yaxis.set_major_formatter(FuncFormatter(lambda v, _: vn(v, 1)))
    b.set(title="Tỷ lệ gian lận theo loại", ylabel="Tỷ lệ gian lận (%)")
    save(fig, out, "loai-giao-dich")


def amount(fr, out):
    zero = fr.amount == 0
    n_zero = fr[zero].isFraud.value_counts().reindex([0, 1], fill_value=0)
    pos = fr[~zero]
    bins = np.logspace(0, 8, 60)
    fig, ax = plt.subplots(figsize=(10, 5))
    for label, name, color in [(0, "Bình thường", NORMAL), (1, "Gian lận", FRAUD)]:
        s = pos.loc[pos.isFraud == label, "amount"].clip(lower=1)
        ax.hist(s, bins=bins, weights=np.full(len(s), 100 / len(s)), color=color, alpha=0.6, label=name)
        print(f"\n[amount] {name}: n={len(s)}, trung vị={s.median():.0f}, amount=0 đã loại: {n_zero[label]}")
    ax.set_xscale("log")
    ax.set_xlim(1e2, 1e8)
    ax.set(title="Phân bố amount theo nhãn (TRANSFER, CASH_OUT)", xlabel="amount (trục log)",
           ylabel="Tỷ lệ trong từng nhóm (%)")
    fig.legend(loc="upper center", bbox_to_anchor=(0.5, 0.0), ncol=2)
    note = (f"Không vẽ giao dịch amount = 0 (gian lận: {vn(n_zero[1])}, bình thường: {vn(n_zero[0])}) "
            "vì trục log không biểu diễn được 0.")
    n_low = int((pos.amount < 100).sum())
    if n_low:
        note += f"\nTrục x bắt đầu từ 10², {vn(n_low)} giao dịch amount < 100 nằm ngoài khung."
    fig.text(0.5, -0.1, note, ha="center", va="top", color=NEUTRAL, fontsize=12)
    save(fig, out, "amount")


def so_du(fr, out):
    flags = pd.DataFrame({
        "Rút sạch\n(oldbalanceOrg = amount)": fr.oldbalanceOrg == fr.amount,
        "Số dư gửi\ntrước = sau = 0": (fr.oldbalanceOrg == 0) & (fr.newbalanceOrig == 0) & (fr.amount > 0),
        "errorBalanceOrig = 0": (fr.newbalanceOrig + fr.amount - fr.oldbalanceOrg).abs() < 1e-6,
    })
    pct = flags.groupby(fr.isFraud).mean().reindex([0, 1]) * 100
    print("\n[so-du] %\n", pct.round(2).T.to_string())
    fig, ax = plt.subplots(figsize=(10, 5))
    x = np.arange(flags.shape[1])
    for label, name, color, dx in [(0, "Bình thường", NORMAL, -0.19), (1, "Gian lận", FRAUD, 0.19)]:
        bars = ax.bar(x + dx, pct.loc[label], width=0.38, color=color, label=name)
        ax.bar_label(bars, [f"{vn(v, 1)} %" for v in pct.loc[label]], padding=3, color=NEUTRAL)
    ax.set_xticks(x, flags.columns)
    ax.set_ylim(0, 115)
    ax.set(title="Dấu hiệu số dư theo nhãn (TRANSFER, CASH_OUT)", ylabel="Tỷ lệ giao dịch (%)")
    fig.legend(loc="upper center", bbox_to_anchor=(0.5, 0.0), ncol=2)
    save(fig, out, "so-du")


def theo_thoi_gian(fr, key, ticks, title, xlabel, name, out):
    t = fr.groupby(key).isFraud.agg(["count", "sum"])
    rate = t["sum"] / t["count"] * 100
    print(f"\n[{name}]\n", t.assign(rate_pct=rate.round(3)).to_string())
    fig, (a, b) = plt.subplots(2, 1, figsize=(10, 7.5), layout="constrained")
    a.bar(t.index, t["count"], color=NEUTRAL)
    log_axis(a, 100, max(1_000_000, t["count"].max() * 1.5))
    a.set(title=title[0], ylabel="Số giao dịch (trục log)")
    b.bar(t.index, rate, color=FRAUD)
    log_axis(b, 0.01, 130)
    b.set(title=title[1], ylabel="Tỷ lệ gian lận (%, trục log)", xlabel=xlabel)
    for ax in (a, b):
        ax.set_xticks(ticks)
        ax.margins(x=0.01)
    save(fig, out, name)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--csv", type=Path, help="mặc định: file CSV trong data/raw/")
    p.add_argument("--out", type=Path, default=ROOT / "results" / "figures")
    args = p.parse_args()
    path = args.csv or next(iter(sorted((ROOT / "data" / "raw").glob("*.csv"))), None)
    if path is None:
        p.error("chưa có CSV trong data/raw/: chạy `make data` hoặc truyền --csv")

    df = pd.read_csv(path, usecols=COLS, dtype={"type": "category"})
    print(f"Đọc {path.name}: {vn(len(df))} giao dịch")
    fr = df[df.type.isin(["TRANSFER", "CASH_OUT"])]
    args.out.mkdir(parents=True, exist_ok=True)

    with plt.rc_context(STYLE):
        phan_bo_nhan(df, args.out)
        loai_giao_dich(df, args.out)
        amount(fr, args.out)
        so_du(fr, args.out)
        theo_thoi_gian(fr, fr.step % 24, range(24),
                       ("Số giao dịch theo giờ trong ngày (TRANSFER, CASH_OUT)", "Tỷ lệ gian lận theo giờ trong ngày"),
                       "Giờ trong ngày (step mod 24)", "theo-gio", args.out)
        theo_thoi_gian(fr, (fr.step - 1) // 24 + 1, range(1, 32, 5),
                       ("Số giao dịch theo ngày (TRANSFER, CASH_OUT)", "Tỷ lệ gian lận theo ngày"),
                       "Ngày mô phỏng", "theo-ngay", args.out)
    print(f"\nĐã lưu 6 hình vào {args.out}")


if __name__ == "__main__":
    main()