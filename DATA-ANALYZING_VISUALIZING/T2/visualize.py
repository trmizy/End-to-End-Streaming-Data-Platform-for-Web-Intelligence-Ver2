"""
T2 Benchmark - xuat 2 file anh rieng biet:
  - t2_line_chart.png  : Line chart log scale
  - t2_speedup_bar.png : Bar chart ti le tang toc

Yeu cau: pip install pandas matplotlib
"""

import os
import matplotlib
matplotlib.use("Agg")
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import numpy as np
import warnings

warnings.filterwarnings("ignore")

# ─── Paths ───────────────────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DS_ORDER = ["100MB", "250MB", "500MB", "1GB", "2GB", "4GB"]

# ─── Doc Hadoop summary ──────────────────────────────────────────────────────
hd_sum = pd.read_csv(os.path.join(BASE_DIR, "hadoop-mapreduce-etl-summary.csv"),
                     encoding="latin-1")
hd_sum.columns = hd_sum.columns.str.strip()
for col in ["avg_t_compute_sec", "min_t_compute_sec", "max_t_compute_sec"]:
    hd_sum[col] = pd.to_numeric(
        hd_sum[col].astype(str).str.replace(r"[^\d.]", "", regex=True),
        errors="coerce"
    )
hd_sum["dataset"] = pd.Categorical(hd_sum["dataset"], categories=DS_ORDER, ordered=True)
hd_sum = hd_sum.sort_values("dataset").reset_index(drop=True)
hd_sum = hd_sum.rename(columns={
    "avg_t_compute_sec": "avg_t2",
    "min_t_compute_sec": "min_t2",
    "max_t_compute_sec": "max_t2",
})

# ─── Doc Cloud-Native detail (header bi lap) ─────────────────────────────────
raw_cn = pd.read_csv(
    os.path.join(BASE_DIR, "cloud-native-etl.csv"),
    header=None,
    names=["dataset","run_number","timestamp_iso","t2_sec","launcher_sec",
           "pg_write_sec","ping_ms","status","notes"],
)
raw_cn = raw_cn[raw_cn["dataset"] != "dataset"].copy()
raw_cn["t2_sec"] = pd.to_numeric(raw_cn["t2_sec"], errors="coerce")
raw_cn["dataset"] = pd.Categorical(raw_cn["dataset"], categories=DS_ORDER, ordered=True)
raw_cn = raw_cn.dropna(subset=["t2_sec"]).sort_values("dataset")

cn_sum = (
    raw_cn.groupby("dataset", observed=True)["t2_sec"]
    .agg(avg_t2="mean", min_t2="min", max_t2="max")
    .reset_index()
    .sort_values("dataset")
    .reset_index(drop=True)
)

# ─── Speedup ─────────────────────────────────────────────────────────────────
speedup = (hd_sum["avg_t2"].values / cn_sum["avg_t2"].values).round(2)
x_pos   = np.arange(len(DS_ORDER))

# ══════════════════════════════════════════════════════════════════════════════
# BIEU DO 1: Line chart - style giong T1
# ══════════════════════════════════════════════════════════════════════════════
fig1, ax1 = plt.subplots(figsize=(10, 5.5), facecolor="white")
ax1.set_facecolor("white")

x_labels = DS_ORDER
x_pos_line = range(len(DS_ORDER))

# --- Hadoop MapReduce: solid blue + diamond (giong T1 Hadoop HDFS) ---
ax1.plot(
    x_pos_line, hd_sum["avg_t2"],
    color="#2196F3",
    linewidth=2.5,
    linestyle="-",
    marker="D",
    markersize=7,
    markerfacecolor="#2196F3",
    markeredgecolor="#2196F3",
    label="Hadoop MapReduce",
    zorder=3,
)

# --- Cloud-Native Spark: dashed orange + open circle (phan biet voi T1) ---
ax1.plot(
    x_pos_line, cn_sum["avg_t2"],
    color="#FF5722",
    linewidth=2.5,
    linestyle="--",
    marker="o",
    markersize=9,
    markerfacecolor="white",        # rong de phan biet voi T1
    markeredgecolor="#FF5722",
    markeredgewidth=2.2,
    label="Cloud-Native Spark",
    zorder=3,
)

# --- Axes ---
ax1.set_xticks(list(x_pos_line))
ax1.set_xticklabels(x_labels, fontsize=11, color="#333333")
ax1.set_xlabel("Kích thước dataset", fontsize=12, color="#333333", labelpad=8)
ax1.set_ylabel("Thời gian T2 (giây)", fontsize=12, color="#333333", labelpad=8)

ax1.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{int(v)}s"))
ax1.tick_params(axis="y", labelsize=11, colors="#333333")
ax1.tick_params(axis="x", labelsize=11, colors="#333333")

# --- Grid & spines ---
ax1.yaxis.grid(True, color="#DDDDDD", linewidth=0.8, linestyle="-")
ax1.set_axisbelow(True)
ax1.spines["top"].set_visible(False)
ax1.spines["right"].set_visible(False)
ax1.spines["left"].set_color("#CCCCCC")
ax1.spines["bottom"].set_color("#CCCCCC")

# --- Legend phia tren ---
ax1.legend(
    loc="lower left",
    bbox_to_anchor=(0.0, 1.02),
    ncol=2,
    fontsize=11,
    frameon=False,
    labelcolor="#333333",
    handlelength=3.5,
    handleheight=1.2,
    borderaxespad=0,
)

out1 = os.path.join(BASE_DIR, "t2_line_chart.png")
fig1.subplots_adjust(bottom=0.15)
fig1.text(0.5, 0.02,
          "(a) Đường cong T2 theo kích thước dataset từ 100 MB đến 4 GB",
          ha="center", fontsize=11, color="#444444", style="italic")
fig1.savefig(out1, dpi=150, bbox_inches="tight", facecolor="white")
plt.close(fig1)
print(f"[OK] Saved: {out1}")
os.startfile(out1)

# ══════════════════════════════════════════════════════════════════════════════
# BIEU DO 2: Bar chart - Speedup
# ══════════════════════════════════════════════════════════════════════════════
fig2, ax2 = plt.subplots(figsize=(9, 6), facecolor="white")
ax2.set_facecolor("white")

bar_color = "#4A7C3F"
bars = ax2.bar(x_pos, speedup,
               color=bar_color, width=0.55,
               zorder=3, edgecolor="white", linewidth=0.5)

# --- Nhan tren cot ---
for bar, val in zip(bars, speedup):
    ax2.text(bar.get_x() + bar.get_width() / 2,
             bar.get_height() + 0.05,
             f"{val:.2f}",
             ha="center", va="bottom",
             fontsize=11, fontweight="bold", color="#333333")

# --- Duong ke 1x ---
ax2.axhline(1.0, color="#AAAAAA", linewidth=1.3, linestyle="--", zorder=2)

# --- Axes ---
ax2.set_xticks(x_pos)
ax2.set_xticklabels(DS_ORDER, fontsize=11, color="#333333")
ax2.set_xlabel("Kích thước dataset", fontsize=12, color="#333333", labelpad=8)
ax2.set_ylabel("Tỷ lệ tăng tốc (T2_Hadoop / T2_Spark)", fontsize=12, color="#333333", labelpad=8)
ax2.tick_params(axis="both", colors="#555555", labelsize=10)
ax2.set_ylim(0, max(speedup) + 1.2)
ax2.yaxis.set_major_formatter(
    ticker.FuncFormatter(lambda v, _: f"{v:.1f}")
)

# --- Grid & spines ---
ax2.yaxis.grid(True, color="#DDDDDD", linewidth=0.7, linestyle="-")
ax2.set_axisbelow(True)
ax2.spines["top"].set_visible(False)
ax2.spines["right"].set_visible(False)
ax2.spines["left"].set_color("#CCCCCC")
ax2.spines["bottom"].set_color("#CCCCCC")

out2 = os.path.join(BASE_DIR, "t2_speedup_bar.png")
fig2.subplots_adjust(bottom=0.15)
fig2.text(0.5, 0.02,
          "(b) Tỷ lệ tăng tốc T2_Hadoop / T2_Spark",
          ha="center", fontsize=11, color="#444444", style="italic")
fig2.tight_layout(rect=[0, 0.06, 1, 1])
fig2.savefig(out2, dpi=150, bbox_inches="tight", facecolor="white")
plt.close(fig2)
print(f"[OK] Saved: {out2}")
os.startfile(out2)
