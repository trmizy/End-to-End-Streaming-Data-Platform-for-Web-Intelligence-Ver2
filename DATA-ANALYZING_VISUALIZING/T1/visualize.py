"""
Truc quan du lieu benchmark upload:
  - Hadoop HDFS (solid blue line)
  - Cloud-Native MinIO (dashed orange line)

Yeu cau: pip install pandas matplotlib
"""

import os
import matplotlib
matplotlib.use("Agg")
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import warnings

warnings.filterwarnings("ignore")

# ─── Paths ───────────────────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

cn_sum = pd.read_csv(os.path.join(BASE_DIR, "cloud-native-upload-summary.csv")).dropna(subset=["dataset"])
hd_sum = pd.read_csv(os.path.join(BASE_DIR, "hadoop-mapreduce-upload-summary.csv")).dropna(subset=["dataset"])

DS_ORDER = ["100MB", "250MB", "500MB", "1GB", "2GB", "4GB"]
for df in [cn_sum, hd_sum]:
    df["dataset"] = pd.Categorical(df["dataset"], categories=DS_ORDER, ordered=True)

cn_sum = cn_sum.sort_values("dataset").reset_index(drop=True)
hd_sum = hd_sum.sort_values("dataset").reset_index(drop=True)

# Hadoop summary dung ten cot khac
hd_sum = hd_sum.rename(columns={"avg_s": "avg_t1_sec"})

# ─── Figure ──────────────────────────────────────────────────────────────────
fig, ax = plt.subplots(figsize=(10, 5.5), facecolor="white")
ax.set_facecolor("white")

x_labels = DS_ORDER
x_pos    = range(len(x_labels))

# --- Hadoop HDFS: solid blue line with diamond markers ---
ax.plot(
    x_pos, hd_sum["avg_t1_sec"],
    color="#2196F3",        # xanh duong dam
    linewidth=2.5,
    linestyle="-",
    marker="D",
    markersize=7,
    markerfacecolor="#2196F3",
    markeredgecolor="#2196F3",
    label="Hadoop HDFS",
    zorder=3,
)

# --- Cloud-Native MinIO: dashed orange line with circle markers ---
ax.plot(
    x_pos, cn_sum["avg_t1_sec"],
    color="#FF5722",        # cam
    linewidth=2.5,
    linestyle="--",
    marker="o",
    markersize=8,
    markerfacecolor="#FF5722",
    markeredgecolor="#FF5722",
    label="Cloud-Native MinIO",
    zorder=3,
)

# ─── Axes labels & ticks ─────────────────────────────────────────────────────
ax.set_xticks(list(x_pos))
ax.set_xticklabels(x_labels, fontsize=11, color="#333333")
ax.set_xlabel("Kích thước dataset", fontsize=12, color="#333333", labelpad=8)
ax.set_ylabel("Thời gian T1 (giây)", fontsize=12, color="#333333", labelpad=8)

# Y-axis: suffix "s" giong anh mau (0s, 100s, 200s ...)
ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{int(v)}s"))
ax.tick_params(axis="y", labelsize=11, colors="#333333")
ax.tick_params(axis="x", labelsize=11, colors="#333333")

# ─── Grid: chi ngang, nhat, khong co vien ────────────────────────────────────
ax.yaxis.grid(True, color="#DDDDDD", linewidth=0.8, linestyle="-")
ax.set_axisbelow(True)
ax.spines["top"].set_visible(False)
ax.spines["right"].set_visible(False)
ax.spines["left"].set_color("#CCCCCC")
ax.spines["bottom"].set_color("#CCCCCC")

# ─── Legend (phia tren bieu do, canh giua) ───────────────────────────────────
leg = ax.legend(
    loc="lower left",
    bbox_to_anchor=(0.0, 1.02),
    ncol=2,
    fontsize=11,
    frameon=False,
    labelcolor="#333333",
    handlelength=3.5,   # dai hon de duong dut ro hon
    handleheight=1.2,
    borderaxespad=0,
)

# ─── Save + mo anh ──────────────────────────────────────────────────────────
out_path = os.path.join(BASE_DIR, "benchmark_visualization.png")
fig.savefig(out_path, dpi=150, bbox_inches="tight", facecolor="white")
plt.close()
print(f"[OK] Saved: {out_path}")
os.startfile(out_path)
