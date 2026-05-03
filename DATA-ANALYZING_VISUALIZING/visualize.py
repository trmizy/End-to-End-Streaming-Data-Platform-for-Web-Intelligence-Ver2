"""
T3 Benchmark (T3 = T1 + T2) - xuat 2 file anh rieng biet:
  - t3_line_chart.png  : Line chart tong thoi gian T3
  - t3_speedup_bar.png : Bar chart ti le tang toc T3
 
Style nhat quan voi T1 (benchmark_visualization.py) va T2 (visualize_t2.py)
Yeu cau: pip install pandas matplotlib
"""
 
import os
import math
import matplotlib
matplotlib.use("Agg")
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import numpy as np
import warnings
 
warnings.filterwarnings("ignore")
 
# ─── Paths ────────────────────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
T1_DIR   = os.path.join(BASE_DIR, "T1")
T2_DIR   = os.path.join(BASE_DIR, "T2")
DS_ORDER = ["100MB", "250MB", "500MB", "1GB", "2GB", "4GB"]
 
# ─── T1: Hadoop HDFS upload ───────────────────────────────────────────────────
hd_up = pd.read_csv(os.path.join(T1_DIR, "hadoop-mapreduce-upload-summary.csv")).dropna(subset=["dataset"])
hd_up["dataset"] = pd.Categorical(hd_up["dataset"], categories=DS_ORDER, ordered=True)
hd_up = hd_up.sort_values("dataset").reset_index(drop=True)
hd_up = hd_up.rename(columns={"avg_s": "avg_t1", "min_s": "min_t1", "max_s": "max_t1"})
 
# std T1 Hadoop (tu detail file)
hadoop_t1_std = [1.45, 1.47, 7.10, 6.20, 17.87, 32.17]
 
# ─── T1: Cloud-Native MinIO upload ────────────────────────────────────────────
cn_up = pd.read_csv(os.path.join(T1_DIR, "cloud-native-upload-summary.csv")).dropna(subset=["dataset"])
cn_up["dataset"] = pd.Categorical(cn_up["dataset"], categories=DS_ORDER, ordered=True)
cn_up = cn_up.sort_values("dataset").reset_index(drop=True)
# std T1 MinIO
minio_t1_std = [3.48, 6.41, 4.80, 6.49, 24.22, 76.31]
 
# ─── T2: Hadoop MapReduce ETL ─────────────────────────────────────────────────
hd_etl = pd.read_csv(os.path.join(T2_DIR, "hadoop-mapreduce-etl-summary.csv"),
                     encoding="latin-1")
hd_etl.columns = hd_etl.columns.str.strip()
hd_etl["avg_t_compute_sec"] = pd.to_numeric(
    hd_etl["avg_t_compute_sec"].astype(str).str.replace(r"[^\d.]", "", regex=True),
    errors="coerce"
)
hd_etl["std_t_compute_sec"] = pd.to_numeric(
    hd_etl["std_t_compute_sec"].astype(str).str.replace(r"[^\d.]", "", regex=True),
    errors="coerce"
)
hd_etl["dataset"] = pd.Categorical(hd_etl["dataset"], categories=DS_ORDER, ordered=True)
hd_etl = hd_etl.sort_values("dataset").reset_index(drop=True)
 
# ─── T2: Cloud-Native Spark ETL ───────────────────────────────────────────────
raw_cn_etl = pd.read_csv(
    os.path.join(T2_DIR, "cloud-native-etl.csv"),
    header=None,
    names=["dataset","run_number","timestamp_iso","t2_sec","launcher_sec",
           "pg_write_sec","ping_ms","status","notes"],
)
raw_cn_etl = raw_cn_etl[raw_cn_etl["dataset"] != "dataset"].copy()
raw_cn_etl["t2_sec"] = pd.to_numeric(raw_cn_etl["t2_sec"], errors="coerce")
raw_cn_etl["dataset"] = pd.Categorical(raw_cn_etl["dataset"], categories=DS_ORDER, ordered=True)
raw_cn_etl = raw_cn_etl.dropna(subset=["t2_sec"]).sort_values("dataset")
 
cn_etl = (
    raw_cn_etl.groupby("dataset", observed=True)["t2_sec"]
    .agg(avg_t2="mean", std_t2="std")
    .reset_index()
    .sort_values("dataset")
    .reset_index(drop=True)
)
 
# ─── Tinh T3 = T1 + T2, std_T3 = sqrt(std_T1^2 + std_T2^2) ──────────────────
hadoop_t1 = hd_up["avg_t1"].values
hadoop_t2 = hd_etl["avg_t_compute_sec"].values
hadoop_t2_std = hd_etl["std_t_compute_sec"].fillna(0).values
 
hadoop_t3     = hadoop_t1 + hadoop_t2
hadoop_t3_std = np.array([math.sqrt(s1**2 + s2**2)
                           for s1, s2 in zip(hadoop_t1_std, hadoop_t2_std)])
 
minio_t1  = cn_up["avg_t1_sec"].values
spark_t2  = cn_etl["avg_t2"].values
spark_t2_std = cn_etl["std_t2"].fillna(0).values
 
cn_t3     = minio_t1 + spark_t2
cn_t3_std = np.array([math.sqrt(s1**2 + s2**2)
                       for s1, s2 in zip(minio_t1_std, spark_t2_std)])
 
speedup_t3 = np.round(hadoop_t3 / cn_t3, 2)
x_pos      = np.arange(len(DS_ORDER))
 
# ══════════════════════════════════════════════════════════════════════════════
# BIEU DO 1 — Line chart T3  (style giong T1/T2)
# ══════════════════════════════════════════════════════════════════════════════
fig1, ax1 = plt.subplots(figsize=(10, 5.5), facecolor="white")
ax1.set_facecolor("white")
 
# Hadoop: solid blue + diamond (nhat quan T1/T2)
ax1.plot(x_pos, hadoop_t3,
         color="#2196F3", linewidth=2.5, linestyle="-",
         marker="D", markersize=7,
         markerfacecolor="#2196F3", markeredgecolor="#2196F3",
         label="Hadoop (HDFS + MapReduce)", zorder=3)
 
# Cloud-Native: dashed orange + open circle (nhat quan T2)
ax1.plot(x_pos, cn_t3,
         color="#FF5722", linewidth=2.5, linestyle="--",
         marker="o", markersize=9,
         markerfacecolor="white", markeredgecolor="#FF5722", markeredgewidth=2.2,
         label="Cloud-Native (MinIO + Spark)", zorder=3)
 
ax1.set_xticks(x_pos)
ax1.set_xticklabels(DS_ORDER, fontsize=11, color="#333333")
ax1.set_xlabel("Kích thước dataset", fontsize=12, color="#333333", labelpad=8)
ax1.set_ylabel("Thời gian T3 (giây)", fontsize=12, color="#333333", labelpad=8)
ax1.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{int(v)}s"))
ax1.tick_params(axis="both", labelsize=11, colors="#333333")
 
ax1.yaxis.grid(True, color="#DDDDDD", linewidth=0.8, linestyle="-")
ax1.set_axisbelow(True)
ax1.spines["top"].set_visible(False)
ax1.spines["right"].set_visible(False)
ax1.spines["left"].set_color("#CCCCCC")
ax1.spines["bottom"].set_color("#CCCCCC")
 
ax1.legend(loc="lower left", bbox_to_anchor=(0.0, 1.02), ncol=2,
           fontsize=11, frameon=False, labelcolor="#333333",
           handlelength=3.5, handleheight=1.2, borderaxespad=0)
 
fig1.subplots_adjust(bottom=0.15)
fig1.text(0.5, 0.02,
          "(a) Đường cong T3 theo kích thước dataset từ 100 MB đến 4 GB",
          ha="center", fontsize=11, color="#444444", style="italic")
 
out1 = os.path.join(BASE_DIR, "t3_line_chart.png")
fig1.savefig(out1, dpi=150, bbox_inches="tight", facecolor="white")
plt.close(fig1)
print(f"[OK] Saved: {out1}")
 
# ══════════════════════════════════════════════════════════════════════════════
# BIEU DO 2 — Bar chart speedup T3  (style giong T2 speedup bar)
# ══════════════════════════════════════════════════════════════════════════════
fig2, ax2 = plt.subplots(figsize=(9, 6), facecolor="white")
ax2.set_facecolor("white")
 
bar_color = "#4A7C3F"
bars = ax2.bar(x_pos, speedup_t3, color=bar_color, width=0.55,
               zorder=3, edgecolor="white", linewidth=0.5)
 
for bar, val in zip(bars, speedup_t3):
    ax2.text(bar.get_x() + bar.get_width() / 2,
             bar.get_height() + 0.04,
             f"{val:.2f}",
             ha="center", va="bottom",
             fontsize=11, fontweight="bold", color="#333333")
 
ax2.axhline(1.0, color="#AAAAAA", linewidth=1.3, linestyle="--", zorder=2)
 
ax2.set_xticks(x_pos)
ax2.set_xticklabels(DS_ORDER, fontsize=11, color="#333333")
ax2.set_xlabel("Kích thước dataset", fontsize=12, color="#333333", labelpad=8)
ax2.set_ylabel("Tỷ lệ tăng tốc (T3_Hadoop / T3_CloudNative)",
               fontsize=12, color="#333333", labelpad=8)
ax2.tick_params(axis="both", colors="#555555", labelsize=10)
ax2.set_ylim(0, max(speedup_t3) + 0.8)
ax2.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:.1f}"))
 
ax2.yaxis.grid(True, color="#DDDDDD", linewidth=0.7, linestyle="-")
ax2.set_axisbelow(True)
ax2.spines["top"].set_visible(False)
ax2.spines["right"].set_visible(False)
ax2.spines["left"].set_color("#CCCCCC")
ax2.spines["bottom"].set_color("#CCCCCC")
 
fig2.subplots_adjust(bottom=0.15)
fig2.text(0.5, 0.02,
          "(b) Tỷ lệ tăng tốc T3_Hadoop / T3_CloudNative",
          ha="center", fontsize=11, color="#444444", style="italic")
fig2.tight_layout(rect=[0, 0.06, 1, 1])
 
out2 = os.path.join(BASE_DIR, "t3_speedup_bar.png")
fig2.savefig(out2, dpi=150, bbox_inches="tight", facecolor="white")
plt.close(fig2)
print(f"[OK] Saved: {out2}")