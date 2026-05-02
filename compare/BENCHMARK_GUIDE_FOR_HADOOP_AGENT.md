# HƯỚNG DẪN BENCHMARK SO SÁNH: SPARK/K8S vs HADOOP MAPREDUCE

**Phiên bản:** 1.0 | **Ngày tạo:** 2026-04-27 | **Tác giả:** Nhóm Spark/K8s

> **Dành cho:** AI agent hỗ trợ nhóm Hadoop MapReduce.
> Tài liệu này mô tả cách 2 nhóm đo timing để có kết quả **so sánh được** với nhau.
> Đọc toàn bộ trước khi implement bất cứ thay đổi nào.

---

## 0. NGỮ CẢNH DỰ ÁN

### 0.1 Bối cảnh chung

Hai nhóm sinh viên cùng implement **một data pipeline xử lý dữ liệu Binance cryptocurrency** với 2 framework khác nhau và benchmark hiệu năng. Sau đó so sánh kết quả với nhau.

**Pipeline gồm 6 stages:**

| Stage | Mô tả | Output |
|-------|-------|--------|
| 1 | `dim_symbols` | 100 symbols từ ticker CSV |
| 2 | `fact_klines (1m)` | OHLCV candlestick 1 phút |
| 3 | `fact_klines resample` | Resample sang 5m/15m/30m/1h/4h/1d |
| 4 | `mart_trade_metrics` | Money flow + whale signals mỗi symbol |
| 5 | `fact_ticker_24h_snapshots` | Ticker snapshot 24h |
| 6 | `analysis_top_coins → mart_top_coins` | Top 10 coins dài hạn theo score |

**Input data:** CSV files chia theo dataset size (250MB, 500MB, 1GB, 2GB, 4GB), mỗi dataset gồm 3 loại file:
- `klines_1m_*.csv` — dữ liệu nến 1 phút, 100 symbols
- `ticker_24h_*.csv` — snapshot ticker 24h
- `trades_*.csv` — raw trades (54 files mỗi dataset 1GB)

### 0.2 Nhóm Spark/K8s (nhóm bạn)

```
Binance REST API
      │ download CSV
      ▼
Windows host (local storage)
      │ T_upload: boto3 upload ~1.4 MB/s qua Tailscale
      ▼
MinIO Object Storage (S3-compatible, EC 2+1, 3 nodes)
      │ T_compute: spark-submit → run_all.py
      ▼
Spark 3.5.4 on K3s Kubernetes
  ├── Driver: control1 node
  ├── Executor 1: worker1 (10.42.1.x)
  └── Executor 2: worker2 (10.42.3.x)   ← worker3 hiện đang down
      │ chỉ lần cuối dataset lớn nhất
      ▼
PostgreSQL (postgres.bigdata.svc.cluster.local:5432)
```

**Hardware Spark/K8s:**
- control1 (driver): K3s master
- worker1, worker2: mỗi node 4GB RAM, 2 CPU cores
- Executor config: 1792m memory + 512m overhead, 1 core, 2 instances
- MinIO: EC 2+1 replication trên 3 worker nodes

**Image Docker:** `huytrongbeou1310/bigdata_spark_postgresql:v1.5.0-skip-pg`

### 0.3 Nhóm Hadoop MapReduce (nhóm bạn)

```
CSV files (local)
      │ T_upload: hdfs dfs -put
      ▼
HDFS (Hadoop 3.3.6, replication=1)
      │ T_compute: YARN MapReduce jobs
      ▼
MapReduce on YARN
  ├── Master: AMD Ryzen 7 4800H, 5 cores, 8.3GB RAM (100.116.75.54)
  ├── worker1: 100.125.9.37   ← ⚠️ KHÔNG KẾT NỐI ĐƯỢC tại thời điểm 08:17 UTC 2026-04-27
  ├── worker2: 100.113.217.104 ← ⚠️ KHÔNG KẾT NỐI ĐƯỢC tại thời điểm 08:17 UTC 2026-04-27
  └── worker3: 100.117.20.61  (active)
      │ optional
      ▼
PostgreSQL
```

**Hardware Hadoop (theo cluster_config_20260427_081729.txt):**
- Master + 3 workers × 8 vCore, 8.2GB RAM mỗi node (khi đủ node)
- YARN config: 8192MB memory, 8 vCores mỗi NodeManager
- Hadoop 3.3.6, Java 11.0.27

> **⚠️ Vấn đề phát hiện:** Tại thời điểm tạo cluster config (08:17 UTC 27/04/2026),
> 2 trong 3 worker nodes (100.125.9.37 và 100.113.217.104) **không kết nối được**.
> Cần khởi động lại các workers này trước khi chạy benchmark để có kết quả đầy đủ.

### 0.4 Trạng thái hiện tại của kết quả Hadoop

Từ file `hadoop_100mb_result.sql` và `PHAN_HOI_DONG_BO_TIEU_CHI.md`:

| Vấn đề | Chi tiết | Cần fix |
|--------|---------|---------|
| Sai số symbols | 25 thay vì 100 | ✅ Phải dùng đúng dataset 100 symbols |
| `mart_top_coins` rỗng | Pipeline stage 6 không có output | ✅ Fix pipeline |
| CSV header thành data | Row 546 chứa "SYMBOLS" | ✅ Skip header khi đọc CSV |
| Không có timing | Không có T_compute/T_total | ✅ Implement logging (hướng dẫn bên dưới) |
| Dataset khác nhau | Hadoop chạy 100MB, Spark chạy 1GB+ | ✅ Cần chạy cùng dataset sizes |
| 2 workers down | Chỉ còn 1 worker active | ✅ Khởi động lại workers |

---

## 1. TIÊU CHÍ ĐO THỜI GIAN CHUNG

### 1.1 Ba metrics bắt buộc

| Metric | Định nghĩa | **KHÔNG tính** |
|--------|-----------|----------------|
| **T_upload** | Thời gian upload CSV từ local lên storage (MinIO hoặc HDFS) | - |
| **T_compute** | Thời gian framework xử lý thuần túy (Spark hoặc MapReduce) | PostgreSQL JDBC write |
| **T_total** | Wall-clock từ submit job đến pipeline hoàn tất | - |

> **Quy tắc vàng:** `T_compute` phải đo **cùng một khái niệm** ở cả 2 nhóm.
> Nhóm Spark đo Spark processing time (không có JDBC write).
> Nhóm Hadoop phải đo YARN MapReduce time (không có JDBC write).

### 1.2 Quy tắc bắt buộc

```
RUNS_PER_DATASET = 5
SYMBOLS          = 100  (bắt buộc, không phải 25 hay 50)
DATASETS         = [250MB, 500MB, 1GB, 2GB, 6GB, 8GB, 10GB, 12GB]
VALID_STATUS     = "ok"  (run có lỗi không được đưa vào avg/min/max)
MIN_VALID_RUNS   = 3     (nếu < 3 runs ok → dataset không hợp lệ, phải chạy lại)
```

### 1.3 Cách tính thống kê

```python
# Sau 5 runs, tính cho mỗi dataset:
valid_runs = [r for r in runs if r.status == "ok"]
avg_T_compute = mean([r.t_compute_sec for r in valid_runs])
min_T_compute = min(...)
max_T_compute = max(...)
```

---

## 2. NHÓM SPARK ĐO T_COMPUTE NHƯ THẾ NÀO

*(Phần này để nhóm Hadoop hiểu khái niệm tương đương cần implement)*

### 2.1 Cơ chế `ETL_SKIP_PG_WRITE=true`

Khi `ETL_SKIP_PG_WRITE=true` (mặc định cho tất cả runs):

```python
# Trong run_all.py — monkey-patch DataFrameWriter.jdbc
def _spark_only_jdbc(self, url, table, mode=None, properties=None):
    if any(table.startswith(p) for p in ("fact_", "mart_", "staging_")):
        cnt = self._df.count()   # buộc Spark COMPUTE thực sự (không lazy-skip)
        print(f"[SKIP-PG] {table}: {cnt:,} rows computed, JDBC write skipped")
    else:
        _orig_jdbc(self, url, table, mode=mode, properties=properties)
```

→ Spark vẫn đọc data từ MinIO, thực hiện toàn bộ transform, nhưng **không ghi vào PostgreSQL**.
→ `_pg_write_sec[0] = 0.0` nên `T_compute = T_total`.

### 2.2 Log format của Spark

Sau mỗi run, driver log in ra:

```
Tổng thời gian: 312.5s
Tổng thời gian xử lý Spark: 312.5s
```

Script `run_etl.py` parse dòng này → lưu vào cột `launcher_sec` trong CSV.

### 2.3 CSV của nhóm Spark (`etl_runs.csv`)

```
dataset, run_number, timestamp_iso, t2_sec, launcher_sec, status, notes
1GB,     1,         2026-04-27T..., 398.1, 312.5,        ok,     
1GB,     2,         2026-04-27T..., 394.2, 308.3,        ok,
```

- `launcher_sec` = **T_compute** (dùng để so sánh)
- `t2_sec` = T_total (bao gồm K8s scheduling overhead)

---

## 3. NHÓM HADOOP CẦN ĐO T_COMPUTE NHƯ THẾ NÀO

### 3.1 Nguyên tắc

Không chạy bước JDBC write vào PostgreSQL trong benchmark. Chỉ ghi output ra HDFS. Khi đó:

```
T_compute = tổng YARN application time của tất cả các MapReduce jobs trong pipeline
```

### 3.2 Lấy timing từ YARN

```bash
# Lấy app ID sau khi submit job
yarn application -list -appStates ALL

# Lấy timing
yarn application -status application_XXXXX_YYYY
```

Output chứa:
```
Start-Time  : 1745750400000   (Unix milliseconds)
Finish-Time : 1745750823000
Final-State : SUCCEEDED
```

Tính:
```python
T_compute_stage = (Finish-Time - Start-Time) / 1000.0   # giây
T_compute_pipeline = sum(T_compute_stage_i for i in all_stages)
```

### 3.3 Hoặc dùng YARN REST API (ổn định hơn)

```python
import requests

def get_yarn_app_time(rm_host, app_id):
    url = f"http://{rm_host}:8088/ws/v1/cluster/apps/{app_id}"
    app = requests.get(url, timeout=30).json()["app"]
    elapsed = (app["finishedTime"] - app["startedTime"]) / 1000.0
    return elapsed, app["finalStatus"]   # (giây, "SUCCEEDED"/"FAILED")
```

### 3.4 Tách T_pg_write nếu cần

Nếu pipeline có bước ghi PostgreSQL sau MapReduce, đo riêng và trừ ra:

```python
# Đo riêng bước PG write
t0 = time.time()
subprocess.run(["python3", "pg_writer.py", output_hdfs_path], check=True)
t_pg_write = time.time() - t0

# T_compute KHÔNG bao gồm t_pg_write
T_compute = sum(yarn_app_times)   # chỉ YARN time
T_pg_write = t_pg_write           # log riêng
```

### 3.5 Log format bắt buộc (print vào stdout sau mỗi run)

```
T_COMPUTE=423.7s
T_PG_WRITE=0.0s
T_TOTAL=451.2s
MR_STATUS=SUCCEEDED
```

---

## 4. CSV FORMAT CHUẨN (cả 2 nhóm)

### 4.1 Schema

File: `hadoop_etl_runs.csv`

```
framework,dataset_size_mb,run_number,timestamp_iso,t_upload_sec,t_compute_sec,t_total_sec,t_pg_write_sec,status,notes
```

| Cột | Kiểu | Mô tả |
|-----|------|-------|
| `framework` | string | `"hadoop_mapreduce"` |
| `dataset_size_mb` | int | 250, 500, 1024, 2048, 6144, 8192, 10240, 12288 |
| `run_number` | int | 1..5 |
| `timestamp_iso` | string | ISO 8601 UTC |
| `t_upload_sec` | float | Thời gian `hdfs dfs -put` (giây) |
| `t_compute_sec` | float | **T_compute** — YARN time, không có PG write |
| `t_total_sec` | float | Wall-clock toàn bộ pipeline |
| `t_pg_write_sec` | float | `0.0` khi skip PG, > 0 khi ghi |
| `status` | string | `"ok"` \| `"error"` \| `"timeout"` |
| `notes` | string | Mô tả lỗi nếu status != ok |

### 4.2 Ví dụ rows hợp lệ

```csv
framework,dataset_size_mb,run_number,timestamp_iso,t_upload_sec,t_compute_sec,t_total_sec,t_pg_write_sec,status,notes
hadoop_mapreduce,1024,1,2026-04-27T09:00:00+00:00,52.3,489.2,541.7,0.0,ok,
hadoop_mapreduce,1024,2,2026-04-27T09:20:00+00:00,0.0,492.1,492.1,0.0,ok,data already on HDFS
hadoop_mapreduce,1024,3,2026-04-27T09:40:00+00:00,0.0,501.3,501.3,0.0,ok,
```

### 4.3 Mapping so sánh giữa 2 nhóm

| Nhóm Spark | Nhóm Hadoop | Ý nghĩa |
|-----------|------------|---------|
| `launcher_sec` | `t_compute_sec` | **T_compute — dùng để so sánh chính** |
| `t2_sec` | `t_total_sec` | T_total (wall-clock, có overhead) |
| `status` | `status` | `"ok"` mới được tính |

> **Lưu ý:** So sánh `launcher_sec` (Spark) với `t_compute_sec` (Hadoop).
> **Không** so sánh `t2_sec` của Spark với `t_compute_sec` của Hadoop —
> `t2_sec` bao gồm K8s scheduling overhead (~90s) không có ở Hadoop.

---

## 5. CÁC VẤN ĐỀ CẦN FIX TRƯỚC KHI CHẠY BENCHMARK

### 5.1 Khởi động lại workers (URGENT)

```bash
# Kiểm tra trạng thái YARN nodes
yarn node -list -all

# Nếu worker1 (100.125.9.37) và worker2 (100.113.217.104) không active:
# SSH vào từng worker và restart NodeManager
ssh hadoop@100.125.9.37 "sudo systemctl restart hadoop-nodemanager"
ssh hadoop@100.113.217.104 "sudo systemctl restart hadoop-nodemanager"

# Kiểm tra lại
yarn node -list
# Phải thấy đủ 3 nodes ở trạng thái RUNNING
```

### 5.2 Fix CSV header bug

```python
# Trong mapper hoặc InputFormat — bỏ qua dòng đầu tiên (header)
import sys
first = True
for line in sys.stdin:
    if first:
        first = False
        continue
    # xử lý data bình thường...
```

Hoặc nếu dùng Spark trên YARN:
```python
df = spark.read.csv(path, header=True, inferSchema=True)
# header=True tự động bỏ dòng đầu
```

### 5.3 Fix dataset — phải có đúng 100 symbols

```bash
# Kiểm tra số symbols trong klines CSV
hdfs dfs -cat /data/benchmark/1GB/klines_1m.csv | \
  awk -F',' 'NR>1{print $1}' | sort -u | wc -l
# Phải ra 100

# Kiểm tra ticker
hdfs dfs -cat /data/benchmark/1GB/ticker_24h.csv | \
  awk -F',' 'NR>1{print $1}' | sort -u | wc -l
# Phải ra 100
```

Nếu không đủ 100 symbols, cần dùng lại file CSV chuẩn.

### 5.4 Fix mart_top_coins rỗng

Đảm bảo chạy đúng thứ tự:
```
dim_symbols → fact_klines_1m → fact_klines_resample_1d → analysis_top_coins
```

Kiểm tra output của `fact_klines_resample` (1d) trước khi chạy `analysis_top_coins`:
```bash
hdfs dfs -count /output/benchmark/1GB/run1/fact_klines_1d/
# Phải có files, không được 0 bytes
```

---

## 6. SCRIPT MẪU ĐO TIMING (cho Hadoop team)

```python
#!/usr/bin/env python3
"""
hadoop_benchmark.py — Wrapper đo timing cho MapReduce ETL pipeline.

Cách dùng:
  python3 hadoop_benchmark.py --dataset 1GB --runs 5

Environment variables:
  YARN_RM_HOST   : hostname của YARN ResourceManager (default: master)
  HDFS_INPUT_BASE: base path trên HDFS chứa input CSV (default: /data/benchmark)
  PG_CONN        : PostgreSQL connection string (chỉ cần khi --with-pg)
"""

import argparse
import csv
import datetime
import os
import re
import statistics
import subprocess
import sys
import time

YARN_RM_HOST    = os.environ.get("YARN_RM_HOST",    "master")
HDFS_INPUT_BASE = os.environ.get("HDFS_INPUT_BASE", "/data/benchmark")
HDFS_OUTPUT     = os.environ.get("HDFS_OUTPUT",     "/output/benchmark")
RESULTS_DIR     = os.environ.get("RESULTS_DIR",     "./hadoop_results")

DATASET_SIZE_MB = {
    "250MB": 250,  "500MB": 500,
    "1GB":  1024,  "2GB":  2048,
    "6GB":  6144,  "8GB":  8192,
    "10GB": 10240, "12GB": 12288,
}

CSV_COLS = [
    "framework", "dataset_size_mb", "run_number", "timestamp_iso",
    "t_upload_sec", "t_compute_sec", "t_total_sec", "t_pg_write_sec",
    "status", "notes",
]


def run_cmd(cmd: list) -> tuple:
    """Chạy lệnh shell, trả về (stdout+stderr, returncode)."""
    result = subprocess.run(cmd, capture_output=True, text=True)
    return result.stdout + result.stderr, result.returncode


def upload_to_hdfs(local_path: str, hdfs_path: str) -> float:
    """Upload local → HDFS, trả về số giây (T_upload)."""
    run_cmd(["hdfs", "dfs", "-rm", "-r", "-f", hdfs_path])
    t0 = time.time()
    out, rc = run_cmd(["hdfs", "dfs", "-put", local_path, hdfs_path])
    elapsed = time.time() - t0
    if rc != 0:
        raise RuntimeError(f"hdfs put failed:\n{out}")
    print(f"  [upload] {local_path} → {hdfs_path} in {elapsed:.1f}s")
    return elapsed


def get_yarn_app_id(log_output: str) -> str:
    """Parse application ID từ yarn/hadoop output."""
    m = re.search(r"(application_\d+_\d+)", log_output)
    if not m:
        raise ValueError(f"Không tìm thấy application ID:\n{log_output[:300]}")
    return m.group(1)


def get_yarn_elapsed(app_id: str) -> tuple:
    """
    Lấy elapsed time và final state từ YARN.
    Thử REST API trước, fallback về CLI.
    Trả về (elapsed_sec, final_state_str).
    """
    # Thử REST API
    try:
        import urllib.request, json
        url = f"http://{YARN_RM_HOST}:8088/ws/v1/cluster/apps/{app_id}"
        with urllib.request.urlopen(url, timeout=10) as r:
            app = json.loads(r.read())["app"]
        elapsed = (app["finishedTime"] - app["startedTime"]) / 1000.0
        return elapsed, app.get("finalStatus", "UNKNOWN").upper()
    except Exception:
        pass

    # Fallback về CLI
    out, _ = run_cmd(["yarn", "application", "-status", app_id])
    start_ms = finish_ms = None
    final_state = "UNKNOWN"
    for line in out.splitlines():
        m = re.search(r"Start-Time\s*:\s*(\d+)", line)
        if m:
            start_ms = int(m.group(1))
        m = re.search(r"Finish-Time\s*:\s*(\d+)", line)
        if m:
            finish_ms = int(m.group(1))
        m = re.search(r"Final-State\s*:\s*(\w+)", line)
        if m:
            final_state = m.group(1).upper()
    if start_ms and finish_ms:
        return (finish_ms - start_ms) / 1000.0, final_state
    raise ValueError(f"Không parse được YARN timing từ:\n{out[:300]}")


def run_mr_job(jar: str, main_class: str, hdfs_input: str,
               hdfs_output: str, extra_args: list = None) -> tuple:
    """
    Submit 1 MapReduce job, đo YARN time.
    Trả về (elapsed_sec, succeeded: bool, notes: str).

    AI AGENT: Sửa lại cmd này cho phù hợp với cách submit job thực tế
    (có thể là yarn jar, spark-submit on YARN, hay python streaming).
    """
    run_cmd(["hdfs", "dfs", "-rm", "-r", "-f", hdfs_output])
    cmd = ["hadoop", "jar", jar, main_class,
           "-input", hdfs_input, "-output", hdfs_output]
    if extra_args:
        cmd.extend(extra_args)

    t0 = time.time()
    out, rc = run_cmd(cmd)
    wall = time.time() - t0

    try:
        app_id  = get_yarn_app_id(out)
        elapsed, state = get_yarn_elapsed(app_id)
        succeeded = (state == "SUCCEEDED")
        notes = "" if succeeded else f"YARN state={state}"
    except Exception as e:
        elapsed   = wall   # fallback wall-clock
        succeeded = (rc == 0)
        notes     = f"timing_parse_error: {e}"

    return elapsed, succeeded, notes


def run_pipeline(dataset: str, run_num: int, hdfs_input: str,
                 hdfs_out_base: str, skip_pg: bool) -> dict:
    """
    Chạy toàn bộ 6-stage pipeline cho 1 run.
    Trả về dict kết quả (t_compute_sec, t_total_sec, status, notes).

    AI AGENT: Điều chỉnh STAGES và đường dẫn JAR/script cho phù hợp.
    """
    STAGES = [
        # (tên, jar, main_class, extra_args)
        # AI AGENT: sửa các giá trị này
        ("dim_symbols",          "/opt/etl/cryptodw.jar", "DimSymbolsJob",         []),
        ("fact_klines_1m",       "/opt/etl/cryptodw.jar", "FactKlinesJob",         ["--timeframe", "1m"]),
        ("fact_klines_resample", "/opt/etl/cryptodw.jar", "FactKlinesResampleJob", ["--timeframes", "5m,15m,30m,1h,4h,1d"]),
        ("mart_trade_metrics",   "/opt/etl/cryptodw.jar", "MartTradeMetricsJob",   []),
        ("fact_ticker_24h",      "/opt/etl/cryptodw.jar", "FactTicker24hJob",      []),
        ("analysis_top_coins",   "/opt/etl/cryptodw.jar", "AnalysisTopCoinsJob",   []),
    ]

    t_wall_start  = time.time()
    stage_elapsed = {}
    all_ok        = True
    first_error   = ""

    for stage_name, jar, main_class, extra in STAGES:
        hdfs_out = f"{hdfs_out_base}/{stage_name}"
        print(f"  [stage] {stage_name} ...", flush=True)
        elapsed, ok, notes = run_mr_job(jar, main_class, hdfs_input, hdfs_out, extra)
        stage_elapsed[stage_name] = elapsed
        status_str = "ok" if ok else "FAILED"
        print(f"  [stage] {stage_name}: {elapsed:.1f}s [{status_str}]")
        if not ok:
            all_ok = False
            first_error = f"{stage_name}: {notes}"
            break

    t_compute = sum(stage_elapsed.values())
    t_total   = time.time() - t_wall_start
    t_pg      = 0.0

    # Ghi PG chỉ khi được yêu cầu (lần cuối dataset lớn nhất)
    if not skip_pg and all_ok:
        print("  [pg] Writing to PostgreSQL ...")
        t_pg0 = time.time()
        # AI AGENT: implement bước ghi PostgreSQL ở đây
        # subprocess.run(["python3", "pg_writer.py", hdfs_out_base], check=True)
        t_pg = time.time() - t_pg0
        print(f"  [pg] T_pg_write = {t_pg:.1f}s")

    # In log format chuẩn để dễ parse
    print(f"\nT_COMPUTE={t_compute:.1f}s")
    print(f"T_PG_WRITE={t_pg:.1f}s")
    print(f"T_TOTAL={t_total:.1f}s")
    print(f"MR_STATUS={'SUCCEEDED' if all_ok else 'FAILED'}")

    return {
        "t_compute_sec":  t_compute,
        "t_total_sec":    t_total,
        "t_pg_write_sec": t_pg,
        "status":         "ok" if all_ok else "error",
        "notes":          first_error,
    }


def save_row(row: dict, results_dir: str):
    os.makedirs(results_dir, exist_ok=True)
    path = os.path.join(results_dir, "hadoop_etl_runs.csv")
    new_file = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CSV_COLS)
        if new_file:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in CSV_COLS})
    print(f"  [csv] → {path}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dataset",     required=True)
    p.add_argument("--runs",        type=int, default=5)
    p.add_argument("--with-pg",     action="store_true",
                   help="Ghi PostgreSQL và đo T_pg_write (chỉ dùng lần cuối dataset lớn nhất)")
    p.add_argument("--local-data",  default="",
                   help="Đường dẫn local CSV để upload lên HDFS (bỏ trống nếu đã có trên HDFS)")
    p.add_argument("--results-dir", default=RESULTS_DIR)
    args = p.parse_args()

    size_mb = DATASET_SIZE_MB.get(args.dataset.upper())
    if not size_mb:
        print(f"[error] Dataset '{args.dataset}' không hợp lệ")
        sys.exit(1)

    hdfs_input = f"{HDFS_INPUT_BASE}/{args.dataset}"

    print(f"\n{'='*70}")
    print(f"  Hadoop MapReduce Benchmark — {args.dataset} ({size_mb}MB) × {args.runs} runs")
    print(f"{'='*70}")

    # Upload (1 lần, trước tất cả runs)
    t_upload = 0.0
    if args.local_data:
        t_upload = upload_to_hdfs(args.local_data, hdfs_input)
    else:
        print(f"  [hdfs] Dùng data đã có: {hdfs_input}")

    all_rows = []
    for run_num in range(1, args.runs + 1):
        ts = datetime.datetime.now(datetime.timezone.utc).isoformat()
        skip_pg = not args.with_pg
        print(f"\n[{args.dataset}] Run {run_num}/{args.runs}  {ts}  skip_pg={skip_pg}")

        hdfs_out_base = f"{HDFS_OUTPUT}/{args.dataset}/run{run_num}"
        result = run_pipeline(args.dataset, run_num, hdfs_input, hdfs_out_base, skip_pg)

        row = {
            "framework":       "hadoop_mapreduce",
            "dataset_size_mb": size_mb,
            "run_number":      run_num,
            "timestamp_iso":   ts,
            "t_upload_sec":    f"{t_upload:.2f}",
            "t_compute_sec":   f"{result['t_compute_sec']:.2f}",
            "t_total_sec":     f"{result['t_total_sec']:.2f}",
            "t_pg_write_sec":  f"{result['t_pg_write_sec']:.2f}",
            "status":          result["status"],
            "notes":           result["notes"],
        }
        save_row(row, args.results_dir)
        all_rows.append(row)

    # Summary
    ok_rows = [r for r in all_rows if r["status"] == "ok"]
    if ok_rows:
        times = [float(r["t_compute_sec"]) for r in ok_rows]
        print(f"\n  {args.dataset}: {len(ok_rows)}/5 ok runs")
        print(f"  T_compute avg={statistics.mean(times):.1f}s "
              f"min={min(times):.1f}s max={max(times):.1f}s")


if __name__ == "__main__":
    main()
```

### Cách chạy

```bash
# Cài dependencies
pip3 install requests   # nếu cần REST API

# Set env
export YARN_RM_HOST=master
export HDFS_INPUT_BASE=/data/benchmark

# Benchmark 1GB, 5 runs, không ghi PG (benchmark mode)
python3 hadoop_benchmark.py --dataset 1GB --runs 5

# Lần cuối, dataset lớn nhất (ví dụ 12GB), ghi PG
python3 hadoop_benchmark.py --dataset 12GB --runs 5 --with-pg

# Nếu data chưa có trên HDFS
python3 hadoop_benchmark.py --dataset 1GB --runs 5 --local-data /path/to/1GB/
```

---

## 7. SCRIPT MERGE KẾT QUẢ 2 NHÓM

```python
#!/usr/bin/env python3
"""
merge_results.py — So sánh T_compute Spark vs Hadoop.

Cách dùng:
  python3 merge_results.py etl_runs.csv hadoop_etl_runs.csv
"""
import csv, statistics, sys
from collections import defaultdict

DATASET_MB = {"250MB":250,"500MB":500,"1GB":1024,"2GB":2048,
              "6GB":6144,"8GB":8192,"10GB":10240,"12GB":12288}

def load_spark(path):
    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["status"] != "ok": continue
            t = float(r.get("launcher_sec") or 0)
            if t <= 0: continue
            rows.append(("spark", DATASET_MB.get(r["dataset"],0), t))
    return rows

def load_hadoop(path):
    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["status"] != "ok": continue
            t = float(r.get("t_compute_sec") or 0)
            if t <= 0: continue
            rows.append(("hadoop_mapreduce", int(r["dataset_size_mb"]), t))
    return rows

def summarize(rows):
    g = defaultdict(list)
    for fw, mb, t in rows:
        g[(fw, mb)].append(t)
    return {k: {"avg": statistics.mean(v), "min": min(v), "max": max(v), "n": len(v)}
            for k, v in g.items()}

def print_table(summary):
    sizes = sorted(set(mb for _, mb in summary))
    print(f"\n{'='*72}")
    print(f"  BENCHMARK SO SÁNH — T_compute (giây, trung bình 5 runs)")
    print(f"  Spark = launcher_sec | Hadoop = t_compute_sec (không tính PG write)")
    print(f"{'='*72}")
    print(f"  {'Dataset':>8}  {'Spark avg':>11}  {'Hadoop avg':>11}  {'Ratio':>8}  {'Winner':>8}")
    print(f"{'─'*72}")
    for mb in sizes:
        s = summary.get(("spark", mb))
        h = summary.get(("hadoop_mapreduce", mb))
        s_str = f"{s['avg']:.1f}s (n={s['n']})" if s else "N/A"
        h_str = f"{h['avg']:.1f}s (n={h['n']})" if h else "N/A"
        if s and h:
            ratio = s["avg"] / h["avg"]
            winner = "Spark" if ratio < 1 else "Hadoop"
            ratio_str = f"{ratio:.2f}x"
        else:
            ratio_str, winner = "N/A", "N/A"
        print(f"  {mb:>6}MB  {s_str:>11}  {h_str:>11}  {ratio_str:>8}  {winner:>8}")
    print(f"{'='*72}")
    print("  Ghi chú: ratio < 1.0 → Spark nhanh hơn Hadoop")

if __name__ == "__main__":
    spark_file  = sys.argv[1] if len(sys.argv) > 1 else "etl_runs.csv"
    hadoop_file = sys.argv[2] if len(sys.argv) > 2 else "hadoop_etl_runs.csv"
    rows = load_spark(spark_file) + load_hadoop(hadoop_file)
    print_table(summarize(rows))
```

---

## 8. CHECKLIST TRƯỚC KHI GỬI KẾT QUẢ

```
[ ] Đủ 3 worker nodes RUNNING trong YARN (kiểm tra: yarn node -list)
[ ] Dataset có đúng 100 symbols (kiểm tra: wc -u trên symbols column)
[ ] Không có header row nào bị đọc thành data
[ ] mart_top_coins có data (không rỗng)
[ ] Mỗi dataset có ≥ 3 runs với status = "ok"
[ ] t_compute_sec đo YARN time, không tính PostgreSQL write
[ ] File hadoop_etl_runs.csv đúng schema (8 cột)
[ ] Gửi file hadoop_etl_runs.csv cho nhóm Spark để merge
```

---

*File này được tạo tự động ngày 2026-04-27 từ implementation của nhóm Spark/K8s.*
*Mọi thắc mắc về pipeline Spark: xem `run_all.py` và `run_etl.py` trong repo nhóm Spark.*
