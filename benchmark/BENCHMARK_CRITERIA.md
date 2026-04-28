# Tiêu chí đo thời gian Benchmark — So sánh Spark/K3s vs Hadoop MapReduce

> Tài liệu này mô tả chính xác cách đo thời gian để đảm bảo kết quả 2 luồng có thể so sánh công bằng.

---

## 1. Tổng quan 3 mốc thời gian

| Ký hiệu | Tên | Mô tả |
|---------|-----|-------|
| **T1** | Storage Ingestion Time | Thời gian nạp dữ liệu CSV vào storage layer |
| **T2** | ETL Processing Time | Thời gian xử lý dữ liệu từ storage → output cuối cùng |
| **T3** | Total Pipeline Time | T3 = T1 + T2 |

---

## 2. Định nghĩa chính xác từng mốc

### T1 — Storage Ingestion Time

**Luồng Spark/K3s (MinIO):**
- `START`: Ngay trước lệnh upload file đầu tiên lên MinIO
- `END`: Sau khi xác nhận file cuối cùng đã flush lên MinIO (HEAD request trên file cuối)
- **Không tính**: thời gian đọc file từ disk local, thời gian chuẩn bị

**Luồng Hadoop (HDFS):**
- `START`: Ngay trước lệnh `hdfs dfs -put` (hoặc API tương đương) file đầu tiên
- `END`: Sau khi toàn bộ files đã được confirm trên HDFS
- **Không tính**: thời gian đọc file từ disk local, thời gian chuẩn bị

---

### T2 — ETL Processing Time

**Luồng Spark/K3s:**
- `START`: Ngay trước lệnh `spark-submit`
- `END`: Ngay sau khi `spark-submit` trả về exit code 0 (toàn bộ 6 stages hoàn thành, data đã ghi vào PostgreSQL)
- **Bao gồm**: thời gian khởi động driver/executor pods, đọc CSV từ MinIO, xử lý 6 stages, ghi JDBC vào PostgreSQL

**Luồng Hadoop:**
- `START`: Ngay trước khi submit MapReduce job đầu tiên
- `END`: Sau khi **tất cả** MapReduce jobs hoàn thành và output đã ghi xong
- **Bao gồm**: thời gian khởi động YARN containers, đọc HDFS, Map/Shuffle/Reduce, ghi output
- **Lưu ý**: Nếu có nhiều MapReduce jobs chạy tuần tự, tính từ thời điểm submit job đầu đến khi job cuối hoàn thành

---

### T3 — Total Pipeline Time

```
T3 = T1 + T2
```

Đây là con số **chính** để so sánh hiệu năng tổng thể 2 kiến trúc.

---

## 3. Phương pháp đo (bắt buộc giống nhau)

```
Mỗi dataset size : chạy 5 lần (runs)
Trước mỗi run   : xóa sạch storage + reset toàn bộ output/database
Sau run 1-4     : xóa dữ liệu trên storage (chuẩn bị cho run tiếp theo)
Sau run 5       : giữ lại dữ liệu (không xóa)
Kết quả báo cáo : avg, min, max, std_dev của T1 / T2 / T3
```

### Lý do chạy 5 lần:
- Loại bỏ nhiễu do cold start (JVM warmup, network burst)
- Tính được độ lệch chuẩn (std_dev) — thể hiện độ ổn định của hệ thống
- Kết quả trung bình (avg) đáng tin cậy hơn cho báo cáo khoa học

---

## 4. Dataset sizes (giống nhau cho cả 2 luồng)

| Dataset | Dung lượng gần đúng | Nội dung |
|---------|---------------------|---------|
| 100MB   | ~105 MB             | klines 1m, trades, ticker — 100 symbols |
| 250MB   | ~250 MB             | — |
| 500MB   | ~500 MB             | — |
| 1GB     | ~1 GB               | — |
| 2GB     | ~2 GB               | — |

> **Quan trọng**: Cùng bộ file CSV input cho cả 2 luồng.  
> Chỉ khác nhau ở storage layer (MinIO vs HDFS) và processing engine (Spark vs MapReduce).

---

## 5. Định nghĩa "hoàn thành" (completion criteria)

T2 chỉ được tính là kết thúc khi **toàn bộ output cuối cùng đã được ghi xong**.

| Output | Luồng Spark/K3s (PostgreSQL) | Luồng Hadoop |
|--------|------------------------------|--------------|
| Danh sách symbols | ~100 rows trong `dim_symbols` | Output tương đương |
| Dữ liệu klines 1m | Rows tương ứng dataset trong `fact_klines` | Output tương đương |
| Ticker snapshots | ~100 rows trong `fact_ticker_24h_snapshots` | Output tương đương |
| Trade metrics | 1 row/symbol trong `mart_trade_metrics` | Output tương đương |
| Top coins | Top-N rows trong `mart_top_coins` | Output tương đương |

---

## 6. Cách đo thời gian (kỹ thuật)

Sử dụng **wall-clock time** (thời gian thực tế), không dùng CPU time:

**Python:**
```python
import time
t_start = time.monotonic()
# ... thực hiện công việc ...
elapsed = time.monotonic() - t_start
```

**Bash/Shell:**
```bash
START=$(date +%s%N)
# ... thực hiện công việc ...
END=$(date +%s%N)
ELAPSED=$(( (END - START) / 1000000 ))  # milliseconds
```

**Java/Hadoop:**
```java
long startTime = System.currentTimeMillis();
// ... thực hiện công việc ...
long elapsed = System.currentTimeMillis() - startTime;
```

---

## 7. Format log CSV

Mỗi run ghi 1 dòng vào file CSV theo format:

```
dataset,run_number,timestamp_iso,t1_sec,t2_sec,t3_sec,status,notes
100MB,1,2026-04-25T08:00:00+07:00,45.2,312.5,357.7,ok,""
100MB,2,2026-04-25T08:10:00+07:00,43.8,298.1,341.9,ok,""
100MB,3,2026-04-25T08:20:00+07:00,44.1,305.3,349.4,ok,""
100MB,4,2026-04-25T08:30:00+07:00,46.0,310.2,356.2,ok,""
100MB,5,2026-04-25T08:40:00+07:00,44.5,301.8,346.3,ok,""
```

### Mô tả các cột:

| Cột | Kiểu | Mô tả |
|-----|------|-------|
| `dataset` | string | Tên dataset: `100MB`, `250MB`, `500MB`, `1GB`, `2GB` |
| `run_number` | int | Số thứ tự run: 1-5 |
| `timestamp_iso` | ISO 8601 | Thời điểm bắt đầu run (có timezone) |
| `t1_sec` | float | Thời gian upload/ingest vào storage (giây, 3 chữ số thập phân) |
| `t2_sec` | float | Thời gian ETL processing (giây, 3 chữ số thập phân) |
| `t3_sec` | float | T1 + T2 (giây, 3 chữ số thập phân) |
| `status` | string | `ok` hoặc `error` |
| `notes` | string | Ghi chú nếu có lỗi, để trống nếu ok |

---

## 8. Bảng tổng hợp kết quả (summary)

Sau khi chạy xong 5 runs mỗi dataset, tổng hợp theo format:

```
dataset,runs_ok,avg_t1_sec,avg_t2_sec,avg_t3_sec,std_t1,std_t2,std_t3,throughput_mb_s
100MB,5,44.7,305.6,350.3,0.82,5.21,5.44,0.29
```

---

## 9. Điều kiện môi trường cần ghi nhận

Để bài báo có giá trị, cả 2 team cần ghi lại:

| Thông tin | Luồng Spark/K3s | Luồng Hadoop |
|-----------|-----------------|--------------|
| Số nodes | 4 (1 control + 3 worker) | Ghi lại |
| RAM/CPU mỗi node | control: 8.7GB/5c; worker: 4GB/2c | Ghi lại |
| Phiên bản engine | Spark 3.5.4 / K3s | Hadoop version |
| Storage | MinIO distributed 3 nodes | HDFS replication factor |
| Database output | PostgreSQL 16 | Ghi lại |
| Mạng | Tailscale VPN (direct P2P) | Ghi lại |

---

*Tài liệu này được tạo cho mục đích nghiên cứu khoa học — So sánh kiến trúc Spark/K3s Cloud-Native và Hadoop MapReduce.*
