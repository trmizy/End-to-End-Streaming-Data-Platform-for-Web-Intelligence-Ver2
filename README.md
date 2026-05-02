# Combined Documentation

This file merges all Markdown docs from the repository root and mapreduce_full_parity_java. Duplicate files with identical content were skipped.

---

## ai_fitness_system_design.md

# Kiến Trúc Hệ Thống AI Fitness Assistant Chịu Tải Cao (High Concurrency) trên AWS

Tài liệu này lưu trữ ý tưởng thiết kế kiến trúc hệ thống cho ứng dụng Web Gym tích hợp LLM hỗ trợ phân tích dữ liệu cá nhân (RAG), đáp ứng khả năng chịu tải hàng trăm ngàn Request cùng lúc.

## 1. Bài toán (The Problem)
- **Input:** User gửi câu hỏi.
- **Xử lý:** Backend -> Lấy Data từ Database của User -> Tìm kiếm/Phân tích (Vector Search/RAG) -> Gửi Context + Prompt cho LLM dùng chung trên AWS -> Trả kết quả cho User.
- **Thách thức:** Nếu 100,000 user gửi câu hỏi cùng lúc, hệ thống sẽ sập do nghẽn cổ chai ở Database (Connection Limit), HTTP Timeout (LLM phản hồi chậm), và LLM Rate Limit/OOM.

## 2. Giải pháp Kiến trúc (The Solution Architecture)

### 2.1. Giải quyết Nghẽn Database (Caching Layer)
- **Công nghệ:** AWS ElastiCache (Redis).
- **Cơ chế:** Khi user đăng nhập, toàn bộ thông tin thể trạng (Cân nặng, chiều cao, lịch sử tập) được nạp lên RAM của Redis.
- **Lợi ích:** AI Worker đọc dữ liệu từ Redis chỉ mất 1ms, tránh việc mở hàng chục ngàn kết nối vào Database chính (PostgreSQL/MySQL), bảo vệ DB khỏi việc sập do cạn kiệt Connection Pool.

### 2.2. Giải quyết Nghẽn Kết nối (Asynchronous & Message Queue)
- **Công nghệ:** AWS SQS (hoặc Kafka) + WebSocket / Server-Sent Events (SSE).
- **Cơ chế:** 
  - Thay vì giữ kết nối HTTP chờ LLM phản hồi (gây treo máy chủ), Backend nhận câu hỏi -> Bỏ vào SQS -> Báo "Đã nhận" và đóng kết nối HTTP.
  - Các máy chủ `AI Worker` sẽ âm thầm nhặt câu hỏi từ SQS ra xử lý.
  - Khi LLM trả lời, kết quả được đẩy trực tiếp về giao diện User thông qua WebSocket dưới dạng Streaming (gõ từng chữ).

### 2.3. Giải quyết Nghẽn LLM & Tối ưu chi phí (Semantic Cache & Auto-Scaling)
- **Semantic Cache (Bộ nhớ đệm ngữ nghĩa):** Sử dụng Vector Database (như Pinecone hoặc pgvector). Nếu câu hỏi của user có ý nghĩa tương tự với một câu hỏi đã từng được trả lời trước đó (vd: "Ăn gì cho đỡ mỏi cơ"), hệ thống lôi ngay câu trả lời cũ ra trả về trong 0.1s mà không cần gọi tốn tiền lên LLM. (Tiết kiệm 20-30% lượng Request).
- **Auto-Scaling:** Thiết lập AWS Auto Scaling Group cho đội `AI Worker`. Khi hàng đợi SQS dồn ứ > 1000 tin nhắn, AWS tự bật thêm máy chủ Worker. Khi rảnh rỗi, tự tắt đi để tiết kiệm chi phí.

## 3. Luồng đi của dữ liệu (User Flow)
1. User nhập câu hỏi -> Giao diện web gửi qua **WebSocket** tới API Gateway.
2. API Gateway quăng câu hỏi vào **Hàng đợi AWS SQS**.
3. **AI Worker** nhặt câu hỏi từ SQS.
4. AI Worker chộp lấy hồ sơ sức khỏe của user từ **Redis**.
5. AI Worker kiểm tra **Semantic Cache** xem có câu trả lời sẵn không.
6. Nếu không có, AI Worker gộp (Câu hỏi + Hồ sơ User + Dữ liệu RAG) gửi lên **LLM (AWS Bedrock / EC2 Hosted)**.
7. Trả kết quả chữ-chữ (Streaming) về cho User qua **WebSocket**.

---
*Ghi chú: Đây là kiến trúc tiêu chuẩn (Enterprise-grade) đang được áp dụng bởi các hệ thống GenAI lớn như ChatGPT, Perplexity để xử lý lượng tải khổng lồ mà không bị crash hệ thống.*

---

## BENCHMARK_CRITERIA (1).md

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

---

## CHANGES.md

# Tối ưu hóa Hadoop MapReduce Pipeline — Ver2PipelineRunner

## Bối cảnh

Pipeline chạy trên 4 VMs (1 master + 3 workers, mạng 50–150 Mbps).  
Dataset: ~4 GB dữ liệu OHLCV klines + trades + ticker từ Binance.  
Vấn đề ban đầu: Spark mất ~9 phút, Hadoop mất hàng chục giờ trên cùng dataset.

---

## Vòng 1 — Bottleneck cấu trúc (root cause)

### Bottleneck 1: PassthroughFirstReducer — shuffle thừa cho ETL 1-to-1

**Nguyên nhân:** Ba job `fact_klines`, `fact_trades`, `ticker_24h` dùng `PassthroughFirstReducer` — mỗi record đi qua toàn bộ shuffle (sort + network transfer) dù không cần aggregation nào. Với 4 GB, đây là nguyên nhân chính khiến Hadoop chậm hơn Spark hàng chục lần.

**Fix:** Đổi cả 3 job sang **map-only** (`setNumReduceTasks(0)`). Không còn shuffle, không còn network transfer.

```java
// Trước
job.setReducerClass(PassthroughFirstReducer.class);
// Sau
job.setNumReduceTasks(0); // map-only: no shuffle needed for 1-to-1 ETL
```

### Bottleneck 2: Double IO trong ResampleMapper

**Nguyên nhân:** `ResampleMapper` đọc output của `fact_klines` trên HDFS (thay vì đọc raw CSV trực tiếp). Tức là pipeline: đọc raw → ghi fact_klines → đọc lại fact_klines → resample. Tốn thêm một lần read/write 4 GB qua HDFS.

**Fix:** `ResampleMapper` đọc raw klines CSV trực tiếp (cùng nguồn với `KlinesMapper`), lọc chỉ file `_1m` qua `inferIntervalFromPath`. Không còn đọc HDFS intermediate.

```java
// ResampleMapper — chỉ xử lý file 1m
String file = ((FileSplit) context.getInputSplit()).getPath().toString();
if (!"1m".equals(inferIntervalFromPath(file))) return;
List<String> c = parseCsvLine(line); // đọc thẳng raw CSV
```

### Bottleneck 3: Data explosion ×6 trong shuffle của ResampleMapper (không có Combiner)

**Nguyên nhân:** Mỗi 1m candle được emit ra 6 lần (cho 6 target intervals: 5m/15m/30m/1h/4h/1d). Không có Combiner → toàn bộ 6× data đi qua network. Với 4 GB raw, shuffle lên đến ~24 GB.

**Fix:** Thêm `ResampleCombiner` — pre-aggregates OHLCV (max high, min low, sum vol/quote/trades, first open, last close) ngay trên mapper node trước khi shuffle. Giảm 30–60% lượng data qua network.

```java
job.setCombinerClass(ResampleCombiner.class);
```

### Bottleneck 4: Single reducer trong TopCoins (choke point)

**Nguyên nhân:** `setNumReduceTasks(1)` → tất cả data dồn vào 1 reducer, gây memory pressure, GC, và không tận dụng được 3 worker nodes.

**Fix:** Phân phối sang 3 reducers.

```java
// Trước
job.setNumReduceTasks(1);
// Sau
job.setNumReduceTasks(conf.getInt("mapreduce.job.reduces", 3));
```

### Bottleneck 5: Speculative execution trên VM cluster

**Nguyên nhân:** Hadoop mặc định bật speculative execution — khi phát hiện task "chậm", nó spawn thêm task trùng lặp. Trên VM cluster tài nguyên hạn chế, điều này gây tranh giành CPU/RAM và làm mọi thứ chậm hơn.

**Fix:** Tắt cho tất cả jobs.

```java
job.getConfiguration().setBoolean("mapreduce.map.speculative", false);
job.getConfiguration().setBoolean("mapreduce.reduce.speculative", false);
```

### Bottleneck 6: Jobs chạy tuần tự thay vì song song

**Nguyên nhân:** `fact_klines`, `resample`, `fact_trades`, `ticker_24h` hoàn toàn độc lập (mỗi job đọc nguồn riêng). Chạy tuần tự lãng phí wall-clock time.

**Fix:** Submit 4 jobs cùng lúc qua `ExecutorService`, chỉ `top_coins` (phụ thuộc output của resample) chạy sau.

```java
ExecutorService pool = Executors.newFixedThreadPool(4);
Future<Long> fKlines = pool.submit(() -> runFactKlinesMR(...));
Future<Long> fResamp = pool.submit(() -> runResampleMR(...));
Future<Long> fTrades = pool.submit(() -> runFactTradesMR(...));
Future<Long> fTicker = pool.submit(() -> runTickerMR(...));
mrMs += fKlines.get() + fResamp.get() + fTrades.get() + fTicker.get();
pool.shutdown();
mrMs += runTopCoinsMR(...); // chạy sau khi resample xong
```

### Fix đi kèm: Unified output format

Để `loadFactKlines` và `TopCoinsMapper` đọc cả `fact_klines` lẫn `resample_klines` bằng cùng một parser:

```
key:   SYMBOL\tinterval\topenTime
value: closeTime|open|high|low|close|vol|quote|trades|taker
```

Đồng thời fix `ResampleReducer` output format (trước đó flat tab-separated → loader bị silent skip) và cập nhật `TopCoinsMapper` để parse unified format.

### Shuffle buffer tuning

```java
job.getConfiguration().setInt("mapreduce.task.io.sort.mb", 256);
job.getConfiguration().setFloat("mapreduce.map.sort.spill.percent", 0.90f);
```

---

## Vòng 2 — Bottleneck serialization & GC

### Bottleneck 7: Text object allocation trong hot loop

**Nguyên nhân:** Mỗi lần gọi `context.write(new Text(key), new Text(value))` tạo 2 Text objects mới. `ResampleMapper` gọi 6 lần/record → với 100M+ candles, tạo >600 triệu Text objects, gây GC pressure liên tục.

**Fix:** Khai báo `Text` là instance field, tái sử dụng bằng `.set()`.

```java
// Trước — tạo mới mỗi lần
context.write(new Text(outKey), new Text(outVal));

// Sau — tái sử dụng object
public static class KlinesMapper extends Mapper<LongWritable, Text, Text, Text> {
    private final Text keyOut = new Text();
    private final Text valOut = new Text();
    // ...
    keyOut.set(symbol + "\t" + interval + "\t" + openTime);
    valOut.set(closeTime + "|" + open + "|" + ...);
    context.write(keyOut, valOut);
}
```

Áp dụng cho: `KlinesMapper`, `TradesMapper`, `TickerMapper`, `TopCoinsMapper`, `TopCoinsReducer`, `ResampleMapper`, `ResampleCombiner`, `ResampleReducer`.

### Bottleneck 8: String key trong shuffle sort — O(n log n) String comparisons

**Nguyên nhân:** Key của `ResampleMapper` là `symbol|interval|bucket` dạng String. Trong shuffle sort phase (O(n log n) comparisons), Java String comparison chậm hơn primitive comparison vì: tạo String mới mỗi record, serialize String, compare UTF-16 từng char, GC liên tục.

**Fix:** Thêm `KlineKey implements WritableComparable<KlineKey>` — encode key thành binary: `symbol` (UTF-8 bytes), `intervalCode` (1 byte), `bucket` (long 8 bytes).

```java
public static class KlineKey implements WritableComparable<KlineKey> {
    public String symbol = "";
    public byte   intervalCode; // 1=5m, 2=15m, 3=30m, 4=1h, 5=4h, 6=1d
    public long   bucket;       // timestamp ms

    @Override
    public void write(DataOutput out) throws IOException {
        Text.writeString(out, symbol);
        out.writeByte(intervalCode);
        out.writeLong(bucket);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        symbol = Text.readString(in);
        intervalCode = in.readByte();
        bucket = in.readLong();
    }

    @Override
    public int compareTo(KlineKey o) {
        int cmp = this.symbol.compareTo(o.symbol);
        if (cmp != 0) return cmp;
        cmp = Byte.compare(this.intervalCode, o.intervalCode);
        if (cmp != 0) return cmp;
        return Long.compare(this.bucket, o.bucket);
    }
}
```

`ResampleMapper`, `ResampleCombiner`, `ResampleReducer` đều cập nhật type signature để dùng `KlineKey`. `ResampleReducer` không cần parse key String nữa — đọc trực tiếp `key.symbol`, `key.intervalCode`, `key.bucket`.

```java
// Trước
String[] k = key.toString().split("\\|");
String symbol = k[0]; String interval = k[1]; long bucketOpen = longVal(k[2]);

// Sau — zero allocation, zero parsing
keyOut.set(key.symbol + "\t" + decodeInterval(key.intervalCode) + "\t" + key.bucket);
```

---

## Tóm tắt các thay đổi

| # | Fix | Class/Method | Loại bottleneck |
|---|-----|-------------|----------------|
| 1 | Map-only ETL (no shuffle) | `runFactKlinesMR`, `runFactTradesMR`, `runTickerMR` | Network shuffle thừa |
| 2 | ResampleMapper đọc raw CSV | `ResampleMapper` | Double IO |
| 3 | ResampleCombiner | `ResampleCombiner` (class mới) | Data explosion ×6 |
| 4 | TopCoins: 3 reducers thay 1 | `runTopCoinsMR` | Single reducer choke |
| 5 | Tắt speculative execution | Tất cả jobs | Resource contention trên VM |
| 6 | Parallel job submission | `main()` + ExecutorService | Wall-clock time tuần tự |
| 7 | Unified output format | `ResampleReducer`, `TopCoinsMapper` | Bug silent data loss |
| 8 | Shuffle buffer tuning | `runResampleMR` | Disk spill |
| 9 | Text object reuse (`.set()`) | Tất cả Mapper/Reducer | GC pressure |
| 10 | KlineKey WritableComparable | `ResampleMapper/Combiner/Reducer` | String sort overhead |

---

## Compile

```bash
# Trên master VM
cd /home/hadoop/mapreduce

javac -cp $(hadoop classpath) -d out/ Ver2PipelineRunner.java

jar -cvf pipeline-ver2.jar -C out/ .
```

## Chạy

```bash
# MR only (không ghi DB)
hadoop jar pipeline-ver2.jar com.hk2.crypto.ver2.Ver2PipelineRunner --no-pg

# Full pipeline (MR + ghi PostgreSQL)
hadoop jar pipeline-ver2.jar com.hk2.crypto.ver2.Ver2PipelineRunner

# Chỉ ghi DB từ HDFS output đã có
hadoop jar pipeline-ver2.jar com.hk2.crypto.ver2.Ver2PipelineRunner --pg-only
```

## Biến môi trường

| Biến | Mặc định | Mô tả |
|------|----------|-------|
| `HDFS_KLINES_BASE` | `/data/klines` | Thư mục raw klines CSV trên HDFS |
| `HDFS_TRADES_BASE` | `/data/trades` | Thư mục raw trades CSV |
| `HDFS_TICKER_BASE` | `/data/ticker_24h` | Thư mục raw ticker CSV |
| `HDFS_OUTPUT` | `/data/output_java` | Thư mục output MR |
| `SKIP_PG` | `false` | Set `true` để skip ghi DB |
| `PGHOST` / `PGPORT` / `PGDATABASE` / `PGUSER` / `PGPASSWORD` | localhost/5432/crypto_dw/... | Kết nối PostgreSQL |

## Tăng số reducers (nếu dataset lớn hơn)

```bash
hadoop jar pipeline-ver2.jar com.hk2.crypto.ver2.Ver2PipelineRunner \
  -D mapreduce.job.reduces=6
```

---

## PHAN_HOI_DONG_BO_TIEU_CHI.md

# Phản hồi kết quả benchmark — Đồng bộ tiêu chí so sánh

Chào team,

Mình đã xem qua kết quả bên bạn gửi (`hadoop_100mb_result.sql`, `mart_trade_metrics_hadoop.csv`, `mart_top_coins_hadoop.csv`). Schema và cấu trúc bảng tương thích tốt, tuy nhiên có một số điểm cần đồng bộ lại để kết quả 2 bên có thể so sánh công bằng trong bài báo:

---

## 1. Thiếu dữ liệu thời gian (quan trọng nhất)

Bên mình chưa nhận được log T1/T2/T3 từ bên bạn. Đây là số liệu cốt lõi của bài báo. Bạn vui lòng đo và gửi lại theo format sau:

```
dataset, run_number, timestamp_iso, t1_sec, t2_sec, t3_sec, status, notes
100MB, 1, 2026-04-25T08:00:00+07:00, ..., ..., ..., ok, ""
100MB, 2, ...
...
100MB, 5, ...
```

Trong đó:
- **T1** = thời gian từ lúc bắt đầu `hdfs dfs -put` đến khi confirm xong toàn bộ files trên HDFS
- **T2** = thời gian từ lúc submit MapReduce job đầu tiên đến khi **toàn bộ output đã ghi xong**
- **T3** = T1 + T2
- Chạy **5 lần**, truncate/reset toàn bộ output trước mỗi lần chạy

Chi tiết cách đo xem thêm trong file `BENCHMARK_CRITERIA.md` đính kèm.

---

## 2. Số lượng symbols không khớp

| | Spark/K3s (bên mình) | Hadoop (bên bạn) |
|--|----------------------|------------------|
| Số symbols | 100 | 25 |

Để so sánh công bằng, cả 2 bên cần chạy trên **cùng bộ file CSV 100MB** (18 files, 100 symbols).  
Bạn xác nhận lại bộ dữ liệu đầu vào đang dùng có phải cùng file không?

---

## 3. `mart_top_coins` trống

File `mart_top_coins_hadoop.csv` bên bạn gửi không có dữ liệu. Bảng này là output của stage phân tích cuối cùng (top N coins theo volume/signal). Bên mình có output đầy đủ cho bảng này.

Nếu bên bạn chưa implement stage này thì cần ghi rõ trong bài báo là pipeline Hadoop xử lý đến stage nào để tránh so sánh không công bằng.

---

## 4. Một dòng rác trong `dim_symbols`

Trong file kết quả bên bạn có dòng sau:

```sql
INSERT INTO public.dim_symbols VALUES (546, 'SYMBOLS', 'SYMBOLS', '', ...);
```

Đây là **header của file CSV bị đọc nhầm thành data**. Bạn kiểm tra lại bước đọc file đầu vào — không ảnh hưởng lớn đến so sánh nhưng nên fix để kết quả sạch hơn.

---

## Tóm tắt những gì cần bổ sung

| Hạng mục | Trạng thái | Yêu cầu |
|----------|-----------|---------|
| Log T1/T2/T3 (5 runs) | ❌ Chưa có | **Cần gửi gấp** |
| Dataset 100 symbols | ⚠️ Chỉ có 25 | Xác nhận lại input |
| `mart_top_coins` | ❌ Trống | Chạy lại hoặc ghi rõ chưa implement |
| Dòng rác `SYMBOLS` | ⚠️ Có | Fix và chạy lại |

---

Mình đính kèm file `BENCHMARK_CRITERIA.md` mô tả chi tiết cách đo thời gian và format log để 2 bên thống nhất.  
Bạn gửi lại kết quả khi có nhé. Cảm ơn!

---

## README_hadoop_4_laptops_ubuntu.md

# README - Cấu hình Hadoop Cluster 4 Nodes (1 Master + 3 Worker) trên Ubuntu

Tài liệu này hướng dẫn chi tiết toàn bộ quy trình thiết lập cụm Hadoop phân tán trên 4 máy ảo Ubuntu, kết nối mạng xuyên suốt qua VPN Tailscale. Hướng dẫn này được xây dựng dựa trên phương pháp **"Nuke & Pave" (Xóa sạch & Cài đặt tự động từ Master)**, đảm bảo đồng bộ 100% không lo lỗi đường dẫn hay xung đột hệ thống.

## 1. Mục tiêu & Kiến trúc
- **Mạng**: Sử dụng Tailscale IP (`100.x.x.x`) để bỏ qua rào cản NAT/Port Forwarding của VirtualBox.
- **Tài khoản**: Thống nhất sử dụng user `osboxes` trên mọi máy.
- **Java**: `openjdk-11-jdk` (`/usr/lib/jvm/java-11-openjdk-amd64`).
- **Hadoop**: Phiên bản `3.3.6`, cài tại `/home/osboxes/hadoop`.
- **Vai trò**:
  - `master`: NameNode, SecondaryNameNode, ResourceManager.
  - `worker1, worker2, worker3`: DataNode, NodeManager.

## 2. Giai đoạn 1: Thiết lập cơ bản (Làm trên Master)
*Tất cả các lệnh cài đặt từ bây giờ sẽ ưu tiên gõ trên Master để Master tự động phân phát xuống Worker.*

### 2.1. Chuẩn bị mạng Tailscale
Trên mỗi máy (kể cả Master), đảm bảo bạn đã cài đặt và kết nối Tailscale:
```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
tailscale ip -4
```
Ghi lại toàn bộ 4 địa chỉ IP Tailscale của 4 máy.

### 2.2. Khai báo danh bạ (Hosts) và Rèn chìa khóa SSH
Đứng tại **Master**, khai báo IP của tất cả các máy vào `/etc/hosts`:
```bash
sudo nano /etc/hosts
```
Thêm 4 dòng IP Tailscale (Ví dụ):
```text
100.116.75.54   master
100.125.9.37    worker1
100.113.217.104 worker2
100.117.20.61   worker3
```

Rèn chìa khóa tự động đăng nhập từ Master:
```bash
ssh-keygen -t rsa -P "" -f ~/.ssh/id_rsa
cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 0600 ~/.ssh/authorized_keys

ssh-copy-id osboxes@worker1
ssh-copy-id osboxes@worker2
ssh-copy-id osboxes@worker3
```

## 3. Giai đoạn 2: Cấu hình Master Node (Bộ não hệ thống)
Chạy trên **Master** để tải và thiết lập bộ khung Hadoop chuẩn mực.

```bash
# 1. Cài Java & Tải Hadoop
sudo apt update && sudo apt install -y openjdk-11-jdk
cd ~
wget -q --show-progress https://dlcdn.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
tar -xzf hadoop-3.3.6.tar.gz
mv hadoop-3.3.6 hadoop
rm hadoop-3.3.6.tar.gz

# 2. Tạo vùng nhớ
mkdir -p ~/hadoop_tmp ~/hdfs/namenode ~/hdfs/datanode

# 3. Ép biến môi trường
echo 'export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64' >> ~/.bashrc
echo 'export HADOOP_HOME=/home/osboxes/hadoop' >> ~/.bashrc
echo 'export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin' >> ~/.bashrc
source ~/.bashrc

echo "export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64" >> ~/hadoop/etc/hadoop/hadoop-env.sh
```

### 3.1. Ép các file XML cốt lõi
*Các file này nằm ở `~/hadoop/etc/hadoop/`*

**`core-site.xml`**: Khai báo Tướng chỉ huy
```xml
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://master:9000</value>
    </property>
    <property>
        <name>hadoop.tmp.dir</name>
        <value>/home/osboxes/hadoop_tmp</value>
    </property>
</configuration>
```

**`hdfs-site.xml`**: Khai báo vùng nhớ và nhân bản (Replication = 2)
```xml
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>2</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file:///home/osboxes/hdfs/namenode</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file:///home/osboxes/hdfs/datanode</value>
    </property>
</configuration>
```

**`yarn-site.xml`**: Khai báo quản lý tính toán YARN
```xml
<configuration>
    <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
    </property>
    <property>
        <name>yarn.resourcemanager.hostname</name>
        <value>master</value>
    </property>
    <property>
        <name>yarn.nodemanager.env-whitelist</name>
        <value>JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,CLASSPATH_PREPEND_DISTCACHE,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME</value>
    </property>
</configuration>
```

**`mapred-site.xml`**: Khai báo luồng MapReduce
```xml
<configuration>
    <property>
        <name>mapreduce.framework.name</name>
        <value>yarn</value>
    </property>
    <property>
        <name>mapreduce.application.classpath</name>
        <value>$HADOOP_HOME/share/hadoop/mapreduce/*:$HADOOP_HOME/share/hadoop/mapreduce/lib/*</value>
    </property>
</configuration>
```

**`workers`**: Sổ điểm danh nhân sự
```text
worker1
worker2
worker3
```

## 4. Giai đoạn 3: Phân phát quyền lực xuống Workers (Nuke & Pave)
Đừng cài tay trên Worker! Đứng ở Master và chạy khối lệnh dưới đây để mượn Internet của Worker tự tải Hadoop sạch, sau đó bắn cấu hình từ Master sang.

*(Chạy lệnh này cho từng Worker, thay IP hoặc Hostname tương ứng: worker1, worker2, worker3)*

```bash
# 1. Ép Worker tự tải và dọn dẹp môi trường sạch 100%
ssh osboxes@worker1 "
  echo 'osboxes.org' | sudo -S apt update
  echo 'osboxes.org' | sudo -S apt install -y openjdk-11-jdk

  cd ~
  rm -rf hadoop hadoop-3.3.6* /opt/hadoop
  wget -4 -q --show-progress https://dlcdn.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
  tar -xzf hadoop-3.3.6.tar.gz
  mv hadoop-3.3.6 hadoop
  rm hadoop-3.3.6.tar.gz

  mkdir -p ~/hadoop_tmp ~/hdfs/namenode ~/hdfs/datanode

  sed -i '/HADOOP/d' ~/.bashrc
  echo 'export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64' >> ~/.bashrc
  echo 'export HADOOP_HOME=/home/osboxes/hadoop' >> ~/.bashrc
  echo 'export PATH=\$PATH:\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin' >> ~/.bashrc

  echo \"export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64\" >> ~/hadoop/etc/hadoop/hadoop-env.sh
"

# 2. Bắn bộ cấu hình (XML) đã cấu hình chuẩn từ Master sang Worker
scp -q ~/hadoop/etc/hadoop/* osboxes@worker1:~/hadoop/etc/hadoop/
```

*Lặp lại khối lệnh trên cho `worker2` và `worker3`.*

## 5. Khởi động Cụm Phân Tán (Cluster)
Sau khi 3 Worker đã được cài đặt và đồng bộ xong. Từ **Master**, bạn thực hiện Format (CHỈ LÀM 1 LẦN DUY NHẤT LÚC MỚI LẬP CỤM):
```bash
hdfs namenode -format
```

Kích hoạt hệ thống:
```bash
start-dfs.sh
start-yarn.sh
```

Kiểm tra sức mạnh:
```bash
hdfs dfsadmin -report | grep "Live datanodes"
```
Kết quả kỳ vọng: **`Live datanodes (3):`** (Thành công mỹ mãn!)

## 6. Lỗi thường gặp và Cách xử lý
- **Lỗi `Connection refused / Connection timed out` khi khởi động**: 
  - Worker có thể bị sập mạng hoặc đang bị tắt. Kiểm tra `tailscale ping workerX` để xem máy còn sống không. 
  - Máy Master bị mất cấu hình Passwordless SSH.
- **Lỗi `Invalid HADOOP_MAPRED_HOME` hoặc không tìm thấy lệnh `hdfs`**:
  - Do biến môi trường trong `.bashrc` bị ghi đè lung tung do làm thủ công nhiều lần. Hãy áp dụng đúng lệnh "Nuke & Pave" ở Giai đoạn 3 để xóa sạch và tạo lại.
- **Tốc độ SCP quá chậm qua Tailscale**:
  - Thay vì copy nguyên cục phần mềm 700MB qua mạng riêng ảo, hãy ép Worker tự chạy lệnh `wget` tải lại file từ Apache CDN, sau đó chỉ SCP 10KB các file XML.

---
Tài liệu được cập nhật dựa trên thực tế triển khai 1 Master + 3 Worker trên VirtualBox thông qua Tailscale.

---

## README_hadoop_single_node_test.md

# README - Hadoop single node de test nhanh tren Ubuntu

Tai lieu nay huong dan dung 1 may Ubuntu duy nhat de test Hadoop (HDFS + YARN + MapReduce) truoc khi mo rong sang 4 node.

## 1. Muc tieu

- Chay duoc NameNode, DataNode, ResourceManager, NodeManager, JobHistoryServer tren cung 1 may
- Tao duoc thu muc HDFS
- Chay duoc mot job mapreduce mau

## 2. Cau hinh may khuyen nghi

- Ubuntu 20.04 hoac 22.04
- CPU: 2 core tro len
- RAM: 4 GB tro len (khuyen nghi 8 GB de de test)
- Disk trong: 20 GB tro len

## 3. Buoc A - Cai goi nen
    ssh -p 2222 osboxes@10.0.2.15
    sudo apt update
    sudo apt upgrade -y
    sudo apt install -y openjdk-11-jdk ssh rsync curl wget vim net-tools python3 python3-pip

Kiem tra:

    java -version
    python3 --version

## 4. Buoc B - Tao user hadoop

Neu chua co user rieng:

    sudo adduser hadoop
    sudo usermod -aG sudo hadoop
    su - hadoop

Tat ca buoc duoi day nen chay bang user hadoop.

## 5. Buoc C - Cai Hadoop 3.3.6

    wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
    tar -xzf hadoop-3.3.6.tar.gz
    mv hadoop-3.3.6 hadoop

Them vao cuoi ~/.bashrc:

    export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
    export HADOOP_HOME=$HOME/hadoop
    export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
    export HADOOP_MAPRED_HOME=$HADOOP_HOME
    export HADOOP_COMMON_HOME=$HADOOP_HOME
    export HADOOP_HDFS_HOME=$HADOOP_HOME
    export YARN_HOME=$HADOOP_HOME
    export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

Nap lai moi truong:

    source ~/.bashrc

Kiem tra:

    hadoop version

## 6. Buoc D - SSH localhost khong mat khau

Can buoc nay de script start-dfs/start-yarn hoat dong on dinh.

    ssh-keygen -t rsa -b 4096
    cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
    chmod 700 ~/.ssh
    chmod 600 ~/.ssh/authorized_keys

Test:

    ssh localhost

Neu vao duoc localhost ma khong hoi password la dat.

## 7. Buoc E - Cau hinh Hadoop single node

Thu muc:

    $HADOOP_HOME/etc/hadoop

### E1. File workers

Noi dung chi 1 dong:

    localhost

### E2. File hadoop-env.sh

Dam bao co dong:

    export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

### E3. File core-site.xml

    <configuration>
      <property>
        <name>fs.defaultFS</name>
        <value>hdfs://localhost:9000</value>
      </property>
      <property>
        <name>hadoop.tmp.dir</name>
        <value>/home/hadoop/hadoop_tmp</value>
      </property>
    </configuration>

### E4. File hdfs-site.xml

    <configuration>
      <property>
        <name>dfs.replication</name>
        <value>1</value>
      </property>
      <property>
        <name>dfs.namenode.name.dir</name>
        <value>file:///home/hadoop/hdfs/namenode</value>
      </property>
      <property>
        <name>dfs.datanode.data.dir</name>
        <value>file:///home/hadoop/hdfs/datanode</value>
      </property>
    </configuration>

### E5. File mapred-site.xml

Neu chua co:

    cp $HADOOP_HOME/etc/hadoop/mapred-site.xml.template $HADOOP_HOME/etc/hadoop/mapred-site.xml

Noi dung:

    <configuration>
      <property>
        <name>mapreduce.framework.name</name>
        <value>yarn</value>
      </property>
      <property>
        <name>mapreduce.application.classpath</name>
        <value>$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*:$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*</value>
      </property>
      <property>
        <name>mapreduce.jobhistory.address</name>
        <value>localhost:10020</value>
      </property>
      <property>
        <name>mapreduce.jobhistory.webapp.address</name>
        <value>localhost:19888</value>
      </property>
    </configuration>

### E6. File yarn-site.xml

    <configuration>
      <property>
        <name>yarn.resourcemanager.hostname</name>
        <value>localhost</value>
      </property>
      <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
      </property>
    </configuration>

## 8. Buoc F - Tao thu muc local cho HDFS

    mkdir -p ~/hdfs/namenode
    mkdir -p ~/hdfs/datanode
    mkdir -p ~/hadoop_tmp

## 9. Buoc G - Format va khoi dong cluster

Chi format 1 lan cho cluster moi:

    hdfs namenode -format

Start dich vu:

    start-dfs.sh
    start-yarn.sh
    mapred --daemon start historyserver

## 10. Buoc H - Kiem tra dich vu

### H1. jps

Lenh:

    jps

Ky vong co:
- NameNode
- DataNode
- ResourceManager
- NodeManager
- JobHistoryServer

### H2. Web UI

- NameNode: http://localhost:9870
- ResourceManager: http://localhost:8088
- JobHistory: http://localhost:19888

### H3. Kiem tra HDFS

    hdfs dfs -mkdir -p /data/raw/binance
    hdfs dfs -mkdir -p /data/staging/cleaned
    hdfs dfs -mkdir -p /data/processed/aggregated
    hdfs dfs -mkdir -p /data/processed/topn
    hdfs dfs -ls /data

## 11. Buoc I - Chay mapreduce mau de xac nhan

Tao input local:

    mkdir -p ~/mr-test/input
    echo "hello hadoop hello binance" > ~/mr-test/input/sample.txt

Put len HDFS:

    hdfs dfs -mkdir -p /tmp/mr-test/input
    hdfs dfs -put -f ~/mr-test/input/sample.txt /tmp/mr-test/input/

Chay wordcount mau:

    hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.6.jar wordcount /tmp/mr-test/input /tmp/mr-test/output

Xem output:

    hdfs dfs -cat /tmp/mr-test/output/part-r-00000

## 12. Lenh stop cluster

    mapred --daemon stop historyserver
    stop-yarn.sh
    stop-dfs.sh

## 13. Loi thuong gap

### Loi 1: Permission denied (publickey) khi ssh localhost

- Kiem tra lai ~/.ssh/authorized_keys
- Kiem tra chmod 700 ~/.ssh va chmod 600 ~/.ssh/authorized_keys

### Loi 2: NameNode da co du lieu cu, format bi loi

Neu can reset toan bo test local:

    rm -rf ~/hdfs/namenode/*
    rm -rf ~/hdfs/datanode/*
    hdfs namenode -format

### Loi 3: Port da bi chiem

Kiem tra process dang dung cong:

    sudo ss -ltnp | grep -E "9870|8088|19888|9000"

## 14. Chuyen tu single node sang 4 node

Sau khi test OK single node:
- Doi workers thanh worker1/2/3
- Doi localhost thanh master1 trong file XML
- Dat dfs.replication = 2 hoac 3
- Setup SSH va Tailscale giua cac may
- rsync Hadoop tu master1 sang worker

## 15. Chay MapReduce Java

Phan MapReduce hien tai dung ban Java tai:

  hadoop/mapreduce_full_parity_java/

Tai lieu huong dan:

  hadoop/mapreduce_full_parity_java/README.md

Chay nhanh tren VM:

  cd ~/mapreduce_full_parity_java
  bash scripts/run_pipeline_ver2_java.sh

---

## REPORT_MAPREDUCE_UPGRADE.md

# Báo cáo Tổng kết: Nâng cấp Hệ thống MapReduce (v1.5.0)

Báo cáo này tóm tắt các công việc đã thực hiện để tối ưu hóa hiệu năng, sửa lỗi dữ liệu và đồng bộ logic tính toán giữa MapReduce và Spark.

## 1. Cấu hình Cụm Hadoop 4 Node (Tailscale)

Hệ thống được thiết lập trên 4 máy ảo (Ubuntu 20.04) kết nối qua mạng Tailscale VPN.

### Thông số các Node:
- **Master**: `100.116.75.54`
- **Worker 1**: `100.125.9.37`
- **Worker 2**: `100.113.217.104`
- **Worker 3**: `100.117.20.61`

### Các file cấu hình quan trọng (tại `/opt/hadoop/etc/hadoop/`):
- **core-site.xml**: Trỏ `fs.defaultFS` về `hdfs://master:9000`.
- **hdfs-site.xml**: Replication factor = 2, cấu hình thư mục lưu trữ tại `/home/hadoop/hdfs/`.
- **yarn-site.xml**: Cấu hình ResourceManager tại máy `master`.
- **workers**: Chứa hostname `worker1`, `worker2`, và `worker3`.

---

## 2. Nâng cấp logic Java MapReduce (Đồng bộ với Spark)

Mã nguồn tại `Ver2PipelineRunner.java` đã được sửa đổi để áp dụng hệ thống chấm điểm (Scoring) đa nhân tố tương tự nhóm Spark.

### Các cải tiến chính:
1. **TopCoinsMapper/Reducer**:
   - Tính toán **Bullish Ratio**: Tỷ lệ nến xanh (Close > Open) trên khung 1 ngày.
   - Tính toán **Volume Trend**: So sánh trung bình Volume của nửa sau chuỗi dữ liệu với nửa đầu (Half-period comparison).
   - Tổng hợp **Avg Taker Buy Ratio**.

2. **Hệ thống Scoring (tại loadTopCoins)**:
   - Áp dụng **Percent Rank**: Xếp hạng các đồng coin từ 0.0 đến 1.0 cho 5 tiêu chí:
     - Volume Quote
     - Taker Buy Ratio
     - Money Flow (từ bảng `mart_trade_metrics`)
     - Whale Buy Ratio (từ bảng `mart_trade_metrics`)
     - Bullish Ratio
   - **Total Score**: Trọng số cân bằng 0.2 cho mỗi tiêu chí.

3. **Trading Signals**:
   - `ACCUMULATING`: Khi cá mập gom hàng mạnh và giá có xu hướng tăng.
   - `DISTRIBUTING`: Khi cá mập xả hàng hoặc giá suy yếu.

---

## 3. Nhật ký sửa lỗi (Troubleshooting)

| Vấn đề | Nguyên nhân | Giải pháp |
| :--- | :--- | :--- |
| **Hadoop command not found** | Biến môi trường PATH chưa trỏ tới thư mục cài đặt Hadoop mới. | `export HADOOP_HOME=/opt/hadoop` và cập nhật `PATH`. |
| **Permission Denied** | User `hadoop` không có quyền ghi vào thư mục nhà của `osboxes`. | Copy dự án sang `/home/hadoop/` và `chown` lại toàn bộ thư mục. |
| **Postgres Auth Failed** | Sai mật khẩu kết nối cho user `dwuser`. | Sử dụng `export PGPASSWORD=dwpassword`. |
| **Connection Refused (9000)** | Dịch vụ NameNode hoặc DataNode chưa được khởi động. | Chạy `start-dfs.sh` và `start-yarn.sh`. Kiểm tra bằng `jps`. |

---

## 4. Hướng dẫn Vận hành chuẩn

Để chạy lại toàn bộ hệ thống sau khi có thay đổi code:

### Bước 1: Build mã nguồn (Trên Master)
```bash
cd ~/mapreduce_full_parity_java
mvn -q -DskipTests package
```

### Bước 2: Thiết lập môi trường
```bash
export HADOOP_HOME=/opt/hadoop
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
export PGPASSWORD=dwpassword
```

### Bước 3: Khởi động cụm (nếu chưa chạy)
```bash
start-dfs.sh
start-yarn.sh
jps  # Đảm bảo có NameNode, DataNode, ResourceManager
```

### Bước 4: Thực thi Pipeline
```bash
bash scripts/run_pipeline_ver2_java.sh
```

---
*Báo cáo được tạo tự động bởi Antigravity AI Assistant.*

---

## SYNC_FEEDBACK.md

# Feedback đồng bộ pipeline — Hadoop team

## Tóm tắt

Sau khi review `Ver2PipelineRunner1.java`, cần thực hiện **3 thay đổi** để output của Hadoop pipeline khớp hoàn toàn với Spark pipeline.

---

## Thay đổi 1 — Bỏ bonus/penalty trong `long_term_score`

**File**: `src/main/java/com/hk2/crypto/ver2/Ver2PipelineRunner1.java`  
**Method**: `loadTopCoins()`  
**Vị trí**: phần "Step 4: Final Score, Bonus/Penalty, Signal"

**Hiện tại** (cần xóa 2 dòng bonus/penalty + clamp):
```java
double baseScore = 0.2 * (m.prVol + m.prTaker + m.prFlow + m.prWhale + m.prBullish);
// Bonus: volume đang tăng dần — khớp Spark: +0.05 khi volume_trend > 1.2
double score = (m.volTrend > 1.2) ? baseScore + 0.05 : baseScore;
// Penalty: cá mập đang xả mạnh — khớp Spark: -0.10 khi whale_buy_ratio < 0.40
score = (m.whaleRatio < 0.40) ? score - 0.10 : score;
// Clamp [0.0, 1.0]
m.totalScore = Math.max(0.0, Math.min(1.0, score));
```

**Sửa thành**:
```java
double baseScore = 0.2 * (m.prVol + m.prTaker + m.prFlow + m.prWhale + m.prBullish);
m.totalScore = baseScore;
```

**Lý do**: Spark pipeline (`analysis_top_coins.py`) không có bonus/penalty. Cần giống nhau để so sánh output công bằng.

---

## Thay đổi 2 — Bỏ toàn bộ block `mart_whale_alerts`

**File**: `src/main/java/com/hk2/crypto/ver2/Ver2PipelineRunner1.java`  
**Method**: `loadFactTradesAndMarts()`  
**Vị trí**: sau dòng `log("mart_trade_metrics inserted rows=" + stats.size());`

**Xóa toàn bộ block sau**:
```java
// ── mart_whale_alerts from fact_recent_trades JOIN mart_trade_metrics ──
try (Statement st = conn.createStatement()) {
    st.execute("TRUNCATE mart_whale_alerts");
    st.execute(
        "INSERT INTO mart_whale_alerts(...) " +
        "SELECT ... " +
        "FROM fact_recent_trades r JOIN mart_trade_metrics m ..." +
        "WHERE r.quote_qty >= m.whale_threshold"
    );
}
conn.commit();
log("mart_whale_alerts refreshed");
```

**Lý do**: Spark pipeline không có bảng `mart_whale_alerts`. Bảng này không nằm trong schema chung của 2 team.

---

## Thay đổi 3 — Bật `--with-recent-trades` mặc định

**File**: `src/main/java/com/hk2/crypto/ver2/Ver2PipelineRunner1.java`  
**Vị trí**: `main()` method, dòng khai báo `withRecentTrades`

**Hiện tại**:
```java
boolean withRecentTrades = argList.contains("--with-recent-trades");
```

**Sửa thành**:
```java
boolean withRecentTrades = true;
```

**Lý do**: `fact_recent_trades` (top-50 trades/symbol) là bảng chung của 2 pipeline. Spark cũng sẽ ghi bảng này. Cần bật mặc định để luôn có dữ liệu, không phụ thuộc vào flag khi chạy.

---

## Xác nhận — Không cần đổi tên

`fact_recent_trades` trong code Java đã **đúng tên** rồi. Không cần thay đổi gì thêm về tên bảng.

---

## Tóm tắt các bảng output sau khi đồng bộ

| Bảng | Hadoop | Spark | Ghi chú |
|------|--------|-------|---------|
| `dim_symbols` | ✅ | ✅ | |
| `fact_klines` | ✅ | ✅ | |
| `fact_ticker_24h_snapshots` | ✅ | ✅ | |
| `fact_recent_trades` | ✅ (top-50/symbol) | ✅ (top-50/symbol) | Hadoop cần bật mặc định |
| `mart_trade_metrics` | ✅ | ✅ | |
| `mart_top_coins` | ✅ | ✅ | Sau khi bỏ bonus/penalty |
| `mart_whale_alerts` | ❌ Xóa | ❌ Không có | Bỏ khỏi Hadoop |

## Công thức `long_term_score` sau khi đồng bộ

```
long_term_score = 0.2 × (pr_volume + pr_taker_buy + pr_money_flow + pr_whale_buy + pr_bullish)
```

Cả 2 pipeline dùng `PERCENT_RANK()` trên 5 yếu tố, weight đều nhau 20%.

---

## readme_old_pipeline_no_hive.md

# README – Pipeline cũ (không dùng Hive) để triển khai trên máy ảo

## 1. Mục tiêu

Tài liệu này hướng dẫn triển khai **pipeline dữ liệu kiểu cũ** trên nhiều máy ảo hoặc nhiều máy thật kết nối với nhau qua **Tailscale**, dùng các thành phần chính sau:

- **Tailscale**: tạo mạng riêng giữa các máy
- **Hadoop HDFS**: lưu trữ dữ liệu phân tán
- **YARN**: quản lý tài nguyên và chạy job
- **MapReduce**: xử lý dữ liệu batch
- **Không dùng Hive**
- **Không dùng Kubernetes / K3s / Spark / Kafka / Redpanda**

Mục tiêu của pipeline này là làm bản **pipeline cũ** để so sánh với pipeline mới theo hướng hiện đại.

---

## 2. Phạm vi của pipeline cũ

Pipeline này phù hợp cho:

- xử lý dữ liệu theo **batch** hoặc **micro-batch đơn giản**
- chạy trên **VM Ubuntu/Linux**
- dữ liệu dạng **CSV / JSON / log / text**
- phù hợp để so sánh với pipeline mới ở các tiêu chí:
  - thời gian xử lý
  - độ phức tạp triển khai
  - khả năng mở rộng
  - mức sử dụng tài nguyên

Pipeline này **không phù hợp** để trình diễn real-time streaming mạnh như Spark Streaming hoặc Kafka-based pipeline.

---

## 3. Luồng tổng thể của pipeline cũ

```text
Nguồn dữ liệu thô
    ↓
Máy ingest hoặc thư mục local
    ↓
Script tiền xử lý (Python/Bash)
    ↓
Đưa dữ liệu vào HDFS
    ↓
Chạy MapReduce Job 1: làm sạch / chuẩn hóa
    ↓
Chạy MapReduce Job 2: tổng hợp / thống kê
    ↓
Chạy MapReduce Job 3: sắp xếp / Top N / báo cáo
    ↓
Kết quả lưu ở HDFS
    ↓
Xuất file kết quả về local hoặc đẩy sang PostgreSQL / dashboard thủ công
```

### Giải thích từng lớp

1. **Nguồn dữ liệu thô**  
   Có thể là dữ liệu Binance, dữ liệu web intelligence, log, hoặc file CSV/JSON lấy từ GitHub.

2. **Script tiền xử lý**  
   Dùng để đổi định dạng, bỏ cột thừa, chuẩn hóa timestamp, đổi JSON sang text/CSV phù hợp để MapReduce xử lý.

3. **HDFS**  
   Nơi chứa dữ liệu raw, staging và processed.

4. **MapReduce**  
   Chạy theo từng job tách biệt. Mỗi job đảm nhiệm một công đoạn.

5. **Output cuối**  
   Lưu ở HDFS rồi tải về local, hoặc import thủ công sang nơi khác để trực quan hóa.

---

## 4. Kiến trúc khuyến nghị trên máy ảo

### 4.1 Mô hình 4 máy ảo khuyến nghị

| VM | Vai trò chính | Dịch vụ |
|---|---|---|
| `master1` | Node điều phối | NameNode, ResourceManager, JobHistoryServer, Hadoop client |
| `worker1` | Node xử lý dữ liệu | DataNode, NodeManager |
| `worker2` | Node xử lý dữ liệu | DataNode, NodeManager |
| `worker3` | Node xử lý dữ liệu | DataNode, NodeManager |

### 4.2 Mô hình 3 máy nếu ít tài nguyên

| VM | Vai trò chính | Dịch vụ |
|---|---|---|
| `master1` | Node điều phối | NameNode, ResourceManager, JobHistoryServer |
| `worker1` | Node xử lý dữ liệu | DataNode, NodeManager |
| `worker2` | Node xử lý dữ liệu | DataNode, NodeManager |

### 4.3 Mô hình tối thiểu để demo

| VM | Vai trò chính | Dịch vụ |
|---|---|---|
| `master1` | Node chính | NameNode, ResourceManager |
| `worker1` | Node phụ | DataNode, NodeManager |

> Khuyến nghị: nếu mục tiêu là so sánh công bằng với pipeline mới thì nên có **ít nhất 3 node**.

---

## 5. Sơ đồ logic thư mục HDFS

```text
/data
  /raw
    /binance
    /logs
  /staging
    /cleaned
  /processed
    /aggregated
    /topn
  /reports
```

### Ý nghĩa

- `/data/raw`: dữ liệu gốc chưa xử lý
- `/data/staging/cleaned`: dữ liệu sau khi làm sạch
- `/data/processed/aggregated`: dữ liệu sau bước tổng hợp
- `/data/processed/topn`: dữ liệu sau bước sort/top N
- `/data/reports`: báo cáo cuối cùng

---

## 6. Công nghệ sử dụng

- Ubuntu Server 22.04 hoặc 20.04
- Java 11
- Hadoop 3.3.x
- OpenSSH
- Tailscale
- Python 3 (để tiền xử lý dữ liệu)
- Maven hoặc javac + jar để build MapReduce job

---

## 7. Yêu cầu tài nguyên

### Khuyến nghị tối thiểu cho 1 VM

- CPU: 2 core
- RAM: 4 GB
- Disk: 30 GB

### Khuyến nghị ổn hơn

- `master1`: 2–4 core, 6–8 GB RAM
- mỗi `worker`: 2 core, 4–8 GB RAM

### Nếu muốn benchmark công bằng

Nên giữ:
- tổng số node gần tương đương pipeline mới
- tổng CPU/RAM tương đối gần
- cùng dataset
- cùng kích thước input

---

## 8. Kết nối mạng bằng Tailscale

## 8.1 Mục đích

Tailscale chỉ dùng để các VM nhìn thấy nhau qua mạng riêng an toàn.  
Tailscale **không thay thế Hadoop**, chỉ là lớp mạng.

## 8.2 Cài Tailscale trên từng VM

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
```

Nếu bạn đã có auth key:

```bash
sudo tailscale up --authkey <TAILSCALE_AUTH_KEY> --hostname master1
```

Làm tương tự cho `worker1`, `worker2`, `worker3`.

## 8.3 Kiểm tra kết nối

Trên từng máy:

```bash
tailscale ip -4
ping <tailscale-ip-may-khac>
```

Hoặc nếu bật MagicDNS:

```bash
ping master1
ping worker1
ping worker2
ping worker3
```

## 8.4 Khuyến nghị quan trọng

Trong toàn bộ cấu hình Hadoop, hãy dùng **một kiểu địa chỉ thống nhất**:

- hoặc toàn bộ dùng **Tailscale IP**
- hoặc toàn bộ dùng **MagicDNS hostname**

Không nên trộn:
- lúc dùng IP LAN
- lúc dùng localhost
- lúc dùng Tailscale IP

---

## 9. Chuẩn bị hệ điều hành trên tất cả VM

Thực hiện trên **mọi node**.

### 9.1 Đặt hostname

Ví dụ:

- `master1`
- `worker1`
- `worker2`
- `worker3`

```bash
sudo hostnamectl set-hostname master1
```

### 9.2 Cập nhật hệ thống

```bash
sudo apt update && sudo apt upgrade -y
```

### 9.3 Cài Java, SSH, Python

```bash
sudo apt install -y openjdk-11-jdk ssh rsync curl wget vim net-tools python3 python3-pip
```

Kiểm tra:

```bash
java -version
python3 --version
```

### 9.4 Tạo user Hadoop riêng (khuyến nghị)

```bash
sudo adduser hadoop
sudo usermod -aG sudo hadoop
su - hadoop
```

Nếu bạn đã có user sẵn thì có thể dùng luôn, miễn nhất quán trên mọi node.

---

## 10. Thiết lập SSH không mật khẩu

Thực hiện trên `master1` bằng user chạy Hadoop.

### 10.1 Tạo SSH key

```bash
ssh-keygen -t rsa -b 4096
```

### 10.2 Copy key sang các worker

```bash
ssh-copy-id hadoop@worker1
ssh-copy-id hadoop@worker2
ssh-copy-id hadoop@worker3
```

### 10.3 Kiểm tra

```bash
ssh worker1
ssh worker2
ssh worker3
```

---

## 11. Cài Hadoop trên tất cả node

Ví dụ cài vào `/home/hadoop/hadoop`.

### 11.1 Tải Hadoop

```bash
wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
tar -xzf hadoop-3.3.6.tar.gz
mv hadoop-3.3.6 hadoop
```

### 11.2 Thiết lập biến môi trường

Thêm vào `~/.bashrc`:

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=$HOME/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_MAPRED_HOME=$HADOOP_HOME
export HADOOP_COMMON_HOME=$HADOOP_HOME
export HADOOP_HDFS_HOME=$HADOOP_HOME
export YARN_HOME=$HADOOP_HOME
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
```

Nạp lại:

```bash
source ~/.bashrc
```

Kiểm tra:

```bash
hadoop version
```

---

## 12. Cấu hình Hadoop

Các file cấu hình nằm ở:

```bash
$HADOOP_HOME/etc/hadoop
```

### 12.1 File `workers`

```text
worker1
worker2
worker3
```

Nếu chỉ có 2 worker thì giữ 2 dòng.

---

### 12.2 File `hadoop-env.sh`

Đảm bảo có dòng:

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

---

### 12.3 File `core-site.xml`

```xml
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://master1:9000</value>
    </property>
    <property>
        <name>hadoop.tmp.dir</name>
        <value>/home/hadoop/hadoop_tmp</value>
    </property>
</configuration>
```

---

### 12.4 File `hdfs-site.xml`

```xml
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>2</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file:///home/hadoop/hdfs/namenode</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file:///home/hadoop/hdfs/datanode</value>
    </property>
</configuration>
```

Nếu có 3 worker mạnh thì có thể đổi replication lên `3`.

---

### 12.5 File `mapred-site.xml`

Nếu file chưa có, tạo từ mẫu:

```bash
cp $HADOOP_HOME/etc/hadoop/mapred-site.xml.template $HADOOP_HOME/etc/hadoop/mapred-site.xml
```

Nội dung:

```xml
<configuration>
    <property>
        <name>mapreduce.framework.name</name>
        <value>yarn</value>
    </property>
    <property>
        <name>mapreduce.application.classpath</name>
        <value>$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*:$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*</value>
    </property>
    <property>
        <name>mapreduce.jobhistory.address</name>
        <value>master1:10020</value>
    </property>
    <property>
        <name>mapreduce.jobhistory.webapp.address</name>
        <value>master1:19888</value>
    </property>
</configuration>
```

---

### 12.6 File `yarn-site.xml`

```xml
<configuration>
    <property>
        <name>yarn.resourcemanager.hostname</name>
        <value>master1</value>
    </property>
    <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
    </property>
</configuration>
```

---

## 13. Tạo thư mục dữ liệu trên các node

Trên `master1`:

```bash
mkdir -p ~/hdfs/namenode
mkdir -p ~/hadoop_tmp
```

Trên mỗi worker:

```bash
mkdir -p ~/hdfs/datanode
mkdir -p ~/hadoop_tmp
```

---

## 14. Đồng bộ Hadoop từ master sang worker

Nếu bạn cài trên `master1` trước rồi copy sang worker:

```bash
rsync -av ~/hadoop/ worker1:~/hadoop/
rsync -av ~/hadoop/ worker2:~/hadoop/
rsync -av ~/hadoop/ worker3:~/hadoop/
```

Làm tương tự với `.bashrc` nếu cần.

---

## 15. Khởi tạo HDFS và khởi động cluster

### 15.1 Format NameNode (chỉ làm 1 lần duy nhất)

Trên `master1`:

```bash
hdfs namenode -format
```

### 15.2 Khởi động HDFS

```bash
start-dfs.sh
```

### 15.3 Khởi động YARN

```bash
start-yarn.sh
```

### 15.4 Khởi động JobHistoryServer

```bash
mapred --daemon start historyserver
```

---

## 16. Kiểm tra dịch vụ

### 16.1 Kiểm tra bằng `jps`

Trên `master1` cần thấy gần đúng:

```text
NameNode
ResourceManager
JobHistoryServer
```

Trên worker cần thấy:

```text
DataNode
NodeManager
```

### 16.2 Kiểm tra web UI

- NameNode UI: `http://master1:9870`
- ResourceManager UI: `http://master1:8088`
- JobHistory UI: `http://master1:19888`

---

## 17. Tạo cấu trúc HDFS cho pipeline

```bash
hdfs dfs -mkdir -p /data/raw/binance
hdfs dfs -mkdir -p /data/staging/cleaned
hdfs dfs -mkdir -p /data/processed/aggregated
hdfs dfs -mkdir -p /data/processed/topn
hdfs dfs -mkdir -p /data/reports

hdfs dfs -ls /data
```

---

## 18. Luồng dữ liệu chi tiết của pipeline cũ

## 18.1 Bước 1 – Nhận dữ liệu đầu vào

Nguồn dữ liệu có thể là:
- file CSV từ GitHub
- file JSON xuất từ crawler
- dữ liệu giao dịch Binance đã tải sẵn

Ví dụ thư mục local trên `master1`:

```text
~/pipeline-input/binance/
  trades_2026_04_01.csv
  trades_2026_04_02.csv
  candles_2026_04_02.json
```

---

## 18.2 Bước 2 – Tiền xử lý dữ liệu local

Mục tiêu:
- bỏ dòng lỗi
- đổi timestamp
- thống nhất delimiter
- chọn các cột cần thiết

Ví dụ script Python:

```python
import csv

input_file = 'raw.csv'
output_file = 'cleaned.csv'

with open(input_file, 'r', encoding='utf-8') as fin, open(output_file, 'w', newline='', encoding='utf-8') as fout:
    reader = csv.DictReader(fin)
    fieldnames = ['symbol', 'event_time', 'price', 'quantity']
    writer = csv.DictWriter(fout, fieldnames=fieldnames)
    writer.writeheader()

    for row in reader:
        if not row.get('symbol') or not row.get('price'):
            continue
        writer.writerow({
            'symbol': row['symbol'],
            'event_time': row['event_time'],
            'price': row['price'],
            'quantity': row.get('quantity', '0')
        })
```

Kết quả sau bước này là file dễ xử lý hơn cho MapReduce.

---

## 18.3 Bước 3 – Đưa dữ liệu lên HDFS

```bash
hdfs dfs -put -f ~/pipeline-input/binance/cleaned.csv /data/raw/binance/
hdfs dfs -ls /data/raw/binance
```

---

## 18.4 Bước 4 – Chạy MapReduce Job 1: làm sạch / chuẩn hóa

### Mục tiêu
- đọc file raw
- loại bản ghi lỗi
- chuẩn hóa định dạng record

### Input

```text
/data/raw/binance
```

### Output

```text
/data/staging/cleaned
```

### Lệnh mẫu

```bash
hadoop jar pipeline-old.jar CleanNormalizeJob /data/raw/binance /data/staging/cleaned
```

---

## 18.5 Bước 5 – Chạy MapReduce Job 2: tổng hợp dữ liệu

### Mục tiêu
- đếm số bản ghi theo symbol
- tính tổng volume
- tính giá trung bình theo khoảng thời gian nếu cần

### Input

```text
/data/staging/cleaned
```

### Output

```text
/data/processed/aggregated
```

### Lệnh mẫu

```bash
hadoop jar pipeline-old.jar AggregateStatsJob /data/staging/cleaned /data/processed/aggregated
```

---

## 18.6 Bước 6 – Chạy MapReduce Job 3: sắp xếp / top N

### Mục tiêu
- lấy top symbol
- sắp xếp dữ liệu theo số lượng hoặc volume
- tạo báo cáo gọn để so sánh

### Input

```text
/data/processed/aggregated
```

### Output

```text
/data/processed/topn
```

### Lệnh mẫu

```bash
hadoop jar pipeline-old.jar TopNJob /data/processed/aggregated /data/processed/topn
```

---

## 18.7 Bước 7 – Xuất báo cáo cuối

### Xem nhanh trên HDFS

```bash
hdfs dfs -cat /data/processed/topn/part-r-00000 | head -20
```

### Tải về local

```bash
hdfs dfs -get /data/processed/topn ~/pipeline-output/topn
```

### Gộp file về một file text

```bash
hdfs dfs -getmerge /data/processed/topn ~/pipeline-output/topn_report.txt
```

---

## 19. Cấu trúc đề xuất cho project pipeline cũ

```text
old-batch-pipeline/
├── README.md
├── input/
├── output/
├── scripts/
│   ├── preprocess_binance.py
│   ├── upload_to_hdfs.sh
│   ├── run_pipeline.sh
│   └── export_result.sh
├── jobs/
│   ├── pom.xml
│   └── src/main/java/com/duy/pipeline/
│       ├── CleanNormalizeJob.java
│       ├── AggregateStatsJob.java
│       └── TopNJob.java
└── docs/
    ├── benchmark-template.md
    └── screenshots/
```

---

## 20. Script chạy pipeline tự động

Ví dụ `scripts/run_pipeline.sh`:

```bash
#!/bin/bash

set -e

hdfs dfs -rm -r -f /data/staging/cleaned || true
hdfs dfs -rm -r -f /data/processed/aggregated || true
hdfs dfs -rm -r -f /data/processed/topn || true

hadoop jar pipeline-old.jar CleanNormalizeJob /data/raw/binance /data/staging/cleaned
hadoop jar pipeline-old.jar AggregateStatsJob /data/staging/cleaned /data/processed/aggregated
hadoop jar pipeline-old.jar TopNJob /data/processed/aggregated /data/processed/topn

hdfs dfs -cat /data/processed/topn/part-r-00000 | head -20
```

Chạy:

```bash
chmod +x scripts/run_pipeline.sh
./scripts/run_pipeline.sh
```

---

## 21. Kiểm tra benchmark

Để so sánh công bằng, mỗi lần chạy nên lưu:

- số node
- cấu hình RAM/CPU
- dung lượng input
- thời gian upload HDFS
- thời gian Job 1
- thời gian Job 2
- thời gian Job 3
- tổng thời gian end-to-end

### Đo thời gian job

```bash
/usr/bin/time -v hadoop jar pipeline-old.jar AggregateStatsJob /data/staging/cleaned /data/processed/aggregated
```

### Mẫu bảng benchmark

| Lần chạy | Input size | Số node | Job 1 | Job 2 | Job 3 | Tổng thời gian |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 100 MB | 3 | 18s | 24s | 9s | 51s |
| 2 | 500 MB | 3 | 61s | 88s | 20s | 169s |

---

## 22. So sánh công bằng với pipeline mới

Khi so sánh với pipeline mới, nên giữ giống nhau các yếu tố sau:

1. cùng nguồn dữ liệu
2. cùng khoảng thời gian dữ liệu
3. cùng dung lượng input
4. cùng số lượng node hoặc tổng tài nguyên gần tương đương
5. cùng kiểu output cuối

### Không nên làm

- pipeline mới dùng streaming real-time nhưng pipeline cũ chỉ chạy trên sample nhỏ
- pipeline mới dùng 4 node còn pipeline cũ chỉ 1 node
- pipeline mới có checkpoint còn pipeline cũ không dọn input/output

---

## 23. Trình tự triển khai khuyến nghị

### Giai đoạn 1 – Dựng hạ tầng

1. tạo VM
2. cài Ubuntu
3. cài Tailscale
4. kiểm tra các VM nhìn thấy nhau

### Giai đoạn 2 – Dựng Hadoop cluster

1. cài Java
2. cài Hadoop
3. cấu hình `core-site.xml`, `hdfs-site.xml`, `mapred-site.xml`, `yarn-site.xml`
4. cấu hình `workers`
5. setup SSH key
6. format NameNode
7. start HDFS và YARN

### Giai đoạn 3 – Dựng pipeline cũ

1. chuẩn bị dữ liệu input
2. viết script tiền xử lý
3. upload vào HDFS
4. build MapReduce jobs
5. chạy tuần tự các jobs
6. xuất kết quả

### Giai đoạn 4 – Benchmark và báo cáo

1. chạy nhiều lần với các mức dữ liệu khác nhau
2. đo thời gian
3. chụp màn hình web UI
4. tổng hợp bảng so sánh với pipeline mới

---

## 24. Lỗi thường gặp và cách xử lý

### 24.1 `Connection refused` khi start worker

Nguyên nhân:
- SSH chưa thông
- hostname không resolve được
- dùng sai địa chỉ mạng

Cách xử lý:
- kiểm tra `ssh worker1`
- kiểm tra `ping worker1`
- dùng thống nhất hostname Tailscale hoặc IP Tailscale

---

### 24.2 `NameNode is not formatted`

Cách xử lý:

```bash
hdfs namenode -format
```

> Chỉ làm khi cluster mới hoàn toàn.

---

### 24.3 `Input path does not exist`

Cách xử lý:

```bash
hdfs dfs -ls /data/raw/binance
```

Kiểm tra lại đường dẫn input trước khi chạy job.

---

### 24.4 `File already exists`

MapReduce không ghi đè output cũ.

Cách xử lý:

```bash
hdfs dfs -rm -r /data/processed/aggregated
```

---

### 24.5 Không thấy DataNode hoặc NodeManager

Kiểm tra trên worker:

```bash
jps
```

Nếu không thấy:
- kiểm tra Java
- kiểm tra biến môi trường
- kiểm tra cấu hình XML
- kiểm tra thư mục `datanode`

---

### 24.6 YARN không nhận tài nguyên

Kiểm tra:

```bash
yarn node -list
```

Nếu node không lên:
- kiểm tra NodeManager
- kiểm tra `yarn-site.xml`
- kiểm tra hostname

---

## 25. Khuyến nghị khi không dùng Hive

Do không dùng Hive, bạn nên tổ chức kết quả rõ ràng hơn bằng:

- thư mục HDFS theo từng stage
- tên file output dễ hiểu
- script export kết quả về local
- bảng mô tả schema trong README hoặc docs

Ví dụ schema output của bước aggregate:

| Cột | Ý nghĩa |
|---|---|
| symbol | mã coin |
| total_records | số bản ghi |
| total_volume | tổng khối lượng |
| avg_price | giá trung bình |

---

## 26. Mức hoàn thiện tối thiểu để demo

Để có một bản demo ổn và dễ thuyết trình, bạn chỉ cần đạt các điều kiện sau:

1. các VM kết nối được với nhau bằng Tailscale
2. HDFS hoạt động, thấy đủ DataNode
3. YARN hoạt động, thấy đủ NodeManager
4. upload được dữ liệu vào HDFS
5. chạy được ít nhất 2–3 MapReduce jobs liên tiếp
6. lấy được output cuối từ HDFS
7. có số đo thời gian để so sánh với pipeline mới

---

## 27. Kết luận

Pipeline cũ không có Hive nên sẽ đơn giản hơn về mặt cài đặt, dễ kiểm soát từng bước xử lý, và phù hợp để làm bản đối chứng với pipeline mới.

Điểm mạnh:
- dễ giải thích luồng xử lý
- phù hợp mô hình batch truyền thống
- dễ benchmark theo từng job

Điểm yếu:
- không mạnh về truy vấn linh hoạt như Hive
- không mạnh về real-time như Spark Streaming/Kafka
- cần viết nhiều MapReduce job hơn để hoàn thành cùng một nghiệp vụ

Nếu mục tiêu của bạn là **so sánh pipeline cũ và pipeline mới**, thì bản README này đủ để dựng một pipeline cũ hợp lý trên VM mà không cần Hive.

---

## mapreduce_full_parity_java/QUICKSTART.md

# Ver2PipelineRunner - Hướng dẫn chạy nhanh

## 📋 Các bước chạy Java MapReduce Pipeline

### **Bước 1: Biên dịch (Maven)**

```bash
cd "d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java"

# Biên dịch và tạo JAR
mvn clean package -DskipTests

# Hoặc nếu muốn chạy unit tests
mvn clean package
```

**Kết quả**: 
- `target/mapreduce-full-parity-java-1.0.0.jar` (fat JAR với tất cả dependencies)

---

### **Bước 2: Chuẩn bị dữ liệu trên HDFS**

Trước khi chạy MapReduce, upload dữ liệu lên HDFS từ Master node:

```bash
# SSH vào Master
ssh hadoop@100.116.75.54

# Tạo thư mục HDFS
hdfs dfs -mkdir -p /data/{klines,trades,ticker_24h,staging,output_java}

# Upload dữ liệu (từ local /data hoặc từ Windows)
# Ví dụ: nếu dữ liệu đã có trên local filesystem
hdfs dfs -put /tmp/data/klines/* /data/klines/
hdfs dfs -put /tmp/data/trades/* /data/trades/
hdfs dfs -put /tmp/data/ticker_24h/* /data/ticker_24h/

# Kiểm tra dữ liệu
hdfs dfs -ls /data/
hdfs dfs -ls /data/klines/
```

---

### **Bước 3: Cấu hình PostgreSQL**

Chương trình sẽ kết nối đến PostgreSQL để:
1. Đọc `dim_symbols` (danh sách các trading pairs)
2. Ghi dữ liệu vào các bảng: `fact_klines`, `fact_trades`, `mart_top_coins`, ...

**Thiết lập biến môi trường**:

#### Linux/Mac/WSL:
```bash
export PGHOST=100.116.75.54          # IP Master hoặc localhost
export PGPORT=5432
export PGDATABASE=crypto_dw
export PGUSER=dwuser
export PGPASSWORD=dwpassword

# Kiểm tra kết nối
psql -h $PGHOST -U $PGUSER -d $PGDATABASE -c "SELECT COUNT(*) FROM dim_symbols;"
```

#### Windows PowerShell:
```powershell
$env:PGHOST = "100.116.75.54"
$env:PGPORT = "5432"
$env:PGDATABASE = "crypto_dw"
$env:PGUSER = "dwuser"
$env:PGPASSWORD = "dwpassword"

# Kiểm tra kết nối
psql -h $env:PGHOST -U $env:PGUSER -d $env:PGDATABASE -c "SELECT COUNT(*) FROM dim_symbols;"
```

---

### **Bước 4: Chạy chương trình**

#### **Cách 1: Chạy từ Linux/WSL**

```bash
# Chạy script (tự động set biến môi trường)
bash d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\run.sh

# Hoặc chạy trực tiếp:
hadoop jar d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\target\mapreduce-full-parity-java-1.0.0.jar
```

#### **Cách 2: Chạy từ Windows PowerShell**

```powershell
# Chạy script PowerShell
. d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\run.ps1

# Hoặc chạy trực tiếp:
hadoop jar "d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\target\mapreduce-full-parity-java-1.0.0.jar"
```

---

### **Bước 5: Kiểm tra kết quả**

```bash
# 1. Xem output từ MapReduce
hdfs dfs -ls /data/output_java/

# 2. Xem kết quả top coins
hdfs dfs -cat /data/output_java/mart_top_coins_mr/part-r-00000

# 3. Kiểm tra database
psql -h 100.116.75.54 -U dwuser -d crypto_dw << EOF
  SELECT * FROM mart_top_coins ORDER BY rank LIMIT 10;
  SELECT * FROM mart_trade_metrics LIMIT 5;
  SELECT * FROM fact_klines LIMIT 5;
EOF

# 4. Xem logs MapReduce
$HADOOP_HOME/logs/
```

---

## 🔧 Cấu hình nâng cao

### **Thay đổi HDFS paths**

Nếu dữ liệu của bạn ở thư mục khác:

```bash
export HDFS_KLINES_BASE=/custom/path/klines
export HDFS_TRADES_BASE=/custom/path/trades
export HDFS_TICKER_BASE=/custom/path/ticker
export HDFS_OUTPUT=/custom/path/output
```

### **Thay đổi PostgreSQL host**

Nếu PostgreSQL ở máy khác:

```bash
export PGHOST=192.168.1.100
export PGPORT=5432
export PGDATABASE=crypto_dw
export PGUSER=dwuser
export PGPASSWORD=dwpassword
```

---

## 📊 Pipeline hoạt động

Ver2PipelineRunner chạy **6 bước tuần tự**:

1. **[1/6] dim_symbols**: Đọc ticker_24h.csv → Trích symbol → Upsert vào `dim_symbols`
2. **[2/6] fact_klines**: MapReduce xử lý klines CSV → Tải vào `fact_klines`
3. **[3/6] resample**: Resample klines 1m → 5m, 15m, 30m, 1h, 4h, 1d
4. **[4/6] fact_trades**: MapReduce xử lý trades → Tính whale metrics → Tải `fact_trades`, `mart_trade_metrics`
5. **[5/6] ticker_24h**: MapReduce xử lý ticker snapshot → Tải `fact_ticker_24h_snapshots`
6. **[6/6] mart_top_coins**: **MapReduce với Percent-Rank Scoring** → Xác định Top 10 coins có khả năng tăng giá

### **Top Coins Scoring Logic (Bước 6)**

```
Input: Klines data (1d timeframe)
  ↓
Mapper: Trích volume, trades, taker_ratio, bullish_ratio, volume_trend
  ↓
Reducer: Gom nhóm theo symbol, tính metric cho mỗi coin
  ↓
Scoring: 
  - Tính 5 percent-ranks: volume, taker_ratio, money_flow, whale_ratio, bullish_ratio
  - Score = 0.2 × (rank_volume + rank_taker + rank_flow + rank_whale + rank_bullish)
  - Signal: ACCUMULATING (whale > 0.6 AND bullish > 0.6)
           DISTRIBUTING (whale < 0.4 OR bullish < 0.35)
           NEUTRAL
  ↓
Output: Top 10 coins với score cao nhất → Lưu vào `mart_top_coins`
```

---

## ❌ Troubleshooting

### **Lỗi: "JAR file not found"**
```
→ Build lại: mvn clean package -DskipTests
```

### **Lỗi: "Cannot connect to HDFS"**
```
→ Kiểm tra Hadoop running: jps
→ Kiểm tra name node: hdfs dfsadmin -report
```

### **Lỗi: "PostgreSQL connection failed"**
```
→ Kiểm tra PostgreSQL running: psql -h $PGHOST -U $PGUSER -d $PGDATABASE -c "SELECT 1;"
→ Kiểm tra credentials: PGUSER, PGPASSWORD
```

### **Lỗi: "File not found: /data/klines"**
```
→ Upload dữ liệu: hdfs dfs -put /local/path/* /data/klines/
```

### **MapReduce fails: "Out of memory"**
```
→ Giảm số reducer: spark job đơn giản hóa → hoặc tăng Hadoop memory
```

---

## 📝 Lệnh hữu ích

```bash
# Xóa output cũ trước khi chạy lại
hdfs dfs -rm -r /data/output_java

# Xem logs từ Hadoop
tail -100f $HADOOP_HOME/logs/hadoop-hadoop-namenode-*.log

# Kiểm tra job running
yarn application -list
yarn application -status <application_id>

# Kill job nếu cần
yarn application -kill <application_id>
```

---

**Hết! Chúc bạn chạy thành công! 🚀**

---

## mapreduce_full_parity_java/README.md

# Java MapReduce Pipeline (DATA VER.2)

This module is a Java implementation of the full VER.2 pipeline with all 6 stages:

1. dim_symbols (Java + JDBC)
2. fact_klines MR + load PostgreSQL
3. resample_klines MR + load PostgreSQL
4. fact_trades MR + load fact_raw_trades + marts
5. ticker_24h MR + load PostgreSQL
6. mart_top_coins scoring (Java + SQL)

## Requirements

- Java 11+
- Maven
- Hadoop 3.3.x client commands available
- PostgreSQL reachable from runtime host
- Existing schema applied:
  - hadoop/postgres (1)/init.sql
  - hadoop/mapreduce_full_parity/sql/extra_tables.sql

## Environment variables

Required:

- HADOOP_HOME
- PGHOST
- PGPORT
- PGDATABASE
- PGUSER
- PGPASSWORD

Optional HDFS path overrides:

- HDFS_KLINES_BASE (default: /data/klines)
- HDFS_TRADES_BASE (default: /data/trades)
- HDFS_TICKER_BASE (default: /data/ticker_24h)
- HDFS_STAGING (default: /data/staging)
- HDFS_OUTPUT (default: /data/output_java)

## Run

From this folder:

bash scripts/run_pipeline_ver2_java.sh

## Notes

- Implementation is focused on DATA VER.2 only.
- CSV parsing is implemented in pure Java (no third-party CSV library).
- Database loading uses JDBC PostgreSQL driver.
- Job outputs are written to HDFS under /data/output_java by default.
