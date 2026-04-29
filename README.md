# CryptoDW — Hệ thống Data Warehouse Crypto thời gian thực

## Tổng quan

**CryptoDW** là hệ thống **Data Warehouse** quy mô lớn, thu thập và phân tích dữ liệu thị trường tiền điện tử từ sàn Binance cho **100 cặp giao dịch USDT có thanh khoản cao nhất**. Hệ thống xây dựng theo kiến trúc **Medallion** (Bronze → Silver → Gold), kết hợp xử lý batch và streaming, triển khai trên cụm **Kubernetes K3s** gồm 1 control plane và 3 worker node.

---

## Công nghệ sử dụng

| Thành phần | Công nghệ | Vai trò |
|---|---|---|
| **Ingestion** | Python asyncio + aiohttp + websockets | Thu thập dữ liệu từ Binance REST API và WebSocket |
| **Message Broker** | Redpanda (Kafka-compatible) | Hàng đợi trung gian giữa Producer và Consumer |
| **Data Lake** | MinIO — S3-compatible (3 pods) | Lưu trữ Bronze (NDJSON) và Silver (Parquet) |
| **Compute Engine** | Apache Spark 3.5.4 | ETL batch 6 stage trên Kubernetes |
| **Data Warehouse** | PostgreSQL 16 | Gold layer — dữ liệu sẵn sàng cho phân tích |
| **Orchestration** | Kubernetes K3s | Quản lý Spark Driver/Executor pods |
| **Backend API** | Node.js + Express + Prisma | REST API phục vụ dữ liệu từ PostgreSQL |
| **Frontend** | React 19 + Vite + TailwindCSS | Dashboard trực quan hóa thời gian thực |
| **Charting** | Lightweight-Charts (TradingView) | Biểu đồ nến canvas, xử lý 100k+ candles |
| **Serialization** | PyArrow + Snappy | Ghi Parquet nén hiệu quả tại tầng Silver |

---

## Kiến trúc tổng thể

```
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                          K3s Cluster — 1 Control Plane + 3 Worker Nodes                         │
│                                                                                                  │
│  ┌──────────────────────────┐   ┌───────────────────────────────────────┐                       │
│  │  MinIO — Distributed     │   │     Apache Spark — Distributed Compute │                       │
│  │        Storage           │   │                                        │                       │
│  │  ┌─────────┐             │   │              ┌────────────┐            │   ┌───────────────┐   │
│  │  │MinIO Pod│◄──s3a://────┼───┼──────────────│Spark Driver│────────────┼──►│  PostgreSQL   │   │
│  │  │   0     │             │   │              └──────┬─────┘            │   │     Pod       │   │
│  │  └─────────┘             │   │          Quản lý task│                 │   │  (Serving     │   │
│  │  ┌─────────┐             │   │  ┌─────────────┬────┴──────────────┐  │   │   Layer)      │   │
│  │  │MinIO Pod│◄──s3a://────┼───┼──│  Executor 1 │   Executor 2     │  │   └───────┬───────┘   │
│  │  │   1     │             │   │  │ JDBC Insert │  JDBC Insert      │  │           │SQL Query  │
│  │  └─────────┘             │   │  └─────────────┘   └──────────────┘  │   ┌───────▼───────┐   │
│  │  ┌─────────┐             │   │              ┌────────────┐           │   │  Node.js      │   │
│  │  │MinIO Pod│◄──s3a://────┼───┼──────────────│ Executor 3 │           │   │  Backend      │   │
│  │  │   2     │             │   │              │ JDBC Insert│           │   └───────┬───────┘   │
│  │  └─────────┘             │   │              └────────────┘           │   REST API│            │
│  └──────────────────────────┘   └───────────────────────────────────────┘   ┌───────▼───────┐   │
│            ▲                                                                  │    React      │   │
│  S3 API    │                                                                  │   Frontend    │   │
│  Multipart │                                                                  └───────────────┘   │
│  Upload    │                                                                                      │
└────────────┼─────────────────────────────────────────────────────────────────────────────────────┘
             │
     ┌───────┴──────┐
     │  Upload CSV  │  (Nguồn dữ liệu)
     │  Binance API │
     └──────────────┘
```

---

## Luồng dữ liệu chi tiết

### Giai đoạn 1 — Thu thập dữ liệu (Ingestion)

**Producer (`main.py`)** thực hiện 2 pha:

**Bootstrap Phase** — Backfill lịch sử qua Binance REST API:
- **90 ngày nến 1m** (129,600 nến/symbol × 100 symbol)
- **7 ngày aggTrades** (giao dịch chi tiết cho whale detection)
- **Ticker 24h** hiện tại (1 request duy nhất, weight 40)
- Rate limit tự động: 1,200 weight/phút — có exponential backoff khi nhận 429/5xx

**Streaming Phase** — Real-time qua WebSocket:
- Mở **300 streams** đồng thời (100 symbol × 3 stream: `@kline_1m`, `@ticker`, `@trade`)
- Tối đa 200 streams/connection theo giới hạn Binance → tự pool đa kết nối
- Tự động reconnect với backoff khi mất kết nối

**Redpanda** — 3 topics:

| Topic | Dữ liệu | Partition key |
|---|---|---|
| `binance.kline.1m.raw` | Nến 1 phút OHLCV | symbol |
| `binance.ticker.raw` | Ticker 24h snapshot | symbol |
| `binance.trade.raw` | Giao dịch cá nhân | symbol |

**Consumer (`consumer_to_minio.py`)** đọc từ 3 topic song song, gom nhóm theo `(topic, symbol, date, hour)`. Khi buffer đạt **500 messages** hoặc **60 giây**, flush đồng thời vào 2 tầng:
- **Bronze**: NDJSON — dữ liệu thô nguyên bản, không biến đổi
- **Silver**: Parquet + Snappy — chuẩn hóa schema, nén hiệu quả

Cơ chế **Backpressure**: tạm dừng poll khi buffer chưa flush vượt 500,000 messages.

---

### Giai đoạn 2 — Data Lake (MinIO — Medallion Architecture)

#### Bronze Layer (Immutable Raw)
- **Định dạng**: NDJSON (Newline Delimited JSON)
- **Mục đích**: Audit trail + replay source khi cần tái xử lý
- **Schema-less**: mỗi dòng là JSON gốc từ Binance API

#### Silver Layer (Normalized)
- **Định dạng**: Apache Parquet + Snappy compression
- **Schema chuẩn hóa**: Toàn bộ trường số OHLCV ép về **STRING** trước khi ghi Parquet — tránh schema drift giữa REST (string) và WebSocket (float)
- **Partition strategy**:
  - Klines: `silver/klines/interval={1m}/date={YYYY-MM-DD}/symbol={SYMBOL}/hour={HH}/`
  - Ticker: `silver/ticker/date={YYYY-MM-DD}/symbol={SYMBOL}/hour={HH}/`
  - Trades: `silver/trades/date={YYYY-MM-DD}/symbol={SYMBOL}/hour={HH}/`
- **Partition Pruning**: Spark chỉ scan đúng folder ngày/giờ cần thiết — bỏ qua phần còn lại

---

### Giai đoạn 3 — ETL Pipeline (Spark on Kubernetes)

Khi Kubernetes Job khởi chạy, `launcher.py` thực hiện **Preflight Audit** (3 S3 LIST calls kiểm tra `silver/klines/`, `silver/trades/`, `silver/ticker/` có dữ liệu), sau đó gọi `run_all.py` điều phối 6 stage tuần tự:

```
launcher.py
    └── Preflight Audit (3 S3 calls)
         └── run_all.py
              ├── Stage 1: etl_dim_symbols.py
              ├── Stage 2: etl_klines.py         (trả về df_1m cached)
              ├── Stage 3: etl_klines_resample.py (nhận df_1m, tái sử dụng)
              ├── Stage 4: etl_trades.py
              ├── Stage 5: etl_ticker_24h.py
              └── Stage 6: analysis_top_coins.py
```

#### Stage 1 — dim_symbols
- Quét cấu trúc thư mục Silver bằng Hadoop `globStatus` để lấy danh sách symbol
- Tách `base_asset` / `quote_asset` từ symbol code (vd: `BTCUSDT` → `BTC` + `USDT`)
- UPSERT vào `dim_symbols` — cấp `symbol_id` khóa chính dùng cho mọi fact table

#### Stage 2 — fact_klines (1m)
- Đọc bulk toàn bộ `silver/klines/interval=1m/**/*.parquet`
- Trích `symbol` từ đường dẫn file bằng regex + **Broadcast Join** với `dim_symbols`
- Cast OHLCV STRING → `Decimal(30,12)`, timestamp millisecond → `Timestamp`
- Dedup theo `(symbol_id, interval_code, open_time)`, UPSERT vào PostgreSQL
- **Cache `df_1m`** để Stage 3 tái dùng — không đọc lại từ DB

#### Stage 3 — Resample (5m → 1d)
- Nhận `df_1m` cached từ Stage 2
- Dùng Spark `window()` gộp nến 1m thành 6 khung thời gian: **5m, 15m, 30m, 1h, 4h, 1d**
- Bảo toàn tính toàn vẹn nến:
  - `open` = giá nến **đầu tiên** trong window (`min_by` theo `open_time`)
  - `close` = giá nến **cuối cùng** trong window (`max_by` theo `open_time`)
  - `high` = `MAX(high)` — đỉnh tuyệt đối
  - `low` = `MIN(low)` — đáy tuyệt đối
  - `volume` = `SUM(volume)`

#### Stage 4 — mart_trade_metrics (Whale Detection)
- Tính **Money Flow**: phân loại mua chủ động (`is_buyer_maker=false`) vs bán chủ động
- Phát hiện **Whale Signal**:
  ```
  whale_threshold = MAX(avg_trade_size + 2σ, avg_trade_size × 3)
  whale_buy_ratio = whale_buy_volume / (whale_buy_volume + whale_sell_volume)
  ```
  - `> 0.5` → whale đang mua (bullish)
  - `< 0.5` → whale đang bán (bearish)
- Ghi vào `mart_trade_metrics` (TRUNCATE + INSERT — snapshot toàn bộ mỗi lần chạy)

#### Stage 5 — fact_ticker_24h_snapshots
- Đọc Silver ticker, gắn nhãn `snapshot_time` theo hour-grain
- Cast các trường giá camelCase → snake_case + `Decimal(30,12)`
- Dedup theo `(symbol_id, snapshot_time)`, UPSERT vào PostgreSQL

#### Stage 6 — analysis_top_coins
- Đọc từ PostgreSQL: `fact_klines` (interval 1d) + `mart_trade_metrics` + `dim_symbols`
- Tính **Long-term Score** từ 5 chỉ số (mỗi chỉ số trọng số 20%):

| Chỉ số | Ý nghĩa |
|---|---|
| `total_volume_quote` | Tổng khối lượng giao dịch |
| `avg_taker_buy_ratio` | Áp lực mua chủ động trung bình |
| `money_flow` | Dòng tiền ròng |
| `whale_buy_ratio` | Tỉ lệ mua của whale |
| `bullish_ratio` | % nến xanh (close > open) |

- Mỗi chỉ số xếp hạng `percent_rank()` toàn universe, lấy trung bình → Long-term Score (0.0–1.0)
- Gán tín hiệu:
  - `score ≥ 0.75` → **ACCUMULATING** (tích lũy — tiềm năng tăng)
  - `score ≤ 0.25` → **DISTRIBUTING** (phân phối — áp lực bán)
  - Otherwise → **NEUTRAL**
- Top 10 symbol APPEND vào `mart_top_coins` (lưu lịch sử mỗi lần ETL chạy)

---

### Giai đoạn 4 — Gold Layer (PostgreSQL 16)

| Bảng | Loại | Grain | Chiến lược ghi |
|---|---|---|---|
| `dim_symbols` | Dimension | 1 row / symbol | UPSERT |
| `fact_klines` | Fact | 1 row / (symbol, interval, open_time) | UPSERT |
| `fact_ticker_24h_snapshots` | Fact | 1 row / (symbol, hour) | UPSERT |
| `fact_recent_trades` | Fact | 1 row / trade | Streaming append |
| `mart_trade_metrics` | Mart | 1 row / symbol | TRUNCATE + INSERT |
| `mart_top_coins` | Mart | Top 10 / lần chạy | APPEND (lịch sử) |

---

### Giai đoạn 5 — Serving Layer (Node.js + React)

**Backend** (`full-stack/BACKEND/`) — Node.js + Express + Prisma ORM:
- REST endpoints: `/klines/:symbol/:interval`, `/ticker/:symbol`, `/top-coins`, `/trade-metrics`
- Prisma tự đồng bộ schema với PostgreSQL DDL
- Chạy trong container, đọc read-only từ PostgreSQL

**Frontend** (`full-stack/FRONTEND/`) — React 19 + Vite + TailwindCSS:
- **CandlestickChart**: Canvas-based dùng `lightweight-charts` (TradingView) — xử lý mượt 100k+ nến, hỗ trợ pan/zoom native
- **TopCoinsChart**: Hiển thị top 10 coin với tín hiệu ACCUMULATING/NEUTRAL/DISTRIBUTING
- **Dashboard**: Ticker real-time, trade metrics, whale indicator
- Lazy-load klines khi user scroll/pan

---

## Mô hình dữ liệu (ERD)

```
dim_symbols (PK: symbol_id)
    │
    ├──► fact_klines            (symbol_id, interval_code, open_time → OHLCV)
    ├──► fact_ticker_24h_snapshots (symbol_id, snapshot_time → price, volume_24h)
    ├──► fact_recent_trades     (symbol_id, trade_id → price, qty, is_buyer_maker)
    ├──► mart_trade_metrics     (symbol_id → money_flow, whale_buy_ratio)
    └──► mart_top_coins         (symbol_id, rank → long_term_score, signal)
```

---

## Hạ tầng Kubernetes (K3s)

### Cluster nodes

| Node | RAM | vCPU | Vai trò |
|---|---|---|---|
| control1 | 8.7 GB | 3 | Master + Spark Driver |
| worker1 | 8.7 GB | 3 | Spark Executor 1 |
| worker2 | 8.2 GB | 7 | Spark Executor 2 |
| worker3 | 13.2 GB | 5 | Spark Executor 3 |

### Spark resource allocation

| Pod | RAM | Overhead | CPU |
|---|---|---|---|
| Driver | 2 GB | 768 MB | 1 core |
| Executor × 3 | 6 GB | 768 MB | 3 cores |

### Kubernetes manifests (`k8s/`)

| File | Mô tả |
|---|---|
| `job.yaml` | Spark Job — Driver container + spark-submit cluster mode |
| `rbac.yaml` | ServiceAccount + Role cho Driver tạo Executor pods |
| `secret.yaml.template` | Credentials MinIO, PostgreSQL, Binance |
| `configmap.yaml` | Biến môi trường: MinIO endpoint, JDBC URL, bucket name |
| `postgres-stack.yaml` | PostgreSQL StatefulSet + PVC + ClusterIP service |
| `postgres-nodeport.yaml` | NodePort service cho external access |
| `executor-pod-template.yaml` | Tùy chỉnh Executor pod (node selector, tolerations) |

### Tối ưu hiệu năng (v1.4.7 — Phase B)

| Tham số | Giá trị | Tác dụng |
|---|---|---|
| `--executor-memory` | 6g | Tăng từ 4g — tận dụng RAM còn trống |
| `--executor-cores` | 3 | 3 task song song / executor |
| `spark.executor.memoryOverhead` | 768m | Off-heap buffer cho S3A + shuffle |
| `fs.s3a.threads.max` | 50 | Đọc MinIO nhanh hơn (tăng từ 20) |
| `fs.s3a.connection.maximum` | 100 | Pool kết nối S3A lớn hơn (tăng từ 50) |
| `fs.s3a.fast.upload` | true | ByteBuffer upload — giảm latency ghi |
| `sql.files.maxPartitionBytes` | 256 MB | Merge Parquet nhỏ thành partition lớn |
| JDBC `batchsize` | 10,000 | Ghi PostgreSQL nhanh hơn 5× (tăng từ 2,000) |
| JDBC `numPartitions` | 4 | 4 kết nối song song khi ghi staging |
| `reWriteBatchedInserts` | true | Gộp nhiều VALUES vào 1 statement |
| GC | G1GC | Giảm pause khi shuffle lớn |

---

## Cấu trúc thư mục

```
BIG-DATA/
├── main.py                       # Entry point — Producer (REST + WebSocket)
├── redpanda_storage.py           # Kafka producer wrapper
├── rest_collector.py             # Binance REST client (backfill)
├── ws_collector.py               # WebSocket client (real-time)
├── consumer_to_minio.py          # Consumer: Redpanda → MinIO (Bronze + Silver)
├── silver_schema.py              # Chuẩn hóa kiểu dữ liệu Parquet
├── s3_utils.py                   # Tiện ích MinIO
├── config.py                     # Cấu hình tập trung (ingestion layer)
│
├── docker-compose.yml            # Local: Redpanda + Console
├── docker-compose.processing.yml # Local: Spark + PostgreSQL (test)
│
├── spark_processing/             # === Spark ETL Production Image ===
│   ├── Dockerfile                # apache/spark:3.5.4 + JARs
│   ├── config.py                 # Spark config (MinIO, version)
│   ├── build_and_push.sh         # Build + push lên Docker Hub
│   └── jobs/
│       ├── launcher.py           # Preflight audit + orchestration
│       ├── run_all.py            # 6-stage pipeline
│       ├── etl_utils.py          # SparkSession (S3A, AQE, G1GC)
│       ├── etl_dim_symbols.py    # Stage 1: Symbol dimension
│       ├── etl_klines.py         # Stage 2: Fact klines 1m
│       ├── etl_klines_resample.py# Stage 3: Resample 1m→5m/15m/30m/1h/4h/1d
│       ├── etl_trades.py         # Stage 4: Trade metrics + whale detection
│       ├── etl_ticker_24h.py     # Stage 5: Ticker 24h snapshots
│       └── analysis_top_coins.py # Stage 6: Top 10 scoring + signals
│
├── k8s/                          # === Kubernetes Manifests ===
│   ├── job.yaml
│   ├── rbac.yaml
│   ├── secret.yaml.template
│   ├── configmap.yaml
│   ├── postgres-stack.yaml
│   ├── postgres-nodeport.yaml
│   └── executor-pod-template.yaml
│
├── postgres/
│   └── init.sql                  # DDL: 6 bảng Gold layer
│
├── full-stack/                   # === Web Dashboard ===
│   ├── BACKEND/                  # Node.js + Express + Prisma
│   └── FRONTEND/                 # React 19 + Vite + TailwindCSS
│
├── code-stream/                  # === Tiện ích thu thập lịch sử ===
│   ├── stream_binance.py         # Historical data downloader
│   └── stream_trades_bulk.py     # Bulk trades downloader
│
├── benchmark/                    # === So sánh Spark vs Hadoop ===
│   ├── BENCHMARK_CRITERIA.md     # Tiêu chí đánh giá
│   ├── test/
│   ├── templates/
│   └── results/
│
├── scripts/                      # === Công cụ vận hành ===
│   ├── scan_silver_schemas.py    # Phát hiện Parquet schema drift
│   └── rewrite_mixed_parquet.py  # Sửa DOUBLE→STRING in-place
│
├── hadoop/                       # Hadoop utilities
├── scratch/                      # Code thử nghiệm
├── DATA_DICTIONARY.md            # Mô tả chi tiết các trường dữ liệu
└── .env.example                  # Template biến môi trường
```

---

## Hướng dẫn vận hành

### 1. Khởi động Ingestion (máy local)

```bash
# Khởi động Redpanda
docker compose up -d

# Terminal 1 — Producer
python main.py

# Terminal 2 — Consumer
python consumer_to_minio.py
```

### 2. Triển khai Spark ETL trên Kubernetes

```bash
# Build và push image (Windows)
cd spark_processing
docker build -t huytrongbeou1310/bigdata_spark_postgresql:v1.4.7 .
docker push huytrongbeou1310/bigdata_spark_postgresql:v1.4.7

# Triển khai Job (trên control1)
kubectl delete job -n spark-etl spark-etl-submitter --ignore-not-found
kubectl apply -f k8s/job.yaml

# Theo dõi log — cách ổn định qua mạng Tailscale
kubectl cp spark-etl/<driver-pod-name>:/tmp/etl_run.log /tmp/etl_run.log
tail -50 /tmp/etl_run.log

# Dọn dẹp sau khi xong
kubectl delete all -n spark-etl
```

### 3. Xử lý Schema Drift

Khi Spark báo lỗi `Parquet column cannot be converted: Expected STRING, Found DOUBLE`:

```bash
# Scan toàn bộ Silver layer, tìm file schema sai
python scripts/scan_silver_schemas.py --topic klines --out /tmp/klines_scan.csv

# Rewrite in-place trên MinIO: ép DOUBLE → STRING
python scripts/rewrite_mixed_parquet.py --input /tmp/klines_scan.csv
```

### 4. Khởi động Web Dashboard (local)

```bash
# Backend
cd full-stack/BACKEND
npm install && npm run dev

# Frontend
cd full-stack/FRONTEND
npm install && npm run dev
```

---

## Biến môi trường

Sao chép `.env.example` thành `.env`:

```env
BINANCE_API_KEY=your_api_key_here
BINANCE_SECRET_KEY=your_secret_key_here
```

Kubernetes credentials qua `k8s/secret.yaml.template`:
- `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`
- `JDBC_USER`, `JDBC_PASSWORD`

---

*Phiên bản hiện tại: **v1.4.7 — Phase B: Aggressive Performance Tuning***
