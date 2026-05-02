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

![alt text](image.png)

---

## Luồng dữ liệu chi tiết

### Giai đoạn 1 — Thu thập dữ liệu (Ingestion)

**Producer (`main.py`)** thực hiện 2 pha:

**Bootstrap Phase** — Backfill lịch sử qua Binance REST API:
- **90 ngày nến 1m** (129,600 nến/symbol × 100 symbol)
- **7 ngày aggTrades** (giao dịch chi tiết cho whale detection)
- **Ticker 24h** hiện tại (1 request duy nhất, weight 40)
- Rate limit tự động: 1,200 weight/phút — có exponential backoff khi nhận 429/5xx
=> Lưu về hết dưới dạng csv.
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

### Giai đoạn 4 — Serving Layer (PostgreSQL 16)

| Bảng | Loại | Grain | Chiến lược ghi |
|---|---|---|---|
| `dim_symbols` | Dimension | 1 row / symbol | UPSERT |
| `fact_klines` | Fact | 1 row / (symbol, interval, open_time) | UPSERT |
| `fact_ticker_24h_snapshots` | Fact | 1 row / (symbol, hour) | UPSERT |
| `fact_recent_trades` | Fact | 1 row / trade | Streaming append |
| `mart_trade_metrics` | Mart | 1 row / symbol | TRUNCATE + INSERT |
| `mart_top_coins` | Mart | Top 10 / lần chạy | APPEND (lịch sử) |

---

### Giai đoạn 5 — Visualization Layer (Node.js + React)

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
| control1 | 8.7 GB | 5 | Master + Spark Driver + postgreSQL |
| worker1 | 4 GB | 4 | Spark Executor 1 |
| worker2 | 4 GB | 4 | Spark Executor 2 |
| worker3 | 4 GB | 4 | Spark Executor 3 |

### Spark resource allocation

| Pod | RAM | Overhead | CPU |
|---|---|---|---|
| Driver | 2 GB | 512 MB | 1 core |
| Executor × 3 | 1792 MB | 512 MB | 2 cores |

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


## Cấu trúc thư mục

```
BIG-DATA/
├── main.py                          # Entry point — Producer (REST API)
├── redpanda_storage.py              # Kafka producer wrapper
├── rest_collector.py                # Binance REST client (backfill)
├── ws_collector.py                  # WebSocket client (real-time)
├── consumer_to_minio.py             # Consumer: Redpanda → MinIO (Bronze + Silver)
├── silver_schema.py                 # Chuẩn hóa kiểu dữ liệu Parquet
├── s3_utils.py                      # Tiện ích MinIO
├── config.py                        # Cấu hình tập trung (ingestion layer)
├── requirements.txt                 # Python dependencies
├── Dockerfile                       # Root image (legacy)
├── build_and_push.sh                # Build + push image từ root
├── docker-compose.yml               # Local: Redpanda + Console
├── docker-compose.processing.yml    # Local: Spark + PostgreSQL (test)
│
├── spark_processing/                # === Spark ETL — Production Docker Image ===
│   ├── Dockerfile                   # apache/spark:3.5.4 + JARs
│   ├── config.py                    # Spark config (MinIO endpoint, version)
│   ├── build_and_push.sh            # Build + push lên Docker Hub
│   └── jobs/
│       ├── launcher.py              # Preflight audit + orchestration
│       ├── run_all.py               # 6-stage pipeline với timing log
│       ├── etl_utils.py             # SparkSession (S3A, AQE, G1GC)
│       ├── etl_dim_symbols.py       # Stage 1: Symbol dimension
│       ├── etl_klines.py            # Stage 2: Fact klines 1m
│       ├── etl_klines_resample.py   # Stage 3: Resample 1m→5m/15m/30m/1h/4h/1d
│       ├── etl_trades.py            # Stage 4: Trade metrics + whale detection
│       ├── etl_ticker_24h.py        # Stage 5: Ticker 24h snapshots
│       ├── analysis_top_coins.py    # Stage 6: Top 10 scoring + signals
│       ├── streaming_klines.py      # Spark Structured Streaming (Redpanda → PG)
│       ├── fast_ping_minio.py       # Kiểm tra kết nối MinIO nhanh
│       └── test_read_minio.py       # Test đọc Parquet từ MinIO
│
├── spark/                           # === Spark ETL — Development / Local ===
│   └── jobs/                        # (mirror spark_processing/jobs, dùng local[*])
│       ├── launcher.py
│       ├── run_all.py
│       ├── etl_utils.py
│       ├── etl_dim_symbols.py
│       ├── etl_klines.py
│       ├── etl_klines_resample.py
│       ├── etl_trades.py
│       ├── etl_ticker_24h.py
│       ├── analysis_top_coins.py
│       ├── streaming_klines.py
│       ├── fast_ping_minio.py
│       └── test_read_minio.py
│
├── k8s/                             # === Kubernetes Manifests ===
│   ├── job.yaml                     # Spark Job (Driver + Executors)
│   ├── rbac.yaml                    # ServiceAccount + Role cho Spark
│   ├── secret.yaml.template         # Credentials MinIO, PostgreSQL, Binance
│   ├── configmap.yaml               # Biến môi trường (MinIO endpoint, JDBC URL)
│   ├── postgres-stack.yaml          # PostgreSQL StatefulSet + PVC + ClusterIP
│   ├── postgres-nodeport.yaml       # PostgreSQL NodePort (external access)
│   ├── executor-pod-template.yaml   # Tùy chỉnh Executor pod
│   └── spark-operator/              # Spark Operator (alternative deploy)
│       ├── install.sh
│       ├── rbac.yaml
│       └── spark-application.yaml
│
├── postgres/
│   └── init.sql                     # DDL: 6 bảng Gold layer
│
├── full-stack/                      # === Web Dashboard ===
│   ├── BACKEND/                     # Node.js + Express + Prisma ORM
│   │   ├── Dockerfile
│   │   ├── docker-compose.yml
│   │   ├── package.json
│   │   ├── init.sql
│   │   ├── prisma/                  # Prisma schema
│   │   └── src/
│   │       ├── server.js
│   │       ├── config/              # database.js, env.js
│   │       ├── controllers/         # MarketController.js, TopCoinController.js
│   │       ├── repositories/        # MarketRepository.js, TopCoinRepository.js
│   │       ├── routes/              # marketRoutes.js, topCoinRoutes.js
│   │       └── services/            # MarketService.js, TopCoinService.js
│   └── FRONTEND/                    # React 19 + Vite + TailwindCSS
│       ├── index.html
│       ├── vite.config.js
│       ├── tailwind.config.js
│       ├── package.json
│       └── src/
│           ├── App.jsx
│           ├── main.jsx
│           ├── api/                 # marketApi.js
│           └── components/
│               ├── CandlestickChart.jsx   # Canvas chart (lightweight-charts)
│               ├── TopCoinsChart.jsx      # Top 10 coins + signal
│               ├── Ticker24h.jsx
│               ├── TradesList.jsx
│               ├── CoinFilter.jsx
│               ├── IntervalSelector.jsx
│               └── SymbolSelector.jsx
│
├── code-stream/                     # === Tiện ích thu thập lịch sử ===
│   ├── stream_binance.py            # Historical data downloader
│   ├── stream_trades_bulk.py        # Bulk trades downloader
│   └── requirements.txt
│
├── benchmark/                       # === Benchmark Spark vs Hadoop ===
│   ├── BENCHMARK_CRITERIA.md        # Tiêu chí đánh giá
│   ├── run_benchmark.py             # Entry point benchmark
│   ├── bench_etl.py                 # Đo thời gian ETL
│   ├── bench_upload.py              # Đo thời gian upload CSV → MinIO
│   ├── preflight.py                 # Kiểm tra điều kiện trước khi chạy
│   ├── trigger_spark.py             # Kích hoạt Spark Job qua K8s API
│   ├── upload_to_minio.py           # Upload dataset CSV
│   ├── verify.py                    # Xác minh kết quả
│   ├── log_results.py               # Ghi kết quả ra CSV
│   ├── cleanup.py                   # Dọn dẹp sau benchmark
│   ├── run_bench.sh / run_bench.bat # Script chạy benchmark
│   ├── templates/                   # spark_submit_cmd.sh.tpl, executor-pod-template.yaml
│   └── results/                     # checkpoint.json, upload_runs.csv, upload_summary.csv
│
├── scripts/                         # === Công cụ vận hành ===
│   ├── scan_silver_schemas.py       # Phát hiện Parquet schema drift
│   ├── rewrite_mixed_parquet.py     # Sửa DOUBLE→STRING in-place trên MinIO
│   └── setup_control_spark.sh       # Cài đặt Spark trên control node
│
├── hadoop/
│   └── bin/                         # winutils.exe, hadoop.dll (Windows compat)
├── scratch/
│   └── emergency_ingest_v2.py       # Code thử nghiệm
├── DATA_DICTIONARY.md               # Mô tả chi tiết các trường dữ liệu
└── .env.example                     # Template biến môi trường
```

