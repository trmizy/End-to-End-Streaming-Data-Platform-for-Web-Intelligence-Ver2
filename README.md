# CryptoDW — Hệ thống Data Warehouse Crypto thời gian thực

## Tổng quan

**CryptoDW** là hệ thống **Data Warehouse** được thiết kế để thu thập và phân tích dữ liệu thị trường tiền điện tử từ sàn Binance cho **100 cặp giao dịch USDT có thanh khoản cao nhất**. Hệ thống tập trung vào tối ưu hóa hiệu năng xử lý dữ liệu lớn (Big Data Benchmarking), triển khai trên cụm **Kubernetes K3s** gồm 1 control plane và 3 worker node. Phiên bản hiện tại (`v1.5.0-csv-bench`) được tối ưu để xử lý batch trực tiếp từ CSV nhằm so sánh hiệu năng giữa Spark và Hadoop.

---

## Công nghệ sử dụng

| Thành phần | Công nghệ | Vai trò |
|---|---|---|
| **Ingestion** | Python asyncio + aiohttp + websockets | Thu thập dữ liệu từ Binance REST API và WebSocket |
| **Message Broker** | Redpanda (Kafka-compatible) | Hàng đợi trung gian (dùng cho luồng Streaming) |
| **Data Lake** | MinIO — S3-compatible (3 pods) | Lưu trữ dữ liệu CSV thô (DATA_SPLIT) |
| **Compute Engine** | Apache Spark 3.5.4 | ETL batch xử lý CSV trực tiếp trên Kubernetes |
| **Data Warehouse** | PostgreSQL 16 | Gold layer — dữ liệu sẵn sàng cho phân tích |
| **Orchestration** | Kubernetes K3s | Quản lý Spark Driver/Executor pods |
| **Backend API** | Node.js + Express + Prisma | REST API phục vụ dữ liệu từ PostgreSQL |
| **Frontend** | React 19 + Vite + TailwindCSS | Dashboard trực quan hóa dữ liệu |
| **Benchmarking** | Spark vs Hadoop MapReduce | So sánh hiệu năng xử lý trên cùng tập dữ liệu |

---

## Kiến trúc tổng thể

![alt text](image.png)

---

## Luồng dữ liệu chi tiết

### Giai đoạn 1 — Thu thập dữ liệu (Ingestion)

Dữ liệu được thu thập từ Binance qua 2 phương thức:
- **Batch (Backfill)**: Dùng REST API tải dữ liệu lịch sử (Klines 1m, AggTrades) và lưu trực tiếp dưới dạng **CSV** vào MinIO (`DATA_SPLIT/`).
- **Real-time**: Dùng WebSocket để bắt các biến động thị trường tức thời.

---

### Giai đoạn 2 — Data Storage (MinIO)

Dữ liệu thô được lưu trữ tập trung tại MinIO để phục vụ việc tính toán song song:
- **Định dạng**: CSV (Comma Separated Values).
- **Phân vùng (Splitting)**: Dữ liệu được chia thành các tập nhỏ (`100MB`, `500MB`, `1GB`, `2GB`) để thực hiện Benchmarking hiệu năng giữa các công nghệ xử lý.

---

### Giai đoạn 3 — ETL Pipeline (Spark & Hadoop Benchmarking)

Hệ thống hỗ trợ cả hai công nghệ xử lý dữ liệu lớn để so sánh hiệu năng:

#### Spark on Kubernetes
Sử dụng Spark Job chạy trên K8s với 6 Stage chính:
1.  **etl_dim_symbols.py**: Khởi tạo danh mục các cặp giao dịch.
2.  **etl_klines.py**: Đọc CSV từ MinIO, thực hiện chuẩn hóa kiểu dữ liệu và ghi vào PostgreSQL.
3.  **etl_klines_resample.py**: Gộp nến 1m thành các khung thời gian lớn hơn (5m, 1h, 1d).
4.  **etl_trades.py**: Tính toán các chỉ số giao dịch và phát hiện dòng tiền lớn (Whale Detection).
5.  **etl_ticker_24h.py**: Xử lý biến động giá trong 24h.
6.  **analysis_top_coins.py**: Tính toán điểm số (Score) để xếp hạng Top 10 đồng coin tiềm năng.

#### Hadoop MapReduce
Triển khai các tác vụ MapReduce tương đương để xử lý tập dữ liệu CSV nhằm đo lường sự khác biệt về thời gian thực thi so với Spark.

---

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

**Backend** (`big-data-ui/BACKEND/`) — Node.js + Express + Prisma ORM:
- REST endpoints: `/klines/:symbol/:interval`, `/ticker/:symbol`, `/top-coins`, `/trade-metrics`
- Prisma tự đồng bộ schema với PostgreSQL DDL
- Chạy trong container, đọc read-only từ PostgreSQL

**Frontend** (`big-data-ui/FRONTEND/`) — React 19 + Vite + TailwindCSS:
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
| control1 | 8.7 GB | 4 | Master + Spark Driver + postgreSQL |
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
├── BINANCE-DATA-1M-RESTAPI/         # === Ingestion & Processing (Production) ===
│   ├── main.py                      # Entry point — Producer (REST API)
│   ├── rest_collector.py            # Binance REST client (backfill)
│   ├── ws_collector.py              # WebSocket client (real-time)
│   ├── config.py                    # Cấu hình tập trung
│   ├── requirements.txt             # Python dependencies
│   ├── spark_processing/            # Spark ETL (Production Docker Image)
│   │   ├── jobs/                    # 6-stage ETL pipeline
│   │   └── build_and_push.sh
│   ├── k8s/                         # Kubernetes Manifests
│   └── benchmark/                   # Benchmarking scripts
│
├── big-data-ui/                     # === Web Dashboard (Fullstack) ===
│   ├── BACKEND/                     # Node.js + Express + Prisma ORM
│   └── FRONTEND/                    # React 19 + Vite + TailwindCSS
│
├── DATA-ANALYZING_VISUALIZING/      # === Analytics & Charts ===
│   ├── T1/                          # Task 1: Upload & Visualization
│   ├── T2/                          # Task 2: ETL Performance & Speedup
│   └── visualize.py                 # Script vẽ biểu đồ tổng hợp
│
├── hadoop/                          # === Hadoop MapReduce Implementation ===
│
├── Kubernate/                       # === Infrastructure & Cluster Setup ===
│   ├── 01-setup-control.sh
│   ├── 02-setup-worker.sh
│   └── node control/
│
├── infra/                           # === Network & Bridge Net Configuration ===
│
├── postgres/
│   └── init.sql                     # DDL: 6 bảng Gold layer
│
├── spark_processing/                # (Mirror/Shortcut cho Spark jobs)
├── DATA_DICTIONARY.md               # Mô tả chi tiết các trường dữ liệu
├── .env                             # Cấu hình biến môi trường
├── .gitignore                       # Danh sách file bỏ qua
└── README.md
```
