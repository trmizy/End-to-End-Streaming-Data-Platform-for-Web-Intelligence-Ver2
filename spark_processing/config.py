# ============================================================
# SPARK PROCESSING CONFIG (v1.5.0-csv-bench)
# Specialized for ETL batch processing from MinIO to PostgreSQL
# ============================================================
import os
from pathlib import Path
from dotenv import load_dotenv

# Ưu tiên load file môi trường từ biến ENV_FILE
env_file = os.getenv("ENV_FILE", ".env")
load_dotenv(dotenv_path=env_file)

# ── Storage & Paths ──────────────────────────────────────────────────────────
DATA_DIR = Path("data")
LOG_DIR  = Path("logs")

# ── Duration: 1 day ───────────────────────────────────────────────────────────
STREAM_DURATION_SECONDS = 24 * 60 * 60

# ── Historical klines lookback (129,600 = 90 days × 1440 min at 1m) ───────────
KLINES_LOOKBACK_LIMIT = 129600

# ── Versioning ───────────────────────────────────────────────────────────────
VERSION = "v1.5.0-csv-bench - CSV batch benchmark (flat DATA_SPLIT layout, client mode)"

# ── Diagnostics Toggle ────────────────────────────────────────────────────────
DEBUG_DIAGNOSTIC = os.getenv("DEBUG_DIAGNOSTIC", "false").lower() == "true"

# ── Order book depth levels ───────────────────────────────────────────────────
DEPTH_LEVELS = 20

# ── WebSocket ─────────────────────────────────────────────────────────────────
MAX_STREAMS_PER_CONNECTION = 200   # Binance limit: 1024, dùng 200 để an toàn
WS_RECONNECT_DELAY         = 5     # back-off ban đầu (giây)
WS_MAX_RECONNECTS          = 20

# ── REST concurrency (tránh rate limit 1200 weight/phút) ─────────────────────
REST_CONCURRENCY = 10              # max 10 request REST đồng thời

# ── Periodic REST refresh (giây) ─────────────────────────────────────────────
# ── MinIO Storage (Spark Processing) ──────────────────────────────────────────
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET", "binance")
MINIO_SECURE     = os.getenv("MINIO_SECURE", "false").lower() == "true"

# ── CSV Benchmark layout — mirror local DATA_SPLIT/<size>/ → MinIO raw/<size>/ ──
# Tất cả file CSV nằm phẳng trong cùng một folder; phân biệt qua filename pattern.
PREFIX_CSV_RAW      = os.getenv("MINIO_PREFIX_CSV_RAW", "DATA_SPLIT/2GB/")
CSV_FILENAME_KLINES = "klines_1m_*.csv"      # 1 file per dataset
CSV_FILENAME_TICKER = "ticker_24h_*.csv"     # 1 file per dataset
CSV_GLOB_TRADES     = "trades_*USDT_*d.csv"  # N files per dataset (1 Aper symbol); excludes metadata files like trades_symbols_matched.csv

SPARK_APP_NAME   = os.getenv("SPARK_APP_NAME", "CryptoDW-Spark-ETL-v1.5.0-csv-bench")

def now_iso():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()
