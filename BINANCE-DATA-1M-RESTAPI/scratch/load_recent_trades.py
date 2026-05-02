#!/usr/bin/env python3
"""
load_recent_trades.py
Đọc trades CSV từ MinIO → ghi N trades gần nhất/symbol vào fact_recent_trades.

Chạy được trên cả Windows và control1 (Linux).

Chạy:
  python load_recent_trades.py
  python load_recent_trades.py --dataset 4GB --keep 100

Yêu cầu: boto3, psycopg2-binary
"""
import argparse
import csv
import datetime
import io
import os
import re
import sys
import time

import boto3
import psycopg2
import psycopg2.extras
from botocore.config import Config

# ── Config (override bằng env vars hoặc --args) ────────────────────────────────
MINIO_ENDPOINT   = os.environ.get("MINIO_ENDPOINT",   "192.168.137.10:30900")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "Bigdata@MinIO2025")
MINIO_BUCKET     = os.environ.get("MINIO_BUCKET",     "binance")

PG_HOST     = os.environ.get("PG_HOST",     "192.168.137.10")
PG_PORT     = int(os.environ.get("PG_PORT", "30432"))
PG_DBNAME   = os.environ.get("PG_DBNAME",   "crypto_dw")
PG_USER     = os.environ.get("PG_USER",     "dwuser")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "dwpassword")

# Regex nhận diện file trades (benchmark flat layout)
# trades_BTCUSDT_30d.csv  hoặc  BTCUSDT-trades-2024-01-01.csv
_RE_FLAT   = re.compile(r"^trades_([A-Z0-9]+)_\d+d\.csv$",    re.IGNORECASE)
_RE_LEGACY = re.compile(r"^([A-Z0-9]+)-trades-[\d-]+\.csv$",  re.IGNORECASE)

DDL = """
CREATE TABLE IF NOT EXISTS fact_recent_trades (
    raw_trade_sk   BIGSERIAL       PRIMARY KEY,
    symbol_id      BIGINT          NOT NULL,
    trade_id       BIGINT          NOT NULL,
    trade_time     TIMESTAMP       NOT NULL,
    price          DECIMAL(30,12)  NOT NULL,
    qty_base       DECIMAL(30,12)  NOT NULL,
    quote_qty      DECIMAL(30,12),
    is_buyer_maker BOOLEAN,
    is_best_match  BOOLEAN,
    ingested_at    TIMESTAMP       DEFAULT NOW(),
    CONSTRAINT uq_recent_trades UNIQUE (symbol_id, trade_id),
    CONSTRAINT fk_recent_symbol FOREIGN KEY (symbol_id)
        REFERENCES dim_symbols(symbol_id)
);
CREATE INDEX IF NOT EXISTS idx_recent_trades_lookup
    ON fact_recent_trades (symbol_id, trade_time DESC);
"""


# ── MinIO ──────────────────────────────────────────────────────────────────────

def make_s3():
    return boto3.client(
        "s3",
        endpoint_url=f"http://{MINIO_ENDPOINT}",
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(
            signature_version="s3v4",
            connect_timeout=10,
            read_timeout=120,
        ),
    )


def list_datasets(s3):
    resp = s3.list_objects_v2(Bucket=MINIO_BUCKET, Prefix="DATA_SPLIT/", Delimiter="/")
    prefixes = resp.get("CommonPrefixes", [])
    return [p["Prefix"].rstrip("/").split("/")[-1] for p in prefixes]


def _size_key(name):
    m = re.match(r"(\d+)(MB|GB)", name.upper())
    if not m:
        return (2, 0)
    val, unit = int(m.group(1)), m.group(2)
    return (1, val if unit == "MB" else val * 1024)


def list_trade_keys(s3, dataset):
    """Trả về list (key, symbol_code) cho toàn bộ trades CSV trong dataset."""
    prefix = f"DATA_SPLIT/{dataset}/"
    pager = s3.get_paginator("list_objects_v2")
    results = []
    for page in pager.paginate(Bucket=MINIO_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key   = obj["Key"]
            fname = key.split("/")[-1]
            m = _RE_FLAT.match(fname) or _RE_LEGACY.match(fname)
            if m:
                results.append((key, m.group(1).upper()))
    return results


def read_csv_s3(s3, key):
    resp = s3.get_object(Bucket=MINIO_BUCKET, Key=key)
    body = resp["Body"].read().decode("utf-8", errors="replace")
    return list(csv.DictReader(io.StringIO(body)))


# ── PostgreSQL ─────────────────────────────────────────────────────────────────

def pg_connect():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DBNAME, user=PG_USER, password=PG_PASSWORD,
        connect_timeout=15,
    )


def ensure_table(conn):
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()


def load_symbol_map(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT symbol_code, symbol_id FROM dim_symbols")
        return {row[0]: row[1] for row in cur.fetchall()}


def insert_trades(conn, rows):
    if not rows:
        return 0
    sql = """
        INSERT INTO fact_recent_trades
            (symbol_id, trade_id, trade_time, price, qty_base,
             quote_qty, is_buyer_maker, is_best_match)
        VALUES %s
        ON CONFLICT (symbol_id, trade_id) DO NOTHING
    """
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, sql, rows, page_size=500)
    conn.commit()
    return len(rows)


# ── Parse ──────────────────────────────────────────────────────────────────────

def _bool(val):
    return str(val).strip().lower() in ("true", "1", "yes")


def parse_row(raw, symbol_id):
    """
    CSV columns: trade_id, price, qty, quote_qty, time(µs), is_buyer_maker, is_best_match
    Trả về tuple cho psycopg2, hoặc None nếu lỗi.
    """
    try:
        time_us    = int(raw.get("time", 0))
        trade_time = datetime.datetime.utcfromtimestamp(time_us / 1_000_000)
        return (
            symbol_id,
            int(raw["trade_id"]),
            trade_time,
            raw["price"],
            raw["qty"],                          # qty_base
            raw.get("quote_qty") or None,
            _bool(raw.get("is_buyer_maker", False)),
            _bool(raw.get("is_best_match",  True)),
        )
    except Exception:
        return None


# ── Main ───────────────────────────────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(description="Load recent trades từ MinIO → fact_recent_trades")
    p.add_argument("--dataset", default=None,
                   help="Tên dataset (vd: 4GB). Mặc định: dataset lớn nhất trên MinIO")
    p.add_argument("--keep", type=int, default=50,
                   help="Số trades gần nhất mỗi symbol (default: 50)")
    return p.parse_args()


def main():
    args = parse_args()
    t0   = time.monotonic()

    print(f"\n{'='*62}")
    print(f"  load_recent_trades.py")
    print(f"  MinIO : {MINIO_ENDPOINT}  bucket={MINIO_BUCKET}")
    print(f"  PG    : {PG_HOST}:{PG_PORT}/{PG_DBNAME}")
    print(f"  keep  : {args.keep} trades/symbol")
    print(f"{'='*62}\n")

    # ── Kết nối ────────────────────────────────────────────────────────────────
    print("[1/5] Ket noi MinIO ...")
    s3 = make_s3()
    try:
        s3.head_bucket(Bucket=MINIO_BUCKET)
        print(f"  -> OK (bucket '{MINIO_BUCKET}' ton tai)")
    except Exception as e:
        print(f"  -> FAILED: {e}")
        sys.exit(1)

    print("[2/5] Ket noi PostgreSQL ...")
    conn = pg_connect()
    ensure_table(conn)
    print("  -> fact_recent_trades table san sang")

    sym_map = load_symbol_map(conn)
    print(f"  -> {len(sym_map)} symbols trong dim_symbols")
    if not sym_map:
        print("  [ERROR] dim_symbols trong — chay ETL batch truoc!")
        sys.exit(1)

    # ── Chọn dataset ───────────────────────────────────────────────────────────
    datasets = sorted(list_datasets(s3), key=_size_key, reverse=True)
    if not datasets:
        print("[ERROR] Khong tim thay dataset nao tren MinIO (DATA_SPLIT/)")
        sys.exit(1)

    if args.dataset:
        dataset = args.dataset
        if dataset not in datasets:
            print(f"[ERROR] Dataset '{dataset}' khong co tren MinIO. Co the: {datasets}")
            sys.exit(1)
    else:
        dataset = datasets[0]

    print(f"\n[3/5] Dataset: {dataset}  (datasets tren MinIO: {datasets})")

    # ── List trade files ───────────────────────────────────────────────────────
    print(f"\n[4/5] List trades CSV trong DATA_SPLIT/{dataset}/ ...")
    trade_keys = list_trade_keys(s3, dataset)
    print(f"  -> {len(trade_keys)} files trades CSV")
    if not trade_keys:
        print("  [ERROR] Khong tim thay file trades CSV nao")
        sys.exit(1)

    # ── Đọc + insert ───────────────────────────────────────────────────────────
    print(f"\n[5/5] Doc CSV → insert vao fact_recent_trades ...")
    total_files    = len(trade_keys)
    total_inserted = 0
    skipped        = []
    errors         = []

    for i, (key, symbol_code) in enumerate(sorted(trade_keys, key=lambda x: x[1]), 1):
        symbol_id = sym_map.get(symbol_code)
        if symbol_id is None:
            skipped.append(symbol_code)
            continue

        try:
            raw_rows = read_csv_s3(s3, key)
        except Exception as e:
            errors.append(f"{symbol_code}: {e}")
            print(f"  [{i:3d}/{total_files}] {symbol_code:<12} ERROR doc CSV: {e}")
            continue

        # Sort by time DESC → lấy N gần nhất
        try:
            raw_rows.sort(key=lambda r: int(r.get("time", 0)), reverse=True)
        except Exception:
            pass
        raw_rows = raw_rows[:args.keep]

        pg_rows = [parse_row(r, symbol_id) for r in raw_rows]
        pg_rows = [r for r in pg_rows if r is not None]

        n = insert_trades(conn, pg_rows)
        total_inserted += n
        print(f"  [{i:3d}/{total_files}] {symbol_code:<12} {len(raw_rows):>4} trades "
              f"→ {n:>4} inserted")

    conn.close()

    # ── Tóm tắt ────────────────────────────────────────────────────────────────
    elapsed = time.monotonic() - t0
    print(f"\n{'='*62}")
    print(f"  HOAN TAT trong {elapsed:.1f}s")
    print(f"  Tong rows inserted : {total_inserted}")
    print(f"  Files xu ly        : {total_files - len(skipped) - len(errors)}/{total_files}")
    if skipped:
        print(f"  Skip (khong co trong dim_symbols): {skipped}")
    if errors:
        print(f"  Errors: {errors}")
    print(f"{'='*62}\n")


if __name__ == "__main__":
    main()
