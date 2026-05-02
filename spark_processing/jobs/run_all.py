"""
Orchestrator: chạy toàn bộ ETL + Analytics theo thứ tự

  1. dim_symbols          (phải chạy trước để có symbol_id)
  2. fact_klines (1m)     (cache df_1m để resample dùng lại)
  3. fact_klines resample (5m/15m/30m/1h/4h/1d từ df_1m cached)
  4. mart_trade_metrics   (money_flow + whale signals per symbol; MinIO giữ raw)
  5. fact_ticker_24h_snapshots
  6. analysis_top_coins   (top 10 dài hạn → mart_top_coins)

Chạy qua spark-submit:
  spark-submit --packages org.postgresql:postgresql:42.7.3 \\
               --py-files etl_utils.py,etl_dim_symbols.py,... \\
               run_all.py

Env var:
  ETL_SKIP_PG_WRITE=true  → bỏ qua JDBC write cho fact/mart tables (chỉ đo Spark time)
                            sym_map được truyền in-memory từ dim_symbols → stages sau
                            không cần đọc lại từ PostgreSQL trống.
  ETL_SKIP_PG_WRITE=false → ghi toàn bộ vào PostgreSQL như bình thường (default)
"""
import os
import sys
import time

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(__file__))

SKIP_PG_WRITE = os.environ.get("ETL_SKIP_PG_WRITE", "false").strip().lower() == "true"

# Accumulator cho thời gian ghi PostgreSQL (mutable closure)
_pg_write_sec = [0.0]

if SKIP_PG_WRITE:
    # ── Thay JDBC write bằng count() để chỉ đo Spark processing ─────────────
    from pyspark.sql import DataFrameWriter

    _SKIP_PREFIXES = ("fact_", "mart_", "staging_")
    _orig_jdbc = DataFrameWriter.jdbc

    def _spark_only_jdbc(self, url, table, mode=None, properties=None):
        if any(table.startswith(p) for p in _SKIP_PREFIXES):
            cnt = self._df.count()
            print(f"[SKIP-PG] {table}: {cnt:,} rows computed, JDBC write skipped")
        else:
            _orig_jdbc(self, url, table, mode=mode, properties=properties)

    DataFrameWriter.jdbc = _spark_only_jdbc
    print("[SKIP-PG] ETL_SKIP_PG_WRITE=true — fact/mart JDBC writes disabled")

    # Patch execute_sql để bỏ TRUNCATE/UPSERT cho fact/mart/staging
    import etl_utils as _etl_utils
    _orig_execute_sql = _etl_utils.execute_sql

    def _spark_only_execute_sql(spark, jdbc_url, jdbc_props, sql):
        s = sql.upper()
        if any(t in s for t in ("FACT_", "MART_", "STAGING_")):
            return
        _orig_execute_sql(spark, jdbc_url, jdbc_props, sql)

    _etl_utils.execute_sql = _spark_only_execute_sql

else:
    # ── Ghi PostgreSQL bình thường, nhưng time riêng để tách khỏi Spark time ─
    from pyspark.sql import DataFrameWriter

    _orig_jdbc = DataFrameWriter.jdbc

    def _timed_jdbc(self, url, table, mode=None, properties=None):
        t0 = time.time()
        _orig_jdbc(self, url, table, mode=mode, properties=properties)
        elapsed = time.time() - t0
        _pg_write_sec[0] += elapsed
        print(f"[PG-WRITE] {table}: {elapsed:.1f}s (tổng PG: {_pg_write_sec[0]:.1f}s)")

    DataFrameWriter.jdbc = _timed_jdbc
    print("[PG-WRITE] ETL_SKIP_PG_WRITE=false — ghi PostgreSQL, tách thời gian PG")

import etl_dim_symbols
import etl_klines
import etl_klines_resample
import etl_trades
import etl_ticker_24h
import analysis_top_coins


def main():
    t_total = time.time()

    spark = (
        SparkSession.builder
        .appName("CryptoDW-Spark-ETL-v1.5.0-csv-bench")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    jdbc_url = os.environ.get("JDBC_URL",      "jdbc:postgresql://localhost:5432/crypto_dw")
    jdbc_props = {
        "user":     os.environ.get("JDBC_USER",     "dwuser"),
        "password": os.environ.get("JDBC_PASSWORD", "dwpassword"),
        "driver":   "org.postgresql.Driver",
    }
    data_base_path = os.environ.get("DATA_BASE_PATH", "/opt/test_data")

    print("=" * 60)
    print(f"JDBC  : {jdbc_url}")
    print(f"Data  : {data_base_path}")
    print("=" * 60)

    print("\n>>> [1/6] dim_symbols — BẮT ĐẦU")
    sym_map_cache = etl_dim_symbols.run(spark, jdbc_url, jdbc_props, data_base_path)

    # SKIP_PG=true: truyền sym_map in-memory để stages sau bỏ qua PG read (PG đang trống)
    # SKIP_PG=false: truyền None → stages tự đọc real IDs từ PG sau khi dim_symbols đã ghi
    sym_map_pass = sym_map_cache if SKIP_PG_WRITE else None

    print("\n>>> [2/6] fact_klines (1m) — BẮT ĐẦU")
    df_1m = etl_klines.run(spark, jdbc_url, jdbc_props, data_base_path, sym_map=sym_map_pass)

    print("\n>>> [3/6] fact_klines resample (5m/15m/30m/1h/4h/1d) — BẮT ĐẦU")
    etl_klines_resample.run(spark, jdbc_url, jdbc_props, df_1m=df_1m)
    if df_1m:
        df_1m.unpersist()

    print("\n>>> [4/6] mart_trade_metrics (money flow + whale signals) — BẮT ĐẦU")
    etl_trades.run(spark, jdbc_url, jdbc_props, data_base_path, sym_map=sym_map_pass)

    print("\n>>> [5/6] fact_ticker_24h_snapshots — BẮT ĐẦU")
    etl_ticker_24h.run(spark, jdbc_url, jdbc_props, data_base_path, sym_map=sym_map_pass)

    print("\n>>> [6/6] analysis_top_coins (top 10 dài hạn, timeframe=1d) — BẮT ĐẦU")
    if SKIP_PG_WRITE:
        print("[SKIP-PG] Bỏ qua analysis_top_coins (phụ thuộc fact_klines chưa ghi)")
    else:
        analysis_top_coins.run(spark, jdbc_url, jdbc_props)

    total = time.time() - t_total
    spark_only = total - _pg_write_sec[0]
    print("\n" + "=" * 60)
    print("ETL + Analytics hoàn tất.")
    print(f"Tổng thời gian: {total:.1f}s")
    if _pg_write_sec[0] > 0:
        print(f"Thời gian ghi PostgreSQL: {_pg_write_sec[0]:.1f}s")
    print(f"Tổng thời gian xử lý Spark: {spark_only:.1f}s")
    print("=" * 60)
    spark.stop()


if __name__ == "__main__":
    main()
