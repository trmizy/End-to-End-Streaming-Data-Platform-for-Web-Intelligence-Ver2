"""
Spark Structured Streaming: Redpanda trades → fact_recent_trades (ring buffer)

Luồng:
  Redpanda topic "trades"
    └─ parse JSON
    └─ foreachBatch → INSERT vào fact_recent_trades (ON CONFLICT DO NOTHING)
                    → DELETE trades cũ hơn RECENT_TRADES_KEEP per symbol

Thiết kế ring buffer:
  - Không dùng DELETE mỗi INSERT (quá tốn kém ở row level)
  - foreachBatch micro-batch (trigger 10s): INSERT toàn bộ batch một lần
  - Sau mỗi batch: DELETE WHERE row_number() > RECENT_TRADES_KEEP
  - Bảng fact_recent_trades có UNIQUE(symbol_id, trade_id) → duplicate safe

Message JSON trên topic "trades":
  {
    "symbol_id":     1,
    "trade_id":      6224789916,
    "price":         "75154.28",
    "qty":           "0.00007",
    "quote_qty":     "5.26079960",
    "time":          1776384000042321,   ← Unix microseconds
    "is_buyer_maker": true,
    "is_best_match":  true
  }

Chạy:
  spark-submit \\
    --master local[*] \\
    --packages org.postgresql:postgresql:42.7.3,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 \\
    streaming_trades.py
"""
import os

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    LongType, StringType, BooleanType, TimestampType,
)

from etl_utils import execute_sql

# ── Cấu hình ──────────────────────────────────────────────
REDPANDA_BROKERS      = os.environ.get("KAFKA_BROKERS",       "redpanda.bigdata.svc.cluster.local:9092")
KAFKA_TOPIC           = os.environ.get("KAFKA_TOPIC_TRADES",  "trades")
CHECKPOINT_BASE       = os.environ.get("CHECKPOINT_DIR",      "s3a://spark-checkpoints/trades")
RECENT_TRADES_KEEP    = int(os.environ.get("RECENT_TRADES_KEEP", "50"))
JDBC_URL              = os.environ.get(
    "JDBC_URL",
    "jdbc:postgresql://postgresql-external.bigdata.svc.cluster.local:5432/bigdata_db",
)
JDBC_PROPS = {
    "user":     os.environ.get("JDBC_USER",     "bigdata"),
    "password": os.environ.get("JDBC_PASSWORD", "Bigdata@PG2025"),
    "driver":   "org.postgresql.Driver",
    "batchsize": "5000",
}

# ── Schema JSON message ───────────────────────────────────
_MSG_SCHEMA = StructType([
    StructField("symbol_id",     LongType()),
    StructField("trade_id",      LongType()),
    StructField("price",         StringType()),
    StructField("qty",           StringType()),
    StructField("quote_qty",     StringType()),
    StructField("time",          LongType()),      # Unix microseconds
    StructField("is_buyer_maker", BooleanType()),
    StructField("is_best_match",  BooleanType()),
])

# ── SQL cleanup: giữ RECENT_TRADES_KEEP rows mới nhất mỗi symbol ─
_SQL_TRIM = """
    DELETE FROM fact_recent_trades
    WHERE raw_trade_sk IN (
        SELECT raw_trade_sk FROM (
            SELECT raw_trade_sk,
                   ROW_NUMBER() OVER (
                       PARTITION BY symbol_id
                       ORDER BY trade_time DESC
                   ) AS rn
            FROM fact_recent_trades
        ) ranked
        WHERE rn > {keep}
    )
"""


# ── foreachBatch handler ──────────────────────────────────
def _make_batch_handler(spark):
    def process_batch(batch_df: DataFrame, batch_id: int):
        if batch_df.rdd.isEmpty():
            return

        # Chuẩn bị đúng schema của fact_recent_trades
        rows = (
            batch_df
            .select(
                F.col("symbol_id").cast("bigint"),
                F.col("trade_id").cast("bigint"),
                # time là Unix microseconds → /1e6 → timestamp
                (F.col("time").cast("bigint") / 1_000_000).cast("timestamp").alias("trade_time"),
                F.col("price").cast("decimal(30,12)"),
                F.col("qty").cast("decimal(30,12)").alias("qty_base"),
                F.col("quote_qty").cast("decimal(30,12)"),
                F.col("is_buyer_maker"),
                F.col("is_best_match"),
                F.current_timestamp().alias("ingested_at"),
            )
            .filter(
                F.col("symbol_id").isNotNull() &
                F.col("trade_id").isNotNull() &
                F.col("trade_time").isNotNull()
            )
        )

        # INSERT — ON CONFLICT DO NOTHING via staging + SQL
        staging = "staging_stream_recent_trades"
        rows.write.jdbc(JDBC_URL, staging, mode="overwrite", properties=JDBC_PROPS)

        execute_sql(spark, JDBC_URL, JDBC_PROPS, f"""
            INSERT INTO fact_recent_trades (
                symbol_id, trade_id, trade_time, price, qty_base,
                quote_qty, is_buyer_maker, is_best_match, ingested_at
            )
            SELECT
                symbol_id, trade_id, trade_time, price, qty_base,
                quote_qty, is_buyer_maker, is_best_match, ingested_at
            FROM {staging}
            ON CONFLICT (symbol_id, trade_id) DO NOTHING
        """)
        execute_sql(spark, JDBC_URL, JDBC_PROPS, f"DROP TABLE IF EXISTS {staging}")

        # Trim ring buffer: giữ tối đa RECENT_TRADES_KEEP rows / symbol
        execute_sql(spark, JDBC_URL, JDBC_PROPS, _SQL_TRIM.format(keep=RECENT_TRADES_KEEP))

        row_count = batch_df.count()
        print(f"[stream_trades] batch {batch_id}: {row_count} trades → trimmed to {RECENT_TRADES_KEEP}/symbol")

    return process_batch


# ── Main ───────────────────────────────────────────────────
def main():
    spark = (
        SparkSession.builder
        .appName("CryptoDW-TradeStreaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", REDPANDA_BROKERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", "5000")   # ~50 trades/symbol/batch
        .load()
    )

    df_trades = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), _MSG_SCHEMA).alias("d"))
        .select("d.*")
        .filter(F.col("symbol_id").isNotNull() & F.col("trade_id").isNotNull())
    )

    query = (
        df_trades.writeStream
        .outputMode("append")
        .foreachBatch(_make_batch_handler(spark))
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", CHECKPOINT_BASE)
        .start()
    )

    print(f"[stream_trades] Started — topic={KAFKA_TOPIC}, keep={RECENT_TRADES_KEEP}/symbol")
    query.awaitTermination()


if __name__ == "__main__":
    main()
