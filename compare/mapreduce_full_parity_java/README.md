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
