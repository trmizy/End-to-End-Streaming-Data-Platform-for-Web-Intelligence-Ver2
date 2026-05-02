#!/bin/bash
# ============================================================================
# Chạy Java MapReduce Pipeline (Ver2PipelineRunner)
# ============================================================================

set -e  # Exit on error

HADOOP_HOME=${HADOOP_HOME:-/opt/hadoop}
JAR_PATH="d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\target\mapreduce-full-parity-java-1.0.0.jar"

# PostgreSQL configuration
export PGHOST=${PGHOST:-localhost}
export PGPORT=${PGPORT:-5432}
export PGDATABASE=${PGDATABASE:-crypto_dw}
export PGUSER=${PGUSER:-dwuser}
export PGPASSWORD=${PGPASSWORD:-dwpassword}

# HDFS paths
export HDFS_KLINES_BASE=${HDFS_KLINES_BASE:-/data/klines}
export HDFS_TRADES_BASE=${HDFS_TRADES_BASE:-/data/trades}
export HDFS_TICKER_BASE=${HDFS_TICKER_BASE:-/data/ticker_24h}
export HDFS_STAGING=${HDFS_STAGING:-/data/staging}
export HDFS_OUTPUT=${HDFS_OUTPUT:-/data/output_java}

echo "========================================================================="
echo "Ver2PipelineRunner - Hadoop MapReduce ETL Pipeline"
echo "========================================================================="
echo ""
echo "📊 Configuration:"
echo "  PGHOST:              $PGHOST"
echo "  PGDATABASE:          $PGDATABASE"
echo "  HDFS_KLINES_BASE:    $HDFS_KLINES_BASE"
echo "  HDFS_TRADES_BASE:    $HDFS_TRADES_BASE"
echo "  HDFS_TICKER_BASE:    $HDFS_TICKER_BASE"
echo "  HDFS_OUTPUT:         $HDFS_OUTPUT"
echo ""

# Step 1: Check if JAR exists
if [ ! -f "$JAR_PATH" ]; then
    echo "❌ JAR file not found: $JAR_PATH"
    echo ""
    echo "Build JAR first:"
    echo "  cd d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java"
    echo "  mvn clean package -DskipTests"
    exit 1
fi

echo "✓ JAR file found"
echo ""

# Step 2: Check HDFS connectivity
echo "🔍 Checking HDFS connectivity..."
if ! hdfs dfs -ls /data > /dev/null 2>&1; then
    echo "⚠ WARNING: Cannot connect to HDFS. Make sure Hadoop is running."
    read -p "Continue anyway? (yes/no): " ans
    if [ "$ans" != "yes" ]; then
        exit 1
    fi
fi
echo "✓ HDFS accessible"
echo ""

# Step 3: Check PostgreSQL connectivity
echo "🔍 Checking PostgreSQL connectivity..."
if ! psql -h "$PGHOST" -U "$PGUSER" -d "$PGDATABASE" -c "SELECT 1;" > /dev/null 2>&1; then
    echo "⚠ WARNING: Cannot connect to PostgreSQL"
    read -p "Continue anyway? (yes/no): " ans
    if [ "$ans" != "yes" ]; then
        exit 1
    fi
fi
echo "✓ PostgreSQL accessible"
echo ""

# Step 4: Run MapReduce Pipeline
echo "🚀 Starting MapReduce Pipeline..."
echo ""

start_time=$(date +%s)

hadoop jar "$JAR_PATH"

end_time=$(date +%s)
elapsed=$((end_time - start_time))

echo ""
echo "========================================================================="
echo "✓ Pipeline completed successfully!"
echo "  Elapsed time: $elapsed seconds ($(($elapsed / 60)) min $(($elapsed % 60)) sec)"
echo ""
echo "📁 Output location: $HDFS_OUTPUT"
echo ""
echo "Check results:"
echo "  hdfs dfs -ls $HDFS_OUTPUT/"
echo "  hdfs dfs -cat $HDFS_OUTPUT/mart_top_coins_mr/part-r-*"
echo ""
echo "Check database:"
echo "  psql -h $PGHOST -U $PGUSER -d $PGDATABASE -c \"SELECT * FROM mart_top_coins LIMIT 10;\""
echo "========================================================================="
