# ============================================================================
# Chạy Java MapReduce Pipeline (Ver2PipelineRunner) - Windows PowerShell
# ============================================================================

$ErrorActionPreference = "Stop"

# Paths
$JAR_PATH = "d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\target\mapreduce-full-parity-java-1.0.0.jar"
$HADOOP_HOME = $env:HADOOP_HOME -ne "" ? $env:HADOOP_HOME : "/opt/hadoop"

# PostgreSQL configuration
$env:PGHOST = $env:PGHOST -ne "" ? $env:PGHOST : "100.116.75.54"
$env:PGPORT = $env:PGPORT -ne "" ? $env:PGPORT : "5432"
$env:PGDATABASE = $env:PGDATABASE -ne "" ? $env:PGDATABASE : "crypto_dw"
$env:PGUSER = $env:PGUSER -ne "" ? $env:PGUSER : "dwuser"
$env:PGPASSWORD = $env:PGPASSWORD -ne "" ? $env:PGPASSWORD : "dwpassword"

# HDFS paths
$env:HDFS_KLINES_BASE = $env:HDFS_KLINES_BASE -ne "" ? $env:HDFS_KLINES_BASE : "/data/klines"
$env:HDFS_TRADES_BASE = $env:HDFS_TRADES_BASE -ne "" ? $env:HDFS_TRADES_BASE : "/data/trades"
$env:HDFS_TICKER_BASE = $env:HDFS_TICKER_BASE -ne "" ? $env:HDFS_TICKER_BASE : "/data/ticker_24h"
$env:HDFS_STAGING = $env:HDFS_STAGING -ne "" ? $env:HDFS_STAGING : "/data/staging"
$env:HDFS_OUTPUT = $env:HDFS_OUTPUT -ne "" ? $env:HDFS_OUTPUT : "/data/output_java"

Write-Host "=========================================================================" -ForegroundColor Cyan
Write-Host "Ver2PipelineRunner - Hadoop MapReduce ETL Pipeline" -ForegroundColor Cyan
Write-Host "=========================================================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Configuration:" -ForegroundColor Yellow
Write-Host "  PGHOST:              $($env:PGHOST)"
Write-Host "  PGDATABASE:          $($env:PGDATABASE)"
Write-Host "  HDFS_KLINES_BASE:    $($env:HDFS_KLINES_BASE)"
Write-Host "  HDFS_TRADES_BASE:    $($env:HDFS_TRADES_BASE)"
Write-Host "  HDFS_TICKER_BASE:    $($env:HDFS_TICKER_BASE)"
Write-Host "  HDFS_OUTPUT:         $($env:HDFS_OUTPUT)"
Write-Host ""

# Step 1: Check if JAR exists
if (-not (Test-Path $JAR_PATH)) {
    Write-Host "ERROR: JAR file not found!" -ForegroundColor Red
    Write-Host "Path: $JAR_PATH" -ForegroundColor Red
    Write-Host ""
    Write-Host "Build JAR first:" -ForegroundColor Yellow
    Write-Host "  cd 'd:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java'" -ForegroundColor Yellow
    Write-Host "  mvn clean package -DskipTests" -ForegroundColor Yellow
    exit 1
}

Write-Host "✓ JAR file found" -ForegroundColor Green
Write-Host ""

# Step 2: Run MapReduce Pipeline
Write-Host "Starting MapReduce Pipeline..." -ForegroundColor Yellow
Write-Host ""

$startTime = Get-Date

try {
    hadoop jar $JAR_PATH
}
catch {
    Write-Host "ERROR: Pipeline execution failed!" -ForegroundColor Red
    Write-Host $_.Exception.Message
    exit 1
}

$endTime = Get-Date
$elapsed = ($endTime - $startTime).TotalSeconds

Write-Host ""
Write-Host "=========================================================================" -ForegroundColor Cyan
Write-Host "Pipeline completed successfully!" -ForegroundColor Green
Write-Host "  Elapsed time: $([int]$elapsed) seconds ($(([int]$elapsed / 60)) min $(([int]$elapsed % 60)) sec)" -ForegroundColor Green
Write-Host ""
Write-Host "Output location: $($env:HDFS_OUTPUT)" -ForegroundColor Cyan
Write-Host ""
Write-Host "Check results:" -ForegroundColor Yellow
Write-Host "  hdfs dfs -ls $($env:HDFS_OUTPUT)/" -ForegroundColor Cyan
Write-Host "  hdfs dfs -cat $($env:HDFS_OUTPUT)/mart_top_coins_mr/part-r-*" -ForegroundColor Cyan
Write-Host ""
Write-Host "Check database:" -ForegroundColor Yellow
Write-Host "  psql -h $($env:PGHOST) -U $($env:PGUSER) -d $($env:PGDATABASE) -c `"SELECT * FROM mart_top_coins LIMIT 10;`"" -ForegroundColor Cyan
Write-Host "=========================================================================" -ForegroundColor Cyan
