#!/bin/bash
# ============================================================
# MapReduce Benchmark — aligned with Spark/MinIO methodology
#
# Output CSVs mirror Spark team's etl_runs.csv / etl_summary.csv
# for direct side-by-side comparison in research paper.
#
# hadoop_etl_runs.csv columns:
#   dataset, run_number, timestamp_iso, t2_wall_sec,
#   t_compute_sec, pg_write_sec, ping_ms, status, notes
#
# hadoop_etl_summary.csv columns:
#   dataset, runs_ok, avg_t_compute_sec, min_t_compute_sec,
#   max_t_compute_sec, std_t_compute_sec, avg_pg_write_sec
#
# Spark mapping:
#   t2_sec        → t2_wall_sec   (outer bash wall-clock)
#   launcher_sec  → t_compute_sec (Java MR wall-clock, primary metric)
#   pg_write_sec  → pg_write_sec  (run 5 only)
#
# Runs 1-4 : --no-pg  → T_COMPUTE only
# Run  5   : --no-pg  → T_COMPUTE, then TRUNCATE PG → --pg-only → pg_write_sec
# Datasets : 100MB 250MB 500MB 1GB 2GB 4GB
# ============================================================

DATASETS=("100MB" "250MB" "500MB" "1GB" "2GB" "4GB")
RUNS=5

export HADOOP_HOME=/opt/hadoop
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

JAR=/home/hadoop/mapreduce_full_parity_java/target/mapreduce-full-parity-java-1.0.0.jar
MAIN=com.hk2.crypto.ver2.Ver2PipelineRunner

# HDFS NameNode endpoint — equivalent to MinIO endpoint in Spark methodology
HDFS_NN_HOST="192.168.137.20"
HDFS_NN_PORT=9000

# PostgreSQL
PG_HOST="localhost"
PG_USER="dwuser"
PG_DB="crypto_dw"
PG_PASS="dwpassword"

TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RESULTS_DIR=/home/hadoop/benchmark_results
LOG_DIR=$RESULTS_DIR/logs
mkdir -p "$LOG_DIR"

DETAIL_CSV="$RESULTS_DIR/hadoop_etl_runs_${TIMESTAMP}.csv"
SUMMARY_CSV="$RESULTS_DIR/hadoop_etl_summary_${TIMESTAMP}.csv"

# Headers mirror Spark CSV schema
echo "dataset,run_number,timestamp_iso,t2_wall_sec,t_compute_sec,ping_ms,status,notes" > "$DETAIL_CSV"
echo "dataset,runs_ok,avg_t_compute_sec,min_t_compute_sec,max_t_compute_sec,std_t_compute_sec,avg_pg_write_sec" > "$SUMMARY_CSV"

log()  { echo "[$(date '+%Y-%m-%dT%H:%M:%S')] $*"; }
hr()   { echo "========================================================"; }
hr2()  { echo "--------------------------------------------------------"; }

# TCP SYN RTT to HDFS NameNode — mirrors Spark's socket.create_connection()
# 5 samples, 50ms gap, returns mean in ms (3 decimal places)
measure_ping_ms() {
    local sum=0
    for _ in 1 2 3 4 5; do
        local t0 t1 rtt
        t0=$(date +%s%3N)
        timeout 2 bash -c "echo >/dev/tcp/${HDFS_NN_HOST}/${HDFS_NN_PORT}" 2>/dev/null || true
        t1=$(date +%s%3N)
        rtt=$(( t1 - t0 ))
        sum=$(echo "$sum + $rtt" | bc)
        sleep 0.05
    done
    echo "scale=3; $sum / 5" | bc
}

# TRUNCATE fact/mart tables, keep dim_symbols (needed for FK lookup during PG write)
truncate_pg() {
    PGPASSWORD="$PG_PASS" psql -h "$PG_HOST" -U "$PG_USER" -d "$PG_DB" -c "
        TRUNCATE fact_klines, fact_ticker_24h_snapshots,
                 fact_recent_trades, mart_top_coins, mart_trade_metrics
        RESTART IDENTITY CASCADE;
    " 2>/dev/null \
        && log "PG tables truncated (RESTART IDENTITY CASCADE)" \
        || log "WARN: truncate skipped (tables may not exist)"
}

hr
log "BENCHMARK START | $(date)"
log "Datasets  : ${DATASETS[*]}"
log "Runs/ds   : $RUNS  (1-4 = --no-pg | 5 = --no-pg then TRUNCATE + --pg-only)"
log "HDFS NN   : ${HDFS_NN_HOST}:${HDFS_NN_PORT}  (ping endpoint)"
log "JAR       : $JAR"
log "Runs CSV  : $DETAIL_CSV"
log "Summary   : $SUMMARY_CSV"
hr

GRAND_START=$(date +%s%3N)
TOTAL_OK=0
TOTAL_FAIL=0

# Purge HDFS Trash to free disk before benchmark (accumulated from prior runs)
log "Purging HDFS Trash..."
hdfs dfs -rm -r -skipTrash /user/hadoop/.Trash 2>/dev/null || true

# Initial truncate — clear any residual data from manual testing before benchmark starts
log "Initial PG truncate to ensure clean slate..."
truncate_pg

for DS in "${DATASETS[@]}"; do
    HDFS_RAW="/data/raw/$DS"

    if ! hdfs dfs -test -d "$HDFS_RAW" 2>/dev/null; then
        log "SKIP $DS — $HDFS_RAW not found on HDFS"
        continue
    fi

    export HDFS_KLINES_BASE="${HDFS_RAW}/klines_*.csv"
    export HDFS_TRADES_BASE="${HDFS_RAW}/trades_*_7d.csv"
    export HDFS_TICKER_BASE="${HDFS_RAW}/ticker_24h_*.csv"
    export HDFS_STAGING=/data/staging
    export HDFS_OUTPUT=/data/output_java

    # Dynamic split: TARGET=5 mappers (1 full wave = 5 task slots)
    # No 128MB cap — setrep=3 on klines ensures data-local reads for any split size
    # Java overrides split.minsize via setMinInputSplitSize(8MB); floor=8MB only
    KLINES_MB=$(hdfs dfs -du -s "${HDFS_RAW}/klines_*.csv" 2>/dev/null | awk '{sum+=$1} END {print int(sum/1048576)+1}')
    TARGET=5
    SPLIT_MB=$(( (KLINES_MB + TARGET - 1) / TARGET ))
    SPLIT_MB=$(( SPLIT_MB < 8 ? 8 : SPLIT_MB ))
    export HADOOP_MAP_SPLIT_MB=$SPLIT_MB

    echo ""
    hr
    log "DATASET: $DS | HDFS: $HDFS_RAW | klines_mb=${KLINES_MB} split_mb=${SPLIT_MB}"
    hr

    TIMES=()      # t_compute_sec for successful runs (for stats)
    PINGS=()
    TC_ARR=()     # t_compute_sec per run (display)
    T2_ARR=()     # t2_wall_sec per run (display)
    ST_ARR=()     # status per run (display)
    PG_TIME=""    # pg_write_sec from run 5 (empty if not reached)
    RUNS_OK=0

    for i in $(seq 1 $RUNS); do
        echo ""
        hr2
        log "[$DS] Run $i/$RUNS"
        hr2

        # Clean HDFS output before each run (-skipTrash avoids Trash accumulation)
        hdfs dfs -rm -r -skipTrash /data/output_java /data/staging 2>/dev/null || true
        # Brief wait for DataNode block deletion to settle before next run writes
        [ "$i" -gt 1 ] && sleep 5

        # Measure TCP ping (5 samples, mean) — same method as Spark
        PING_MS=$(measure_ping_ms)
        log "[$DS] Run $i | ping_ms=${PING_MS}"

        LOG_FILE="$LOG_DIR/${DS}_run${i}.log"

        # ISO 8601 timestamp at run start (matches Spark's timestamp_iso format)
        RUN_TS=$(date -Iseconds)

        # T2_WALL: outer bash wall-clock (includes JVM startup ~1-2s)
        T2_START=$(date +%s%3N)

        hadoop jar "$JAR" "$MAIN" --no-pg 2>&1 | tee "$LOG_FILE"

        T2_END=$(date +%s%3N)
        T2_WALL_S=$(echo "scale=2; (${T2_END} - ${T2_START}) / 1000" | bc)

        # Parse Java-reported T_COMPUTE (wall-clock MR time, not sum of parallel jobs)
        T_COMPUTE=$(grep '^T_COMPUTE=' "$LOG_FILE" 2>/dev/null | tail -1 | cut -d= -f2 | tr -d 's')
        STATUS=$(grep    '^MR_STATUS='  "$LOG_FILE" 2>/dev/null | tail -1 | cut -d= -f2)
        [ -z "$T_COMPUTE" ] && T_COMPUTE="N/A"
        [ -z "$STATUS"    ] && STATUS="UNKNOWN"

        # Normalize T_COMPUTE to 2 decimal places to match Spark format
        if [ "$T_COMPUTE" != "N/A" ]; then
            T_COMPUTE=$(echo "scale=2; $T_COMPUTE / 1" | bc)
        fi

        T_PG=""

        # Run 5: TRUNCATE then --pg-only (separate job, mirrors Spark run-5b)
        if [ "$i" -eq "$RUNS" ] && [ "$STATUS" = "SUCCEEDED" ]; then
            log "[$DS] Run $i — TRUNCATE PG tables before write..."
            truncate_pg

            PG_LOG="$LOG_DIR/${DS}_run${i}_pg.log"
            PG_START=$(date +%s%3N)

            hadoop jar "$JAR" "$MAIN" --pg-only 2>&1 | tee "$PG_LOG"

            PG_END=$(date +%s%3N)

            # Prefer Java-reported T_PG_WRITE; fallback to bash wall-clock
            T_PG_LOG=$(grep '^T_PG_WRITE=' "$PG_LOG" 2>/dev/null | tail -1 | cut -d= -f2 | tr -d 's')
            if [ -n "$T_PG_LOG" ] && [ "$T_PG_LOG" != "0.0" ] && [ "$T_PG_LOG" != "0.000" ]; then
                T_PG=$(echo "scale=2; $T_PG_LOG / 1" | bc)
            else
                T_PG=$(echo "scale=2; (${PG_END} - ${PG_START}) / 1000" | bc)
            fi
            PG_TIME="$T_PG"

            PG_STATUS=$(grep '^MR_STATUS=' "$PG_LOG" 2>/dev/null | tail -1 | cut -d= -f2)
            log "[$DS] Run $i PG-write done | pg_write_sec=${T_PG}s | STATUS=${PG_STATUS:-SUCCEEDED}"
        fi

        # Map status to Spark format: ok / failed
        if [ "$STATUS" = "SUCCEEDED" ]; then
            STATUS_OUT="ok"
        else
            STATUS_OUT="failed"
        fi

        # Write detail row — pg_write_sec empty for runs 1-4, populated for run 5
        echo "${DS},${i},${RUN_TS},${T2_WALL_S},${T_COMPUTE},${PING_MS},${STATUS_OUT}," >> "$DETAIL_CSV"

        TC_ARR+=("$T_COMPUTE")
        T2_ARR+=("$T2_WALL_S")
        ST_ARR+=("$STATUS_OUT")

        if [ "$STATUS" = "SUCCEEDED" ]; then
            STAT_VAL="$T_COMPUTE"
            [ "$STAT_VAL" = "N/A" ] && STAT_VAL="$T2_WALL_S"
            TIMES+=("$STAT_VAL")
            PINGS+=("$PING_MS")
            RUNS_OK=$(( RUNS_OK + 1 ))
            log "[$DS] Run $i ✓ | t_compute_sec=${T_COMPUTE}s | pg_write_sec=${T_PG}s | t2_wall_sec=${T2_WALL_S}s | ping=${PING_MS}ms"
            TOTAL_OK=$(( TOTAL_OK + 1 ))
        else
            log "[$DS] Run $i ✗ | STATUS=$STATUS | t2_wall_sec=${T2_WALL_S}s"
            TOTAL_FAIL=$(( TOTAL_FAIL + 1 ))
        fi
    done

    # Skip stats if no successful runs
    if [ "$RUNS_OK" -eq 0 ]; then
        log "[$DS] All runs failed — skipping summary"
        echo "${DS},0,,,,,${PG_TIME}" >> "$SUMMARY_CSV"
        continue
    fi

    # Compute avg / min / max of t_compute_sec across successful runs
    SUM_T=0; MIN_T="${TIMES[0]}"; MAX_T="${TIMES[0]}"
    SUM_P=0
    for idx in "${!TIMES[@]}"; do
        t="${TIMES[$idx]}"
        SUM_T=$(echo "$SUM_T + $t" | bc)
        MIN_T=$(echo "if ($t < $MIN_T) $t else $MIN_T" | bc)
        MAX_T=$(echo "if ($t > $MAX_T) $t else $MAX_T" | bc)
        SUM_P=$(echo "$SUM_P + ${PINGS[$idx]}" | bc)
    done
    AVG_T=$(echo "scale=2; $SUM_T / $RUNS_OK" | bc)
    AVG_P=$(echo "scale=3; $SUM_P / $RUNS_OK" | bc)

    # Sample std dev (n-1) via awk — matches Spark's std_t2_sec calculation
    if [ "$RUNS_OK" -gt 1 ]; then
        STD_T=$(printf '%s\n' "${TIMES[@]}" | awk -v n="$RUNS_OK" '
            { a[NR]=$1; sum+=$1 }
            END {
                mean = sum / n;
                sq = 0;
                for (i = 1; i <= NR; i++) sq += (a[i] - mean)^2;
                printf "%.2f", sqrt(sq / (n - 1))
            }
        ')
    else
        STD_T="0.00"
    fi

    echo "${DS},${RUNS_OK},${AVG_T},${MIN_T},${MAX_T},${STD_T},${PG_TIME}" >> "$SUMMARY_CSV"

    log "[$DS] DONE | avg=${AVG_T}s | min=${MIN_T}s | max=${MAX_T}s | std=${STD_T}s | pg_write=${PG_TIME}s | avg_ping=${AVG_P}ms"

    # Per-dataset summary table
    echo ""
    echo "┌─────────────────────────────────────────────────────────────┐"
    printf  "│  %-10s  5-run summary                                  │\n" "$DS"
    echo    "├──────┬────────────┬────────────┬────────────┬────────────┤"
    printf  "│ %4s │ %10s │ %10s │ %10s │ %10s │\n" "run" "t_compute" "t2_wall" "ping_ms" "status"
    echo    "├──────┼────────────┼────────────┼────────────┼────────────┤"
    for idx in "${!TC_ARR[@]}"; do
        run_n=$(( idx + 1 ))
        mode_tag=""; [ "$run_n" -eq "$RUNS" ] && mode_tag="*pg"
        printf "│ %3s%2s│ %9ss │ %9ss │ %9sms│ %10s │\n" \
            "$run_n" "$mode_tag" "${TC_ARR[$idx]}" "${T2_ARR[$idx]}" "${PINGS[$idx]}" "${ST_ARR[$idx]}"
    done
    echo    "├──────┼────────────┼────────────┼────────────┼────────────┤"
    printf  "│ %4s │ %9ss │ %10s │ %9sms│ %10s │\n" "avg" "$AVG_T" "-" "$AVG_P" "-"
    printf  "│ %4s │ %9ss │ %10s │ %10s │ %10s │\n" "min" "$MIN_T" "-" "-" "-"
    printf  "│ %4s │ %9ss │ %10s │ %10s │ %10s │\n" "max" "$MAX_T" "-" "-" "-"
    printf  "│ %4s │ %9ss │ %10s │ %10s │ %10s │\n" "std" "$STD_T" "-" "-" "-"
    [ -n "$PG_TIME" ] && \
    printf  "│ %4s │ %9ss │ %10s │ %10s │ %10s │\n" "pg_w" "$PG_TIME" "-" "-" "-"
    echo    "└──────┴────────────┴────────────┴────────────┴────────────┘"
    echo ""

    # Clean HDFS output after each dataset milestone (-skipTrash = immediate block deletion)
    log "[$DS] Cleaning HDFS output..."
    hdfs dfs -rm -r -skipTrash /data/output_java /data/staging 2>/dev/null || true
    log "[$DS] Cleaned."
done

GRAND_END=$(date +%s%3N)
GRAND_ELAPSED=$(echo "scale=1; (${GRAND_END} - ${GRAND_START}) / 1000" | bc)
GRAND_MIN=$(echo "scale=1; $GRAND_ELAPSED / 60" | bc)

echo ""
hr
log "BENCHMARK COMPLETE | $(date)"
log "Total: OK=$TOTAL_OK  FAIL=$TOTAL_FAIL | ${GRAND_ELAPSED}s (~${GRAND_MIN} min)"
echo ""
echo "=== T_COMPUTE SUMMARY ==="
echo ""
column -t -s',' < "$SUMMARY_CSV"
echo ""
echo "Runs CSV : $DETAIL_CSV"
echo "Summary  : $SUMMARY_CSV"
hr
