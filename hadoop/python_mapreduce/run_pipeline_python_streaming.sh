#!/usr/bin/env bash
set -euo pipefail

# Usage:
#   bash run_pipeline_python_streaming.sh /path/to/klines_1m.csv
# Optional:
#   AUTO_LOAD_POSTGRES=0 bash run_pipeline_python_streaming.sh /path/to/klines_1m.csv

if [ $# -lt 1 ]; then
  echo "Usage: bash run_pipeline_python_streaming.sh /path/to/klines.csv"
  exit 1
fi

INPUT_LOCAL_CSV="$1"
BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
STREAMING_JAR="${HADOOP_HOME}/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"
LOG_DIR="${BASE_DIR}/logs"
RUN_TS="$(date +%Y%m%d_%H%M%S)"
RUN_LOG="${LOG_DIR}/pipeline_run_${RUN_TS}.log"

if [ ! -f "$STREAMING_JAR" ]; then
  echo "Cannot find streaming jar: $STREAMING_JAR"
  exit 1
fi

chmod +x "$BASE_DIR"/*.py
chmod +x "$BASE_DIR"/*.sh

AUTO_LOAD_POSTGRES="${AUTO_LOAD_POSTGRES:-1}"

mkdir -p "$LOG_DIR"

log() {
  local msg="$1"
  local ts
  ts="$(date '+%Y-%m-%d %H:%M:%S')"
  echo "[$ts] $msg" | tee -a "$RUN_LOG"
}

run_step() {
  local step_name="$1"
  shift
  local start_ts end_ts elapsed
  start_ts="$(date +%s)"
  log "START: $step_name"
  "$@" 2>&1 | tee -a "$RUN_LOG"
  end_ts="$(date +%s)"
  elapsed=$((end_ts - start_ts))
  log "END: $step_name (elapsed=${elapsed}s)"
}

pipeline_start="$(date +%s)"
log "Pipeline started"
log "Input CSV: $INPUT_LOCAL_CSV"

# HDFS paths
RAW_DIR="/data/raw/binance"
CLEAN_DIR="/data/staging/cleaned"
AGG_DIR="/data/processed/aggregated"
TOPN_DIR="/data/processed/topn"
DETAIL_DIR="/data/processed/postgres_like_detail"

hdfs dfs -mkdir -p "$RAW_DIR" /data/staging /data/processed
hdfs dfs -rm -r -f "$CLEAN_DIR" "$AGG_DIR" "$TOPN_DIR" "$DETAIL_DIR" >/dev/null 2>&1 || true

hdfs dfs -put -f "$INPUT_LOCAL_CSV" "$RAW_DIR/"
INPUT_HDFS="$RAW_DIR/$(basename "$INPUT_LOCAL_CSV")"

run_step "[1/4] Clean + Deduplicate" hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.name="py-clean-dedup" \
  -files "$BASE_DIR/mapper_clean_kline.py,$BASE_DIR/reducer_dedup.py" \
  -mapper "python3 mapper_clean_kline.py" \
  -reducer "python3 reducer_dedup.py" \
  -input "$INPUT_HDFS" \
  -output "$CLEAN_DIR"

run_step "[2/4] Build PostgreSQL-like Detail" hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.name="py-postgres-like-detail" \
  -files "$BASE_DIR/mapper_postgres_like_detail.py,$BASE_DIR/reducer_postgres_like_detail.py" \
  -mapper "python3 mapper_postgres_like_detail.py" \
  -reducer "python3 reducer_postgres_like_detail.py" \
  -input "$CLEAN_DIR" \
  -output "$DETAIL_DIR"

run_step "[3/4] Daily Aggregate" hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.name="py-aggregate-daily" \
  -files "$BASE_DIR/mapper_aggregate_daily.py,$BASE_DIR/reducer_aggregate_daily.py" \
  -mapper "python3 mapper_aggregate_daily.py" \
  -reducer "python3 reducer_aggregate_daily.py" \
  -input "$CLEAN_DIR" \
  -output "$AGG_DIR"

run_step "[4/4] Top N by Volume" hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.name="py-topn-volume" \
  -files "$BASE_DIR/mapper_topn_volume.py,$BASE_DIR/reducer_topn_volume.py" \
  -cmdenv TOP_N=10 \
  -mapper "python3 mapper_topn_volume.py" \
  -reducer "python3 reducer_topn_volume.py" \
  -input "$AGG_DIR" \
  -output "$TOPN_DIR"

log "=== Aggregated sample ==="
hdfs dfs -cat "$AGG_DIR/part-00000" | head -20 | tee -a "$RUN_LOG"

log "=== TopN sample ==="
hdfs dfs -cat "$TOPN_DIR/part-00000" | head -20 | tee -a "$RUN_LOG"

log "=== PostgreSQL-like detail sample ==="
hdfs dfs -cat "$DETAIL_DIR/part-00000" | head -20 | tee -a "$RUN_LOG"

log "Done. Outputs:"
log "- $CLEAN_DIR"
log "- $DETAIL_DIR"
log "- $AGG_DIR"
log "- $TOPN_DIR"

if [ "$AUTO_LOAD_POSTGRES" = "1" ]; then
  run_step "[Postgres] Export HDFS outputs and load into PostgreSQL" bash "$BASE_DIR/export_and_load_postgres.sh"
else
  log "[Postgres] Skip auto load (AUTO_LOAD_POSTGRES=$AUTO_LOAD_POSTGRES)"
fi

pipeline_end="$(date +%s)"
pipeline_elapsed=$((pipeline_end - pipeline_start))
log "Pipeline finished (total_elapsed=${pipeline_elapsed}s)"
log "Run log: $RUN_LOG"
