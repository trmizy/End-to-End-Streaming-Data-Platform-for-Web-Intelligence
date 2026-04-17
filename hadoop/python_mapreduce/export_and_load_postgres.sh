#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
OUT_DIR="${BASE_DIR}/out"
AGG_HDFS="/data/processed/aggregated"
TOPN_HDFS="/data/processed/topn"
DETAIL_HDFS="/data/processed/postgres_like_detail"
AGG_LOCAL="${OUT_DIR}/aggregated.tsv"
TOPN_LOCAL="${OUT_DIR}/topn.tsv"
DETAIL_LOCAL="${OUT_DIR}/postgres_like_detail.tsv"

mkdir -p "$OUT_DIR"
rm -f "$AGG_LOCAL" "$TOPN_LOCAL" "$DETAIL_LOCAL"

hdfs dfs -test -e "$AGG_HDFS" || { echo "Missing HDFS path: $AGG_HDFS"; exit 1; }
hdfs dfs -test -e "$TOPN_HDFS" || { echo "Missing HDFS path: $TOPN_HDFS"; exit 1; }
hdfs dfs -test -e "$DETAIL_HDFS" || { echo "Missing HDFS path: $DETAIL_HDFS"; exit 1; }

hdfs dfs -getmerge "$AGG_HDFS" "$AGG_LOCAL"
hdfs dfs -getmerge "$TOPN_HDFS" "$TOPN_LOCAL"
hdfs dfs -getmerge "$DETAIL_HDFS" "$DETAIL_LOCAL"

if ! python3 -c "import psycopg2" >/dev/null 2>&1; then
  echo "Installing psycopg2-binary for current user..."
  python3 -m pip install --user psycopg2-binary
fi

python3 "$BASE_DIR/load_hdfs_to_postgres.py" \
  --agg-file "$AGG_LOCAL" \
  --topn-file "$TOPN_LOCAL" \
  --detail-file "$DETAIL_LOCAL"

echo "Done. Data loaded to PostgreSQL tables: mr_fact_klines_detail, mr_daily_agg, mr_topn_volume"
