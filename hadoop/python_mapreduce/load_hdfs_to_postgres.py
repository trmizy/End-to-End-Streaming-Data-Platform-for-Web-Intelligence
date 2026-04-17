#!/usr/bin/env python3
import argparse
import csv
import os
from datetime import datetime

import psycopg2
from psycopg2.extras import execute_values


DDL = """
CREATE TABLE IF NOT EXISTS mr_fact_klines_detail (
    symbol VARCHAR(20) NOT NULL,
    interval_code VARCHAR(10) NOT NULL,
    open_time_ms BIGINT NOT NULL,
    close_time_ms BIGINT,
    dt DATE NOT NULL,
    open_price NUMERIC(30, 10),
    high_price NUMERIC(30, 10),
    low_price NUMERIC(30, 10),
    close_price NUMERIC(30, 10),
    volume_base NUMERIC(30, 10),
    volume_quote NUMERIC(30, 10),
    num_trades BIGINT,
    taker_buy_quote_volume NUMERIC(30, 10),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, interval_code, open_time_ms)
);

CREATE TABLE IF NOT EXISTS mr_daily_agg (
    symbol VARCHAR(20) NOT NULL,
    interval_code VARCHAR(10) NOT NULL,
    dt DATE NOT NULL,
    avg_close NUMERIC(30, 10),
    max_high NUMERIC(30, 10),
    min_low NUMERIC(30, 10),
    total_volume NUMERIC(30, 10),
    candles_count INTEGER,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, interval_code, dt)
);

CREATE TABLE IF NOT EXISTS mr_topn_volume (
    dt DATE NOT NULL,
    rank INTEGER NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    interval_code VARCHAR(10) NOT NULL,
    total_volume NUMERIC(30, 10),
    avg_close NUMERIC(30, 10),
    candles_count INTEGER,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (dt, rank)
);
"""

UPSERT_DETAIL = """
INSERT INTO mr_fact_klines_detail
(symbol, interval_code, open_time_ms, close_time_ms, dt, open_price, high_price, low_price, close_price,
 volume_base, volume_quote, num_trades, taker_buy_quote_volume, updated_at)
VALUES %s
ON CONFLICT (symbol, interval_code, open_time_ms)
DO UPDATE SET
    close_time_ms = EXCLUDED.close_time_ms,
    dt = EXCLUDED.dt,
    open_price = EXCLUDED.open_price,
    high_price = EXCLUDED.high_price,
    low_price = EXCLUDED.low_price,
    close_price = EXCLUDED.close_price,
    volume_base = EXCLUDED.volume_base,
    volume_quote = EXCLUDED.volume_quote,
    num_trades = EXCLUDED.num_trades,
    taker_buy_quote_volume = EXCLUDED.taker_buy_quote_volume,
    updated_at = EXCLUDED.updated_at;
"""

UPSERT_AGG = """
INSERT INTO mr_daily_agg
(symbol, interval_code, dt, avg_close, max_high, min_low, total_volume, candles_count, updated_at)
VALUES %s
ON CONFLICT (symbol, interval_code, dt)
DO UPDATE SET
    avg_close = EXCLUDED.avg_close,
    max_high = EXCLUDED.max_high,
    min_low = EXCLUDED.min_low,
    total_volume = EXCLUDED.total_volume,
    candles_count = EXCLUDED.candles_count,
    updated_at = EXCLUDED.updated_at;
"""

INSERT_TOPN = """
INSERT INTO mr_topn_volume
(dt, rank, symbol, interval_code, total_volume, avg_close, candles_count)
VALUES %s
ON CONFLICT (dt, rank)
DO UPDATE SET
    symbol = EXCLUDED.symbol,
    interval_code = EXCLUDED.interval_code,
    total_volume = EXCLUDED.total_volume,
    avg_close = EXCLUDED.avg_close,
    candles_count = EXCLUDED.candles_count;
"""


def parse_args():
    parser = argparse.ArgumentParser(description="Load Hadoop streaming outputs into PostgreSQL")
    parser.add_argument(
        "--detail-file",
        required=True,
        help="Local merged file from /data/processed/postgres_like_detail",
    )
    parser.add_argument("--agg-file", required=True, help="Local merged file from /data/processed/aggregated")
    parser.add_argument("--topn-file", required=True, help="Local merged file from /data/processed/topn")
    return parser.parse_args()


def get_conn():
    return psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "binance"),
        user=os.getenv("PGUSER", "binance"),
        password=os.getenv("PGPASSWORD", "binance"),
    )


def load_agg_rows(path):
    rows = []
    now = datetime.utcnow()
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter="\t")
        for cols in reader:
            if len(cols) != 8:
                continue
            symbol, interval_code, dt, avg_close, max_high, min_low, total_volume, candles_count = cols
            rows.append(
                (
                    symbol,
                    interval_code,
                    dt,
                    float(avg_close),
                    float(max_high),
                    float(min_low),
                    float(total_volume),
                    int(candles_count),
                    now,
                )
            )
    return rows


def load_detail_rows(path):
    rows = []
    now = datetime.utcnow()
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter="\t")
        for cols in reader:
            if len(cols) != 13:
                continue
            (
                symbol,
                interval_code,
                open_time_ms,
                close_time_ms,
                dt,
                open_price,
                high_price,
                low_price,
                close_price,
                volume_base,
                volume_quote,
                num_trades,
                taker_buy_quote_volume,
            ) = cols

            rows.append(
                (
                    symbol,
                    interval_code,
                    int(open_time_ms),
                    int(close_time_ms),
                    dt,
                    float(open_price),
                    float(high_price),
                    float(low_price),
                    float(close_price),
                    float(volume_base),
                    float(volume_quote),
                    int(num_trades),
                    float(taker_buy_quote_volume),
                    now,
                )
            )
    return rows


def load_topn_rows(path):
    rows = []
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter="\t")
        for cols in reader:
            if len(cols) != 7:
                continue
            dt, rank, symbol, interval_code, total_volume, avg_close, candles_count = cols
            rows.append(
                (
                    dt,
                    int(rank),
                    symbol,
                    interval_code,
                    float(total_volume),
                    float(avg_close),
                    int(candles_count),
                )
            )
    return rows


def consolidate_agg_rows(rows):
    # Merge duplicate (symbol, interval_code, dt) rows that can appear in merged HDFS outputs.
    by_key = {}
    for row in rows:
        symbol, interval_code, dt, avg_close, max_high, min_low, total_volume, candles_count, updated_at = row
        key = (symbol, interval_code, dt)

        if key not in by_key:
            by_key[key] = {
                "close_weighted_sum": avg_close * candles_count,
                "candles_count": candles_count,
                "max_high": max_high,
                "min_low": min_low,
                "total_volume": total_volume,
                "updated_at": updated_at,
            }
            continue

        cur = by_key[key]
        cur["close_weighted_sum"] += avg_close * candles_count
        cur["candles_count"] += candles_count
        cur["max_high"] = max(cur["max_high"], max_high)
        cur["min_low"] = min(cur["min_low"], min_low)
        cur["total_volume"] += total_volume
        if updated_at > cur["updated_at"]:
            cur["updated_at"] = updated_at

    merged = []
    for (symbol, interval_code, dt), v in by_key.items():
        cnt = v["candles_count"]
        avg_close = v["close_weighted_sum"] / cnt if cnt else 0.0
        merged.append(
            (
                symbol,
                interval_code,
                dt,
                avg_close,
                v["max_high"],
                v["min_low"],
                v["total_volume"],
                cnt,
                v["updated_at"],
            )
        )
    return merged


def consolidate_topn_rows(rows):
    # Keep the highest-volume row for duplicate (dt, rank).
    by_key = {}
    for row in rows:
        key = (row[0], row[1])
        if key not in by_key or row[4] > by_key[key][4]:
            by_key[key] = row
    return list(by_key.values())


def consolidate_detail_rows(rows):
    # Keep last seen value for duplicate (symbol, interval, open_time_ms).
    by_key = {}
    for row in rows:
        key = (row[0], row[1], row[2])
        by_key[key] = row
    return list(by_key.values())


def main():
    args = parse_args()
    detail_rows_raw = load_detail_rows(args.detail_file)
    agg_rows_raw = load_agg_rows(args.agg_file)
    topn_rows_raw = load_topn_rows(args.topn_file)

    detail_rows = consolidate_detail_rows(detail_rows_raw)
    agg_rows = consolidate_agg_rows(agg_rows_raw)
    topn_rows = consolidate_topn_rows(topn_rows_raw)

    if not detail_rows:
        raise RuntimeError("No detail rows found. Check input file.")
    if not agg_rows:
        raise RuntimeError("No aggregated rows found. Check input file.")
    if not topn_rows:
        raise RuntimeError("No topn rows found. Check input file.")

    conn = get_conn()
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            cur.execute(DDL)
            execute_values(cur, UPSERT_DETAIL, detail_rows, page_size=1000)
            execute_values(cur, UPSERT_AGG, agg_rows, page_size=1000)
            execute_values(cur, INSERT_TOPN, topn_rows, page_size=1000)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    print(f"Loaded detail rows: {len(detail_rows)} (raw={len(detail_rows_raw)})")
    print(f"Loaded agg rows: {len(agg_rows)} (raw={len(agg_rows_raw)})")
    print(f"Loaded topn rows: {len(topn_rows)} (raw={len(topn_rows_raw)})")


if __name__ == "__main__":
    main()
