#!/usr/bin/env python3
import os
import sys

TOP_N = int(os.getenv("TOP_N", "10"))


def emit_topn(dt_key, records):
    if dt_key is None:
        return
    records.sort(key=lambda r: r[2], reverse=True)
    for rank, rec in enumerate(records[:TOP_N], start=1):
        symbol, interval, volume, avg_close, candles_count = rec
        print(
            f"{dt_key}\t{rank}\t{symbol}\t{interval}\t{volume:.10f}\t{avg_close:.10f}\t{candles_count}"
        )


def main():
    current_dt = None
    bucket = []

    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue

        cols = line.split("\t")
        if len(cols) != 6:
            continue

        dt, symbol, interval, volume, avg_close, candles_count = cols

        try:
            volume_f = float(volume)
            avg_close_f = float(avg_close)
            candles_count_i = int(candles_count)
        except ValueError:
            continue

        if current_dt is None:
            current_dt = dt

        if dt != current_dt:
            emit_topn(current_dt, bucket)
            current_dt = dt
            bucket = []

        bucket.append((symbol, interval, volume_f, avg_close_f, candles_count_i))

    emit_topn(current_dt, bucket)


if __name__ == "__main__":
    main()
