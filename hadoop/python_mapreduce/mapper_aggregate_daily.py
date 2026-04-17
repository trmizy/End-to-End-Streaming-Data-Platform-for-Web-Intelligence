#!/usr/bin/env python3
import sys


def main():
    # Input record columns from reducer_dedup.py
    # symbol interval open_time_ms dt open high low close volume quote_asset_volume trade_count event_id
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        cols = line.split("\t")
        if len(cols) < 12:
            continue

        symbol, interval, _, dt, _, high, low, close, volume, *_ = cols

        try:
            high_f = float(high)
            low_f = float(low)
            close_f = float(close)
            volume_f = float(volume)
        except ValueError:
            continue

        key = f"{symbol}\t{interval}\t{dt}"
        value = f"{close_f}\t{high_f}\t{low_f}\t{volume_f}\t1"
        print(f"{key}\t{value}")


if __name__ == "__main__":
    main()
