#!/usr/bin/env python3
import sys


def main():
    # Input from reducer_aggregate_daily.py
    # symbol interval dt avg_close max_high min_low total_volume candles_count
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        cols = line.split("\t")
        if len(cols) != 8:
            continue

        symbol, interval, dt = cols[0], cols[1], cols[2]
        avg_close, _, _, total_volume, candles_count = cols[3], cols[4], cols[5], cols[6], cols[7]

        try:
            volume = float(total_volume)
            avg_close_f = float(avg_close)
            candles_count_i = int(candles_count)
        except ValueError:
            continue

        key = dt
        value = f"{symbol}\t{interval}\t{volume:.10f}\t{avg_close_f:.10f}\t{candles_count_i}"
        print(f"{key}\t{value}")


if __name__ == "__main__":
    main()
