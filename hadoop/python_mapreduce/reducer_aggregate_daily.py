#!/usr/bin/env python3
import sys


def emit(key, count, close_sum, high_max, low_min, volume_sum):
    if count == 0:
        return
    avg_close = close_sum / count
    print(f"{key}\t{avg_close:.10f}\t{high_max:.10f}\t{low_min:.10f}\t{volume_sum:.10f}\t{count}")


def main():
    current_key = None

    count = 0
    close_sum = 0.0
    high_max = None
    low_min = None
    volume_sum = 0.0

    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue

        cols = line.split("\t")
        if len(cols) != 8:
            continue

        key = "\t".join(cols[:3])
        try:
            close_v = float(cols[3])
            high_v = float(cols[4])
            low_v = float(cols[5])
            volume_v = float(cols[6])
            cnt_v = int(cols[7])
        except ValueError:
            continue

        if current_key is None:
            current_key = key

        if key != current_key:
            emit(current_key, count, close_sum, high_max, low_min, volume_sum)
            current_key = key
            count = 0
            close_sum = 0.0
            high_max = None
            low_min = None
            volume_sum = 0.0

        count += cnt_v
        close_sum += close_v
        volume_sum += volume_v
        high_max = high_v if high_max is None else max(high_max, high_v)
        low_min = low_v if low_min is None else min(low_min, low_v)

    if current_key is not None:
        emit(current_key, count, close_sum, high_max, low_min, volume_sum)


if __name__ == "__main__":
    main()
