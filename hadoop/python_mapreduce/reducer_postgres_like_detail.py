#!/usr/bin/env python3
import sys


def main():
    current_key = None
    current_value = None

    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue

        parts = line.split("\t", 1)
        if len(parts) != 2:
            continue
        key, value = parts

        if current_key is None:
            current_key = key
            current_value = value
            continue

        if key == current_key:
            # Keep the last seen row for the same unique candle key.
            current_value = value
        else:
            print(current_value)
            current_key = key
            current_value = value

    if current_key is not None and current_value is not None:
        print(current_value)


if __name__ == "__main__":
    main()
