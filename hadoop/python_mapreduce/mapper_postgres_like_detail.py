#!/usr/bin/env python3
import sys


def main():
    # Input from reducer_dedup.py value layout:
    # symbol interval open_time_ms dt open high low close volume quote_asset_volume trade_count close_time_ms taker_buy_quote_volume event_id
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue

        cols = line.split("\t")
        if len(cols) < 14:
            continue

        symbol = cols[0]
        interval = cols[1]
        open_time_ms = cols[2]
        dt = cols[3]
        open_price = cols[4]
        high_price = cols[5]
        low_price = cols[6]
        close_price = cols[7]
        volume_base = cols[8]
        volume_quote = cols[9]
        num_trades = cols[10]
        close_time_ms = cols[11]
        taker_buy_quote_volume = cols[12]

        # Use a single-token key (no tab) because reducer splits only once on tab.
        # Format keeps uniqueness while avoiding key truncation.
        key = f"{symbol}|{interval}|{open_time_ms}"
        value = "\t".join(
            [
                symbol,
                interval,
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
            ]
        )
        print(f"{key}\t{value}")


if __name__ == "__main__":
    main()
