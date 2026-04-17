#!/usr/bin/env python3
import csv
import io
import os
import sys
from datetime import datetime, timezone


def parse_int(value: str):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def parse_float(value: str):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def normalize_open_time_ms(row):
    # Supports both old CSV (openTime) and newer schema (open_time)
    raw = row.get("openTime") or row.get("open_time")
    if raw is None:
        return None

    raw = str(raw).strip()
    if raw.isdigit():
        return int(raw)

    # Try ISO datetime parse
    for candidate in [
        row.get("openTime_dt"),
        row.get("open_time"),
        row.get("open_time_dt"),
    ]:
        if not candidate:
            continue
        text = str(candidate).strip().replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(text)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            continue
    return None


def normalize_close_time_ms(row):
    raw = row.get("closeTime") or row.get("close_time")
    if raw is None:
        return None

    raw = str(raw).strip()
    if raw.isdigit():
        return int(raw)

    for candidate in [
        row.get("closeTime_dt"),
        row.get("close_time"),
        row.get("close_time_dt"),
    ]:
        if not candidate:
            continue
        text = str(candidate).strip().replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(text)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            continue
    return None


def normalize_interval(row):
    interval = row.get("interval")
    if interval:
        return str(interval).strip()
    return "unknown"


def infer_symbol_interval_from_path():
    # Hadoop streaming usually provides one of these env vars for mapper input path.
    input_path = (
        os.getenv("mapreduce_map_input_file")
        or os.getenv("map_input_file")
        or ""
    )
    filename = os.path.basename(input_path)
    if not filename:
        return "", "unknown"

    # Expected pattern examples:
    # BTCUSDT_1m_20260408_20260409.csv
    # ETHUSDT_1m_*.csv
    parts = filename.split("_")
    if len(parts) >= 2:
        return parts[0].upper(), parts[1]
    return "", "unknown"


def row_to_record(row):
    inferred_symbol, inferred_interval = infer_symbol_interval_from_path()
    symbol = (row.get("symbol") or inferred_symbol or "").strip().upper()
    interval = normalize_interval(row)
    if interval == "unknown" and inferred_interval:
        interval = inferred_interval
    open_time_ms = normalize_open_time_ms(row)
    close_time_ms = normalize_close_time_ms(row)

    open_price = parse_float(row.get("open"))
    high = parse_float(row.get("high"))
    low = parse_float(row.get("low"))
    close = parse_float(row.get("close"))
    volume = parse_float(row.get("volume"))
    quote_asset_volume = parse_float(
        row.get("quoteAssetVolume")
        or row.get("quote_asset_volume")
        or row.get("quote_volume")
    )
    trade_count = parse_int(
        row.get("numberOfTrades")
        or row.get("trade_count")
        or row.get("num_trades")
    )
    taker_buy_quote_volume = parse_float(
        row.get("takerBuyQuoteVolume")
        or row.get("taker_buy_quote_volume")
        or row.get("taker_buy_quote_vol")
        or row.get("takerBuyQuoteVol")
    )

    if not symbol or not open_time_ms:
        return None
    if None in (open_price, high, low, close, volume):
        return None

    if quote_asset_volume is None:
        quote_asset_volume = 0.0
    if trade_count is None:
        trade_count = 0
    if taker_buy_quote_volume is None:
        taker_buy_quote_volume = 0.0
    if close_time_ms is None:
        # Keep continuity with exchange kline semantics when close time is missing.
        close_time_ms = open_time_ms + 59999

    event_id = f"{symbol}_{interval}_{open_time_ms}"
    dt = datetime.fromtimestamp(open_time_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")

    return {
        "event_id": event_id,
        "symbol": symbol,
        "interval": interval,
        "open_time_ms": open_time_ms,
        "dt": dt,
        "open": open_price,
        "high": high,
        "low": low,
        "close": close,
        "volume": volume,
        "quote_asset_volume": quote_asset_volume,
        "trade_count": trade_count,
        "close_time_ms": close_time_ms,
        "taker_buy_quote_volume": taker_buy_quote_volume,
    }


def main():
    reader = csv.DictReader(sys.stdin)
    out = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", newline="")

    for row in reader:
        record = row_to_record(row)
        if record is None:
            continue

        value = "\t".join(
            [
                record["symbol"],
                record["interval"],
                str(record["open_time_ms"]),
                record["dt"],
                f"{record['open']:.10f}",
                f"{record['high']:.10f}",
                f"{record['low']:.10f}",
                f"{record['close']:.10f}",
                f"{record['volume']:.10f}",
                f"{record['quote_asset_volume']:.10f}",
                str(record["trade_count"]),
                str(record["close_time_ms"]),
                f"{record['taker_buy_quote_volume']:.10f}",
                record["event_id"],
            ]
        )
        out.write(f"{record['event_id']}\t{value}\n")


if __name__ == "__main__":
    main()
