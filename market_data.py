"""P03: pure validation of public BingX market data (no network or secrets)."""
import logging
import math
import re
from decimal import Decimal, InvalidOperation

INTERVAL_MS = {"1h": 3_600_000, "1d": 86_400_000}
MIN_EPOCH_MS = 946_684_800_000  # 2000-01-01; rejects second-based timestamps


class MarketDataError(RuntimeError):
    """Data must not be used for a trading signal."""


def number(value, field, *, allow_zero=False):
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise MarketDataError(f"Invalid {field}: expected a number")
    try:
        result = float(value)
    except (ValueError, TypeError, OverflowError) as exc:
        raise MarketDataError(f"Invalid {field}: not numeric") from exc
    if not math.isfinite(result) or result < 0 or (result == 0 and not allow_zero):
        raise MarketDataError(f"Invalid {field}: non-finite or outside allowed range")
    return result


def integer(value, field):
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise MarketDataError(f"Invalid {field}: expected integer")
    if isinstance(value, str) and not re.fullmatch(r"[0-9]+", value):
        raise MarketDataError(f"Invalid {field}: expected integer")
    try:
        return int(value)
    except (ValueError, OverflowError) as exc:
        raise MarketDataError(f"Invalid {field}: expected integer") from exc


def symbol_text(value):
    if not isinstance(value, str) or not value or not re.fullmatch(r"[^\s-]+-[^\s-]+", value):
        raise MarketDataError("Invalid contract symbol")
    return value.upper()


def active_contracts(data):
    if not isinstance(data, list) or not data:
        raise MarketDataError("BingX contracts response was not a nonempty list")
    seen = {}
    for index, row in enumerate(data):
        if not isinstance(row, dict):
            raise MarketDataError(f"Invalid contract row {index}")
        try:
            symbol = symbol_text(row.get("symbol"))
            currency = row.get("currency")
            if not isinstance(currency, str) or not currency or currency.strip() != currency:
                raise MarketDataError("Invalid settlement currency")
            currency = currency.upper()
            status = integer(row.get("status"), "contract status")
        except MarketDataError as exc:
            raise MarketDataError(f"Invalid contract row {index}: {exc}") from exc
        if symbol.endswith("-USDT") != (currency == "USDT"):
            raise MarketDataError(f"Conflicting USDT settlement fields for {symbol}")
        key = (currency, status)
        if symbol in seen:
            if seen[symbol] != key:
                raise MarketDataError(f"Conflicting duplicate contract {symbol}")
            logging.warning("Duplicate contract entry: %s", symbol)
        if status not in (0, 1):
            logging.warning("Non-active/undocumented status %s for %s; original status=1 filter retained", status, symbol)
        seen[symbol] = key
    result = sorted(s for s, (c, status) in seen.items() if s.endswith("-USDT") and c == "USDT" and status == 1)
    if not result:
        raise MarketDataError("No active USDT contracts in snapshot")
    return result


def validate_klines(data, interval, *, min_count, limit, observed_ms, requested_ms):
    """Reject corrupt history rather than silently omit rows or invent candles.

    Status is inferred at observation, not an exchange-certified finality flag.
    No assumption about UTC daily anchor; continuity is tested relatively.
    """
    if interval not in INTERVAL_MS:
        raise MarketDataError(f"Unsupported interval {interval}")
    step = INTERVAL_MS[interval]
    if observed_ms < requested_ms:
        raise MarketDataError("Local clock moved backwards during request")
    if not isinstance(data, list):
        raise MarketDataError("No kline list")
    if len(data) < min_count:
        raise MarketDataError(f"Not enough candles: {len(data)}/{min_count}")
    if len(data) > limit:
        raise MarketDataError(f"Unexpected candle count: {len(data)} exceeds {limit}")
    candles = []
    timestamps = set()
    for index, row in enumerate(data):
        if not isinstance(row, dict):
            raise MarketDataError(f"Invalid candle row {index}")
        try:
            ts = integer(row.get("time"), "candle time")
            if not MIN_EPOCH_MS <= ts <= observed_ms:
                raise MarketDataError("Invalid candle time: outside millisecond epoch/observation range")
            if ts in timestamps:
                raise MarketDataError(f"Duplicate candle time {ts}")
            values = {f: number(row.get(f), f) for f in ("open", "high", "low", "close")}
            # Exact decimal comparisons avoid rounding away inconsistent OHLC data.
            exact = {f: Decimal(str(row[f])) for f in values}
            if not exact['low'] <= min(exact['open'], exact['close']) <= max(exact['open'], exact['close']) <= exact['high']:
                raise MarketDataError("Inconsistent OHLC price range")
            volume = number(row.get("volume"), "volume", allow_zero=True)
        except (MarketDataError, InvalidOperation) as exc:
            raise MarketDataError(f"Candle row {index}: {exc}") from exc
        timestamps.add(ts)
        end = ts + step
        if end <= requested_ms:
            status = "Closed"
        elif end <= observed_ms:
            status = "Unknown"  # response spans expected close, cannot certify snapshot finality
        else:
            status = "Live"
        candles.append({"time": ts, **values, "close_decimal": str(row["close"]), "volume": volume, "status": status})
    candles.sort(key=lambda row: row['time'])
    for older, newer in zip(candles, candles[1:]):
        if newer['time'] - older['time'] != step:
            raise MarketDataError(f"Candle gap or irregular spacing: {older['time']} -> {newer['time']} (expected {step} ms)")
    # A previous closed candle is allowed; older history cannot represent current market.
    if requested_ms >= candles[-1]['time'] + 2 * step:
        raise MarketDataError("Stale candle history: latest candle is older than previous interval")
    return candles
