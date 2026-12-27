"""Evaluate the EMA/VWAP rules on Delta India candle data."""

from dataclasses import dataclass
from decimal import Decimal
from statistics import mean, pstdev
from urllib.parse import urlencode


RESOLUTIONS = {
    "1 min": (60, "1m"), "3 min": (180, "3m"), "5 min": (300, "5m"),
    "10 min": (600, "5m"), "15 min": (900, "15m"), "30 min": (1800, "30m"),
    "1 hr": (3600, "1h"),
}
SUPERTREND_TIMEFRAME = "2 hr"
SUPERTREND_SECONDS = 2 * 3600


@dataclass(frozen=True)
class Candle:
    time: int
    open: float
    high: float
    low: float
    close: float
    volume: float


def ema_values(candles, length):
    if not candles:
        return []
    average = candles[0].close
    values = []
    for candle in candles:
        average += (candle.close - average) * (2 / (length + 1))
        values.append(average)
    return values


def ema_separation_percent(candles):
    """Return the signed 9/21 EMA gap as a percent of the 21 EMA."""
    if len(candles) < 21:
        return None
    fast = ema_values(candles, 9)[-1]
    slow = ema_values(candles, 21)[-1]
    if slow == 0:
        return None
    return (fast - slow) / abs(slow) * 100


def ema_trend_direction(candles):
    """Return the current 9/21 EMA alignment, or None when they are equal."""
    if len(candles) < 21:
        return None
    fast = ema_values(candles, 9)[-1]
    slow = ema_values(candles, 21)[-1]
    return "buy" if fast > slow else "sell" if fast < slow else None


def ema_crossovers(candles):
    differences = [fast - slow for fast, slow in zip(ema_values(candles, 9), ema_values(candles, 21))]
    return [None] + ["buy" if previous <= 0 < current else
                     "sell" if previous >= 0 > current else None
                     for previous, current in zip(differences, differences[1:])]


def ema_only_entry(closed, seconds):
    """Return an entry when EMA 9 crosses EMA 21 on the latest closed candle."""
    if len(closed) < 22 or closed[-1].time - closed[-2].time != seconds:
        return None
    side = ema_crossovers(closed)[-1]
    return (side, closed[-1], closed[-2]) if side else None


def ema_latest_crossover_entry(closed, seconds):
    """Find the latest confirmed crossover still aligned on the last closed candle."""
    if len(closed) < 22 or closed[-1].time - closed[-2].time != seconds:
        return None
    fast, slow = ema_values(closed, 9), ema_values(closed, 21)
    for i in range(len(closed) - 1, 0, -1):
        if closed[i].time - closed[i-1].time != seconds:
            break
        if fast[-1] > slow[-1] and fast[i-1] <= slow[i-1] and fast[i] > slow[i]:
            return "buy", closed[i], closed[i-1]
        if fast[-1] < slow[-1] and fast[i-1] >= slow[i-1] and fast[i] < slow[i]:
            return "sell", closed[i], closed[i-1]
    return None


def ema_bb_entry(closed, seconds):
    """Return a crossover only on the first eligible closed candle."""
    if len(closed) < 34 or any(b.time - a.time != seconds for a, b in zip(closed[-7:], closed[-6:])):
        return None
    crosses = ema_crossovers(closed)
    middle = [bollinger_bands(closed[:index + 1])[0] for index in range(len(closed))]
    latest = len(closed) - 1
    for index in range(latest, latest - 4, -1):
        side = crosses[index]
        if not side:
            continue
        window_start, window_end = max(1, index - 3), min(len(closed) - 1, index + 3)
        band_crosses = [i for i in range(window_start, window_end + 1)
                        if middle[i] is not None and middle[i - 1] is not None and
                        (closed[i - 1].close <= middle[i - 1] < closed[i].close if side == "buy"
                         else closed[i - 1].close >= middle[i - 1] > closed[i].close)]
        if band_crosses and max(index, min(band_crosses)) == latest:
            return side, closed[index], closed[index - 1]
        return None
    return None


def stop_candidates(closed, side, signal_time):
    """The five candles before the crossover, newest first."""
    preceding = [bar for bar in closed if bar.time < signal_time][-5:]
    return list(dict.fromkeys(str(bar.low if side == "buy" else bar.high)
                             for bar in reversed(preceding)))


def stop_in_range(side, price, stop):
    if not price.is_finite() or not stop.is_finite() or price <= 0 or stop <= 0:
        return False
    distance = price - stop if side == "buy" else stop - price
    return price * Decimal("0.002") <= distance <= price * Decimal("0.007")


def select_stop(candidates, side, *prices):
    for candidate in candidates:
        stop = Decimal(candidate)
        if all(stop_in_range(side, price, stop) for price in prices):
            return stop
    return None


def candle_history_start(timeframe, now):
    seconds = SUPERTREND_SECONDS if timeframe == SUPERTREND_TIMEFRAME else RESOLUTIONS[timeframe][0]
    native_seconds = 300 if timeframe == "10 min" else seconds
    history = min(1999 * native_seconds, max(2 * 86400, 300 * seconds))
    return now - history


def fetch_candles(fetch, symbol, timeframe, now, *, start=None):
    seconds, resolution = ((SUPERTREND_SECONDS, "2h") if timeframe == SUPERTREND_TIMEFRAME
                           else RESOLUTIONS[timeframe])
    query = urlencode({
        "symbol": symbol, "resolution": resolution,
        "start": candle_history_start(timeframe, now) if start is None else start, "end": now,
    })
    candles = sorted(
        (Candle(int(row["time"]), *(float(row[key]) for key in ("open", "high", "low", "close")),
                float(row.get("volume") or 0))
         for row in fetch("/v2/history/candles?" + query)),
        key=lambda candle: candle.time,
    )
    if timeframe != "10 min":
        return candles
    groups = {}
    for candle in candles:
        start = candle.time // seconds * seconds
        groups.setdefault(start, []).append(candle)
    return [
        Candle(start, group[0].open, max(c.high for c in group),
               min(c.low for c in group), group[-1].close, sum(c.volume for c in group))
        for start, group in groups.items()
        if [c.time for c in group] == [start, start + 300]
        or (group[0].time == start and now < start + 300)
    ]


def supertrend_bullish(candles, length=10, multiplier=3):
    if len(candles) < length:
        return False
    true_ranges = [candles[0].high - candles[0].low]
    for previous, candle in zip(candles, candles[1:]):
        true_ranges.append(max(candle.high - candle.low, abs(candle.high - previous.close),
                               abs(candle.low - previous.close)))
    atr = mean(true_ranges[:length])
    seed = candles[length - 1]
    middle = (seed.high + seed.low) / 2
    upper, lower = middle + multiplier * atr, middle - multiplier * atr
    bullish = False
    for index in range(length, len(candles)):
        previous, candle = candles[index - 1], candles[index]
        atr += (true_ranges[index] - atr) / length
        middle = (candle.high + candle.low) / 2
        basic_upper, basic_lower = middle + multiplier * atr, middle - multiplier * atr
        if basic_upper < upper or previous.close > upper:
            upper = basic_upper
        if basic_lower > lower or previous.close < lower:
            lower = basic_lower
        bullish = candle.close >= lower if bullish else candle.close > upper
    return bullish


def rsi(candles, length=14):
    changes = [current.close - previous.close for previous, current in zip(candles, candles[1:])]
    if len(changes) < length:
        return None
    gains = sum(max(change, 0) for change in changes[:length]) / length
    losses = sum(max(-change, 0) for change in changes[:length]) / length
    for change in changes[length:]:
        gains = (gains * (length - 1) + max(change, 0)) / length
        losses = (losses * (length - 1) + max(-change, 0)) / length
    return 100 - 100 / (1 + gains / losses) if losses else 100


def rsi_with_running_mark(closed, now, seconds, mark_price):
    """Calculate RSI from closed mark candles plus the current mark-price candle."""
    current = now // seconds * seconds
    if not closed or closed[-1].time != current - seconds:
        return None
    mark = float(mark_price)
    running = Candle(current, mark, mark, mark, mark, 0)
    return rsi([*closed, running])


def bollinger_bands(candles):
    if len(candles) < 20:
        return None, None
    closes = [candle.close for candle in candles[-20:]]
    middle = mean(closes)
    spread = 2 * pstdev(closes)
    return middle + spread, middle - spread


def bollinger_long_signal(closed):
    _, lower_band = bollinger_bands(closed)
    if lower_band is None:
        return None
    momentum = rsi(closed)
    if momentum is not None and momentum < 32 and closed[-1].close < lower_band:
        return closed[-1]
    return None


def bollinger_short_signal(closed):
    upper_band, _ = bollinger_bands(closed)
    if upper_band is None:
        return None
    momentum = rsi(closed)
    if momentum is not None and momentum > 71 and closed[-1].close > upper_band:
        return closed[-1]
    return None


def rsi_exit(traded, seconds, now, position_size, *, short_threshold=20):
    if not traded or not traded[-1].time <= now < traded[-1].time + seconds:
        return False
    current_rsi = rsi(traded)
    return current_rsi is not None and (
        (position_size > 0 and current_rsi > 71) or (position_size < 0 and current_rsi <= short_threshold)
    )
