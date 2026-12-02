"""Read BTC and ETH option quotes and preview the strategy's daily pair."""

from datetime import datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation

from options_strategy import RULES, Option, delta_gap, plan_entry


IST = timezone(timedelta(hours=5, minutes=30))
OPTIONS_TICKERS = "/v2/tickers?contract_types=call_options,put_options&underlying_asset_symbols=BTC,ETH"


def decimal_value(value):
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def analyze_chain(tickers, now):
    local_now = now.astimezone(IST)
    daily = datetime.combine(local_now.date(), time(17, 30), IST)
    if daily <= local_now:
        daily += timedelta(days=1)
    chains = {asset: {"spot": None, "rows": [], "daily_expiry": daily.date().isoformat()}
              for asset in RULES}
    daily_contracts = {asset: [] for asset in RULES}
    spot_samples = {}
    for ticker in tickers:
        symbol = ticker.get("symbol") or ""
        parts = symbol.split("-")
        if len(parts) != 4 or parts[0] not in ("C", "P") or parts[1] not in RULES:
            continue
        prefix, asset, strike_text, expiry_text = parts
        try:
            expiry = datetime.combine(datetime.strptime(expiry_text, "%d%m%y").date(), time(17, 30), IST)
        except ValueError:
            continue
        strike = decimal_value(strike_text)
        if strike is None or strike <= 0 or expiry <= local_now:
            continue
        kind = "call" if prefix == "C" else "put"
        greeks = ticker.get("greeks") or {}
        quotes = ticker.get("quotes") or {}
        delta = decimal_value(greeks.get("delta"))
        spot = decimal_value(ticker.get("spot_price"))
        timestamp = decimal_value(ticker.get("timestamp")) or Decimal(0)
        if spot is not None and spot > 0 and (asset not in spot_samples or timestamp > spot_samples[asset][0]):
            spot_samples[asset] = (timestamp, spot)
        chains[asset]["rows"].append({
            "symbol": symbol, "kind": kind, "strike": str(strike), "expiry": expiry.date().isoformat(),
            "product_id": ticker.get("product_id"), "status": ticker.get("product_trading_status"),
            "contract_value": ticker.get("contract_value"),
            "delta": str(delta) if delta is not None else None,
            "bid": quotes.get("best_bid"), "ask": quotes.get("best_ask"), "mark": ticker.get("mark_price"),
            "iv": quotes.get("mark_iv"), "oi": ticker.get("oi_contracts"), "volume": ticker.get("volume"),
            "gamma": greeks.get("gamma"), "theta": greeks.get("theta"), "vega": greeks.get("vega"),
        })
        if expiry == daily and ticker.get("product_trading_status") == "operational":
            daily_contracts[asset].append(Option(symbol, asset, expiry, kind, strike, delta))
    for asset, chain in chains.items():
        chain["rows"].sort(key=lambda row: (row["expiry"], Decimal(row["strike"]), row["kind"]))
        spot = spot_samples.get(asset, (None, None))[1]
        chain["spot"] = str(spot) if spot is not None else None
        pair = plan_entry(daily_contracts[asset], asset, daily, spot, 1) if spot is not None else None
        chain["pair"] = {
            "call": pair.call.symbol, "put": pair.put.symbol,
            "call_delta": str(pair.call.delta), "put_delta": str(pair.put.delta),
            "delta_gap": str(delta_gap(pair.call, pair.put)),
        } if pair else None
    return chains
