"""Plan delta-neutral daily option entries and adjustments."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal


DELTA_TOLERANCE = Decimal("0.02")


@dataclass(frozen=True)
class Rules:
    entry_distance: Decimal
    adjustment_move: Decimal
    wing_width: Decimal


RULES = {
    "BTC": Rules(Decimal("0.02"), Decimal("200"), Decimal("400")),
    "ETH": Rules(Decimal("0.03"), Decimal("20"), Decimal("40")),
}


@dataclass(frozen=True)
class Option:
    symbol: str
    underlying: str
    expiry: datetime
    kind: str
    strike: Decimal
    delta: Decimal | None


@dataclass(frozen=True)
class OrderIntent:
    contract: Option
    side: str
    lots: int
    reduce_only: bool = False


@dataclass(frozen=True)
class Adjustment:
    orders: tuple[OrderIntent, ...]
    call: Option
    put: Option
    final: bool = False


def delta_gap(first, second):
    """Return the difference between two valid option delta magnitudes."""
    for contract in (first, second):
        delta = contract.delta
        if delta is None or not delta.is_finite():
            return None
        if contract.kind == "call" and not 0 < delta <= 1:
            return None
        if contract.kind == "put" and not -1 <= delta < 0:
            return None
    return abs(abs(first.delta) - abs(second.delta))


def same_chain(options, underlying, expiry):
    return [option for option in options if option.underlying == underlying and option.expiry == expiry]


def plan_entry(options, underlying, expiry, spot, lots):
    if type(lots) is not int or lots < 1 or not spot.is_finite() or spot <= 0:
        raise ValueError("Entry requires a positive price and a whole number of lots.")
    distance = RULES[underlying].entry_distance
    chain = same_chain(options, underlying, expiry)
    calls = [o for o in chain if o.kind == "call" and o.strike >= spot * (1 + distance)]
    puts = [o for o in chain if o.kind == "put" and o.strike <= spot * (1 - distance)]
    candidates = []
    for call in calls:
        for put in puts:
            gap = delta_gap(call, put)
            if gap is not None and gap <= DELTA_TOLERANCE:
                candidates.append((gap, call.strike - put.strike, call.symbol, put.symbol, call, put))
    if not candidates:
        return None
    *_, call, put = min(candidates, key=lambda match: match[:4])
    return Adjustment((OrderIntent(call, "sell", lots), OrderIntent(put, "sell", lots)), call, put)


def plan_adjustment(options, call, put, spot, reference, lots, *, final=False):
    """Return an ordered roll or conversion plan for live fills to execute."""
    if final:
        return None
    if (call.underlying != put.underlying or call.expiry != put.expiry
            or call.kind != "call" or put.kind != "put" or put.strike >= call.strike):
        raise ValueError("Adjustment requires a short call and put on the same chain.")
    if (type(lots) is not int or lots < 1 or not spot.is_finite() or spot <= 0
            or not reference.is_finite() or reference <= 0):
        raise ValueError("Adjustment requires positive prices and a whole number of lots.")
    rules = RULES[call.underlying]
    chain = same_chain(options, call.underlying, call.expiry)
    by_strike = {(option.kind, option.strike): option for option in chain}
    if spot >= call.strike or spot <= put.strike:
        rising = spot >= call.strike
        kept, retired = (call, put) if rising else (put, call)
        middle = kept.strike
        replacement = by_strike.get((retired.kind, middle))
        upper = by_strike.get(("call", middle + rules.wing_width))
        lower = by_strike.get(("put", middle - rules.wing_width))
        if replacement is None or upper is None or lower is None:
            return None
        return Adjustment(
            (OrderIntent(retired, "buy", lots, reduce_only=True),
             OrderIntent(upper, "buy", lots),
             OrderIntent(lower, "buy", lots),
             OrderIntent(replacement, "sell", lots)),
            call if rising else replacement, replacement if rising else put, final=True,
        )

    move = spot - reference
    if abs(move) < rules.adjustment_move:
        return None
    current_call = by_strike.get(("call", call.strike))
    current_put = by_strike.get(("put", put.strike))
    if current_call is None or current_put is None:
        return None
    gap = delta_gap(current_call, current_put)
    if gap is None or gap <= DELTA_TOLERANCE:
        return None
    rising = move > 0
    kept, retired = (current_call, current_put) if rising else (current_put, current_call)
    candidates = []
    for option in chain:
        if option.kind != retired.kind or option.symbol == retired.symbol:
            continue
        if not (option.strike < spot if rising else option.strike > spot):
            continue
        gap = delta_gap(option, kept)
        if gap is not None and gap <= DELTA_TOLERANCE:
            candidates.append((gap, abs(option.strike - spot), option.symbol, option))
    if not candidates:
        return None
    replacement = min(candidates, key=lambda match: match[:3])[-1]
    return Adjustment(
        (OrderIntent(retired, "buy", lots, reduce_only=True), OrderIntent(replacement, "sell", lots)),
        call if rising else replacement, replacement if rising else put,
    )
