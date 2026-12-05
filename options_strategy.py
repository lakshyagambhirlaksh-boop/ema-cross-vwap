"""Select a one-sided, same-strike calendar spread."""

from decimal import Decimal


ASSETS = ("BTC", "ETH")
OTM_DISTANCE = Decimal("0.01")


def calendar_pair(rows, near, far, spot, bullish):
    kind = "call" if bullish else "put"
    boundary = spot * (1 + OTM_DISTANCE if bullish else 1 - OTM_DISTANCE)
    chains = {near: {}, far: {}}
    for row in rows:
        if row["expiry"] in chains and row["kind"] == kind and row["status"] == "operational":
            chains[row["expiry"]][Decimal(row["strike"])] = row
    strikes = chains[near].keys() & chains[far].keys()
    eligible = [strike for strike in strikes if (strike >= boundary if bullish else strike <= boundary)]
    if not eligible:
        return None
    strike = min(eligible) if bullish else max(eligible)
    return chains[near][strike], chains[far][strike]
