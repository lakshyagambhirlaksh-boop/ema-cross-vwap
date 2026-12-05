"""Persist and execute BTC and ETH daily options plans on Delta India."""

import json
import logging
import time
from datetime import datetime, time as clock_time, timedelta
from pathlib import Path
from threading import Event, Lock, Thread
from urllib.parse import urlencode
from uuid import uuid4

from live_strategy import write_state
from options_chain import IST, OPTIONS_TICKERS, analyze_chain, decimal_value
from delta_strategy import fetch_candles, supertrend_bullish
from options_strategy import ASSETS, calendar_pair


MAX_ATTEMPTS = 21
TERMINAL = {"cancelled", "closed", "rejected"}
logger = logging.getLogger(__name__)


class LiveOptions:
    def __init__(self, private, public, journal: Path):
        self.private = private
        self.public = public
        self.journal = journal
        self.lock = Lock()
        self.wake = Event()
        self.state = json.loads(journal.read_text()) if journal.exists() else {
            "enabled": False, "assets": [], "lots": 1, "cycles": {},
        }
        self.errors = {}

    def save(self, **changes):
        updated = {**self.state, **changes}
        write_state(self.journal, updated)
        self.state = updated

    def start(self, assets, lots):
        if (not isinstance(assets, list) or not assets or
                any(not isinstance(asset, str) or asset not in ASSETS for asset in assets)
                or type(lots) is not int or not 1 <= lots <= 2_147_483_647):
            raise ValueError("Select BTC or ETH and enter a whole number of lots per leg.")
        with self.lock:
            if self.state["enabled"]:
                raise ValueError("Stop the strategy before changing the selected assets.")
            self.save(enabled=True, assets=list(dict.fromkeys(assets)), lots=lots)
        self.wake.set()

    def stop(self):
        with self.lock:
            self.save(enabled=False)
        self.wake.set()

    def update_lots(self, lots):
        with self.lock:
            self.save(lots=lots)
            return self.state["enabled"]

    def status(self):
        with self.lock:
            return {
                "running": self.state["enabled"],
                "positions": sum(len(cycle["holdings"]) for cycle in self.state["cycles"].values()),
                "errors": dict(self.errors), "entry_available": True, "timeframe": None,
            }

    def launch(self):
        Thread(target=self.run, daemon=True, name="delta-options").start()

    def save_cycle(self, asset, cycle):
        with self.lock:
            self.save(cycles={**self.state["cycles"], asset: cycle})

    def run(self):
        while True:
            started = time.monotonic()
            try:
                self.step()
            except (OSError, ValueError, KeyError, ArithmeticError, TypeError) as error:
                self.report_error("Options", error)
            self.wake.wait(max(0, 1 - (time.monotonic() - started)))
            self.wake.clear()

    def report_error(self, asset, error):
        with self.lock:
            message = str(error) if error else None
            if message and self.errors.get(asset) != message:
                logger.warning("Delta options %s: %s", asset, message)
            if message:
                self.errors[asset] = message
            else:
                self.errors.pop(asset, None)

    def step(self):
        with self.lock:
            state = self.state
        if not state["enabled"]:
            return
        now = datetime.now(IST)
        tickers = self.public(OPTIONS_TICKERS)
        if not isinstance(tickers, list) or not tickers:
            raise ValueError("Delta options chain is unavailable.")
        chains = analyze_chain(tickers, now)
        self.report_error("Options", None)
        for asset in dict.fromkeys([*state["assets"], *state["cycles"]]):
            try:
                self.process(asset, chains[asset], now, state["lots"], asset in state["assets"])
            except (OSError, ValueError, KeyError, ArithmeticError, TypeError) as error:
                self.report_error(asset, error)
            else:
                self.report_error(asset, None)

    @staticmethod
    def expiry(date):
        return datetime.combine(datetime.fromisoformat(date).date(), clock_time(17, 30), IST)

    def process(self, asset, chain, now, lots, selected):
        with self.lock:
            if not self.state["enabled"]:
                return
            cycle = self.state["cycles"].get(asset)
        if cycle and not cycle.get("near_expiry"):
            if now < self.expiry(cycle["expiry"]) and (cycle["holdings"] or cycle.get("pending")):
                return  # Legacy legs remain on Delta until their shared expiry.
            if cycle["holdings"] or cycle.get("pending"):
                self.save_cycle(asset, {**cycle, "holdings": {}, "orders": [], "pending": None, "phase": "done"})
            cycle = None
        if cycle and now >= self.expiry(cycle["expiry"]):
            if cycle["holdings"] or cycle.get("pending"):
                self.save_cycle(asset, {**cycle, "holdings": {}, "orders": [], "pending": None, "phase": "done"})
            cycle = None
        if cycle and cycle["phase"] == "blocked":
            raise ValueError("Close retries exhausted. Check the remaining calendar position on Delta.")
        if cycle and cycle["phase"] != "done":
            if now >= self.expiry(cycle["near_expiry"]) and cycle["phase"] != "unwind":
                if cycle.get("pending"):
                    self.execute(asset, cycle)
                    return
                # Delta settles the near short. Close only the still-tradable long.
                holdings = {symbol: position for symbol, position in cycle["holdings"].items()
                            if symbol == cycle["far_symbol"] and position["size"] > 0}
                self.queue_unwind(asset, {**cycle, "holdings": holdings})
                return
            if cycle["phase"] in ("pending", "unwind"):
                row = next((r for r in chain["rows"] if cycle["orders"] and
                            r["symbol"] == cycle["orders"][0]["symbol"]), None)
                if row and not cycle["pending"] and row["status"] not in (None, "operational"):
                    raise ValueError(f"Waiting for Delta market orders to reopen ({row['status']}).")
                self.execute(asset, cycle)
            return
        if not selected or (now.hour, now.minute) != (17, 31):
            return
        today = now.date().isoformat()
        if cycle and cycle.get("entry_day") == today:
            return
        spot = decimal_value(chain["spot"])
        if spot is None or spot <= 0:
            raise ValueError("Delta spot price unavailable.")
        near_date, far_date = (now.date() + timedelta(days=offset) for offset in (1, 2))
        near, far = near_date.isoformat(), far_date.isoformat()
        seconds = 1800
        epoch = int(now.timestamp())
        expected = (epoch // seconds - 1) * seconds
        candles = fetch_candles(self.public, asset + "USD", "30 min", epoch)
        closed = [candle for candle in candles if candle.time <= expected]
        if len(closed) < 11 or closed[-1].time != expected:
            raise ValueError("Waiting for the completed 30-minute Supertrend candle.")
        pair = calendar_pair(chain["rows"], near, far, spot, supertrend_bullish(closed))
        if not pair:
            raise ValueError("No common operational out-of-the-money strike in the two daily expiries.")
        short, long = pair
        multiplier = decimal_value(short["contract_value"])
        if not multiplier or multiplier <= 0 or multiplier != decimal_value(long["contract_value"]):
            raise ValueError("Calendar legs have incompatible contract sizes.")
        if (decimal_value(long["ask"]) or 0) <= 0 or (decimal_value(short["bid"]) or 0) <= 0:
            raise ValueError("Calendar spread has no executable bid or ask.")
        orders = [{"symbol": row["symbol"], "side": side, "left": lots, "reduce_only": False,
                   "product_id": int(row["product_id"]), "attempts": 0}
                  for row, side in ((long, "buy"), (short, "sell"))]
        for order in orders:
            self.verify_position(order["symbol"], order["product_id"], 0)
        cycle = {"expiry": far, "near_expiry": near, "entry_day": today, "far_symbol": long["symbol"],
                 "holdings": {}, "phase": "pending", "orders": orders, "pending": None, "next_attempt": 0}
        self.save_cycle(asset, cycle)
        self.execute(asset, cycle)

    def execute(self, asset, cycle):
        if not cycle["orders"]:
            next_phase = "done" if cycle["phase"] == "unwind" else "open"
            self.save_cycle(asset, {**cycle, "phase": next_phase})
            return
        leg = cycle["orders"][0]
        cid = cycle["pending"]
        if cid:
            response = self.private("GET", "/v2/orders/client_order_id/" + cid)
            if not response.get("success"):
                raise ValueError("Order outcome unknown for " + leg["symbol"] + " (" + cid + ").")
            self.record_fill(asset, cycle, response["result"])
            return
        if time.time() < cycle["next_attempt"]:
            return
        if leg["attempts"] >= MAX_ATTEMPTS:
            self.on_exhaustion(asset, cycle)
            return
        owned = cycle["holdings"].get(leg["symbol"], {}).get("size", 0)
        self.verify_position(leg["symbol"], leg["product_id"], owned)
        cid = self.persist_submission(asset, cycle, leg)
        if cid is None:
            return
        with self.lock:
            cycle = self.state["cycles"][asset]
        response = self.private("POST", "/v2/orders", {
            "product_symbol": leg["symbol"], "side": leg["side"], "size": leg["left"],
            "order_type": "market_order", "time_in_force": "ioc", "reduce_only": leg["reduce_only"],
            "client_order_id": cid,
        })
        if response.get("success"):
            self.record_fill(asset, cycle, response["result"])
        else:
            code = (response.get("error") or {}).get("code", "unknown_error")
            if (not code.startswith("HTTP ") and code not in {
                    "unknown_error", "internal_server_error", "internal_error", "request_timeout",
                    "duplicate_client_order_id", "client_order_id_already_exists"}):
                self.save_cycle(asset, {**cycle, "pending": None})
            raise ValueError(f"Delta rejected {leg['symbol']} ({code}).")

    def verify_position(self, symbol, product_id, owned):
        response = self.private("GET", "/v2/positions?" + urlencode({"product_id": product_id}))
        if not response.get("success"):
            raise ValueError("Could not verify the position for " + symbol + ".")
        if int(response["result"]["size"]) != owned:
            raise ValueError("Delta position differs from the strategy lots for " + symbol + ".")

    def persist_submission(self, asset, cycle, leg):
        prefix = "cal-reduce-" if leg["reduce_only"] else "cal-open-"
        cid = prefix + uuid4().hex[:32 - len(prefix)]
        leg = {**leg, "attempts": leg["attempts"] + 1}
        cycle = {**cycle, "orders": [leg, *cycle["orders"][1:]], "pending": cid, "next_attempt": time.time() + 1}
        with self.lock:
            date = cycle["expiry"] if cycle["phase"] == "unwind" else cycle["near_expiry"]
            if not self.state["enabled"] or datetime.now(IST) >= self.expiry(date):
                return None
            self.save(cycles={**self.state["cycles"], asset: cycle})
        return cid

    def record_fill(self, asset, cycle, order):
        if not order or order["state"] not in TERMINAL:
            return
        leg, *remainder = cycle["orders"]
        filled = int(order["size"]) - int(order["unfilled_size"])
        if not 0 <= filled <= leg["left"]:
            raise ValueError("Unexpected option fill quantity.")
        holdings = dict(cycle["holdings"])
        owned = holdings.get(leg["symbol"], {}).get("size", 0)
        size = owned + (filled if leg["side"] == "buy" else -filled)
        if size:
            holdings[leg["symbol"]] = {"size": size, "product_id": leg["product_id"]}
        else:
            holdings.pop(leg["symbol"], None)
        if filled < leg["left"]:
            remainder.insert(0, {**leg, "left": leg["left"] - filled})
        now = time.time()
        updated = {**cycle, "holdings": holdings, "orders": remainder, "pending": None,
                   "next_attempt": max(cycle["next_attempt"], now)}
        if cycle["phase"] == "unwind" and not holdings and not remainder:
            updated["phase"] = "done"
        self.save_cycle(asset, updated)

    def on_exhaustion(self, asset, cycle):
        if cycle["phase"] == "unwind":
            self.save_cycle(asset, {**cycle, "phase": "blocked"})
            raise ValueError("Unwind retries exhausted. Check remaining legs on Delta.")
        self.queue_unwind(asset, cycle)

    def queue_unwind(self, asset, cycle):
        holdings = sorted(cycle["holdings"].items(), key=lambda item: item[1]["size"] > 0)
        orders = [{"symbol": symbol, "product_id": position["product_id"], "left": abs(position["size"]),
                   "side": "buy" if position["size"] < 0 else "sell", "reduce_only": True, "attempts": 0}
                  for symbol, position in holdings]
        self.save_cycle(asset, {**cycle, "phase": "unwind", "orders": orders})
