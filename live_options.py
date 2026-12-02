"""Persist and execute BTC and ETH daily options plans on Delta India."""

import json
import logging
import time
from datetime import datetime, time as clock_time
from decimal import Decimal
from pathlib import Path
from threading import Event, Lock, Thread
from urllib.parse import urlencode
from uuid import uuid4

from live_strategy import write_state
from options_chain import IST, OPTIONS_TICKERS, analyze_chain, decimal_value
from options_strategy import RULES, Option, plan_adjustment, plan_entry


MAX_ATTEMPTS = 21
TERMINAL = {"cancelled", "closed", "rejected"}
FINAL_PROFIT_RATE = Decimal("0.05")
PROFIT_REENTRY_SECONDS = 15 * 60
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
                any(not isinstance(asset, str) or asset not in RULES for asset in assets)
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
        if cycle and cycle["phase"] == "done" and cycle.get("reenter_at") is not None:
            if now.timestamp() < cycle["reenter_at"]:
                return
            cycle = None
        if cycle and now >= self.expiry(cycle["expiry"]):
            cycle = None
        date = cycle["expiry"] if cycle else chain["daily_expiry"]
        spot = decimal_value(chain["spot"])
        if spot is None or spot <= 0:
            raise ValueError("Delta spot price unavailable.")
        products = {row["symbol"]: row for row in chain["rows"] if row["expiry"] == date}
        expiry = self.expiry(date)
        options = {
            symbol: Option(symbol, asset, expiry, row["kind"], Decimal(row["strike"]),
                           decimal_value(row["delta"]))
            for symbol, row in products.items() if row["status"] == "operational"
        }
        if cycle is None:
            if not selected or clock_time(17) <= now.time() < clock_time(17, 31):
                return
            if not options and products:
                statuses = ", ".join(sorted({row["status"] or "unknown" for row in products.values()}))
                raise ValueError(f"Delta daily options are unavailable for market orders ({statuses}).")
            sellable = [contract for symbol, contract in options.items()
                        if (decimal_value(products[symbol]["bid"]) or 0) > 0]
            plan = plan_entry(sellable, asset, expiry, spot, lots)
            if not plan:
                raise ValueError("No daily call and put meet the distance and delta rules.")
            cycle = {"expiry": date, "lots": lots, "holdings": {}, "phase": "pending", "reference": None}
            cycle = self.plan(asset, cycle, products, plan)
        elif cycle["phase"] == "open":
            if not selected:
                return
            call, put = (options.get(cycle[leg]) for leg in ("call", "put"))
            if call is None or put is None:
                raise ValueError("Active options are missing from the operational chain.")
            plan = plan_adjustment(options.values(), call, put, spot, Decimal(cycle["reference"]), cycle["lots"])
            if not plan:
                return
            cycle = self.plan(asset, cycle, products, plan)
        elif cycle["phase"] == "final":
            if self.final_profit_reached(cycle, products):
                self.queue_unwind(asset, cycle, profit_exit=True)
            return
        if cycle["phase"] in ("pending", "unwind"):
            if cycle["orders"] and not cycle["pending"]:
                row = products.get(cycle["orders"][0]["symbol"])
                if row and row["status"] not in (None, "operational"):
                    raise ValueError(f"Waiting for Delta market orders to reopen ({row['status']}).")
            self.execute(asset, cycle, spot)
        elif cycle["phase"] == "blocked":
            raise ValueError("Unwind retries exhausted. Check remaining legs on Delta.")

    def final_profit_reached(self, cycle, products):
        response = self.private("GET", "/v2/positions/margined")
        if not response.get("success"):
            raise ValueError("Could not read Delta positions for the final profit target.")
        positions = {int(row["product_id"]): row for row in response["result"] if int(row["size"])}
        combined_pnl = short_premium = Decimal(0)
        for symbol, holding in cycle["holdings"].items():
            position = positions.get(holding["product_id"])
            if position is None or int(position["size"]) != holding["size"]:
                raise ValueError("Delta position differs from the strategy lots for " + symbol + ".")
            product = products.get(symbol, {})
            price = decimal_value(position.get("entry_price"))
            multiplier = decimal_value(product.get("contract_value"))
            quote_side = "ask" if holding["size"] < 0 else "bid"
            close_price = decimal_value(product.get(quote_side))
            if price is None or price <= 0 or multiplier is None or multiplier <= 0:
                raise ValueError("Entry premium or contract size is unavailable for " + symbol + ".")
            if close_price is None or close_price <= 0:
                raise ValueError(f"Delta {quote_side} is unavailable for {symbol}.")
            combined_pnl += (close_price - price) * multiplier * holding["size"]
            if holding["size"] < 0:
                short_premium += price * multiplier * abs(holding["size"])
        return short_premium > 0 and combined_pnl >= short_premium * FINAL_PROFIT_RATE

    def plan(self, asset, cycle, products, plan):
        # Equal lots should also represent equal underlying quantities.
        symbols = {plan.call.symbol, plan.put.symbol, *(order.contract.symbol for order in plan.orders)}
        values = {decimal_value(products[symbol]["contract_value"]) for symbol in symbols}
        if len(values) != 1 or None in values or next(iter(values)) <= 0:
            raise ValueError("The option legs have incompatible contract sizes.")
        for order in plan.orders:
            quote = products[order.contract.symbol]["bid" if order.side == "sell" else "ask"]
            if (decimal_value(quote) or 0) <= 0:
                raise ValueError("No market quote to " + order.side + " " + order.contract.symbol + ".")
        for symbol, position in cycle["holdings"].items():
            self.verify_position(symbol, position["product_id"], position["size"])
        orders = [{"symbol": order.contract.symbol, "side": order.side, "left": order.lots,
                   "reduce_only": order.reduce_only, "product_id": int(products[order.contract.symbol]["product_id"]),
                   "attempts": 0} for order in plan.orders]
        cycle = {**cycle, "phase": "pending", "orders": orders, "pending": None, "next_attempt": 0,
                 "planned_call": plan.call.symbol, "planned_put": plan.put.symbol, "final": plan.final}
        self.save_cycle(asset, cycle)
        return cycle

    def execute(self, asset, cycle, spot):
        if not cycle["orders"]:
            next_phase = "done" if cycle["phase"] == "unwind" else "final" if cycle["final"] else "open"
            self.save_cycle(asset, {**cycle, "phase": next_phase, "reference": str(spot),
                                    "call": cycle.get("planned_call"), "put": cycle.get("planned_put")})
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
        prefix = "dn-reduce-" if leg["reduce_only"] else "dn-open-"
        cid = prefix + uuid4().hex[:32 - len(prefix)]
        leg = {**leg, "attempts": leg["attempts"] + 1}
        cycle = {**cycle, "orders": [leg, *cycle["orders"][1:]], "pending": cid, "next_attempt": time.time() + 1}
        with self.lock:
            if not self.state["enabled"] or datetime.now(IST) >= self.expiry(cycle["expiry"]):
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
        if cycle.get("profit_exit") and not holdings and not remainder:
            updated.update(phase="done", reenter_at=now + PROFIT_REENTRY_SECONDS)
        self.save_cycle(asset, updated)

    def on_exhaustion(self, asset, cycle):
        if cycle["phase"] == "unwind":
            self.save_cycle(asset, {**cycle, "phase": "blocked"})
            raise ValueError("Unwind retries exhausted. Check remaining legs on Delta.")
        self.queue_unwind(asset, cycle)

    def queue_unwind(self, asset, cycle, *, profit_exit=False):
        holdings = sorted(cycle["holdings"].items(), key=lambda item: item[1]["size"] > 0)
        orders = [{"symbol": symbol, "product_id": position["product_id"], "left": abs(position["size"]),
                   "side": "buy" if position["size"] < 0 else "sell", "reduce_only": True, "attempts": 0}
                  for symbol, position in holdings]
        self.save_cycle(asset, {**cycle, "phase": "unwind", "orders": orders, "profit_exit": profit_exit})
