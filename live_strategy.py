"""Run the Delta strategy and reconcile its positions with the exchange."""

import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, ROUND_HALF_UP
from threading import Event, Lock, Thread
from urllib.parse import urlencode
from uuid import uuid4

from delta_client import tradeable_product
from delta_strategy import (
    RESOLUTIONS, ema_latest_crossover_entry, ema_only_entry, fetch_candles,
    rsi_exit, rsi_with_running_mark,
)


logger = logging.getLogger(__name__)
MAKER_INTERVAL = 2
MAKER_MAX_EDITS = 9
MAKER_DEADLINE = 19
EMA_MAKER_CHECKS = 5
# Five checks at 2, 4, 6, 8 and 10 seconds. Start cancellation at 12.
EMA_MAKER_SECONDS = (EMA_MAKER_CHECKS + 1) * MAKER_INTERVAL
PROTECTION_DELAY = 10
MAX_ORDER_ATTEMPTS = 50
# Keep the existing ETH journal identifier so open trades resume after deployment.
EMA_STRATEGIES = {"ETHUSD": "ema921_eth", "SOLUSD": "ema921_sol"}
FUTURES = tuple(EMA_STRATEGIES)
MARK_STRATEGIES = ("ema921", *EMA_STRATEGIES.values())
EMA_TIMEFRAME = "15 min"


class DeltaOrderError(ValueError):
    def __init__(self, method, path, code):
        super().__init__(f"Delta rejected {method} {path.split('?')[0]} ({code}).")
        self.code = str(code)

    @property
    def outcome_unknown(self):
        return self.code.startswith("HTTP ") or self.code in (
            "unknown_error", "internal_server_error", "internal_error", "request_timeout",
            "duplicate_client_order_id",
        )


def write_state(path, state):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(state), encoding="utf-8")
    temporary.replace(path)


def strategy_order_id(prefix):
    return prefix + uuid4().hex[:32 - len(prefix)]


class LiveStrategy:
    def __init__(self, private, public, journal):
        self.private = private
        self.public = public
        self.journal = journal
        self.run_config = journal.with_suffix(".ema921.run.json")
        self.lock = Lock()
        self.wake = Event()
        saved_settings = json.loads(self.run_config.read_text()) if self.run_config.exists() else {}
        self.settings = {symbol: settings for symbol, settings in saved_settings.items()
                         if symbol in FUTURES}
        self.enabled = bool(self.settings)
        self.errors = {}
        self.close_requests = {}
        self.trades = json.loads(journal.read_text()) if journal.exists() else {}
        self.started_at = time.time() if self.enabled else 0
        self.scans = {}
        self.start_crossover_pending = set()

    def launch(self):
        Thread(target=self.run, daemon=True, name="delta-strategy").start()

    def stop(self):
        with self.lock:
            self.enabled = False
            self.start_crossover_pending.clear()
            write_state(self.run_config, {})
        self.wake.set()

    def start(self, assets, lots, timeframe=EMA_TIMEFRAME):
        if (not isinstance(assets, list) or not assets or
                any(symbol not in FUTURES for symbol in assets) or
                type(lots) is not int or not 1 <= lots <= 2_147_483_647):
            raise ValueError("Select supported futures contracts and enter a positive whole number of lots.")
        if not isinstance(timeframe, str) or timeframe not in RESOLUTIONS:
            raise ValueError("Select a supported timeframe.")
        self.call("GET", "/v2/positions/margined")
        products = {}
        for symbol in dict.fromkeys(assets):
            product = tradeable_product(self.public, symbol)
            products[symbol] = {"id": int(product["id"]), "tick": str(product["tick_size"]),
                                "timeframe": timeframe, "lots": lots}
        with self.lock:
            if self.enabled:
                raise ValueError("Stop new entries before changing strategy settings.")
            write_state(self.run_config, products)
            self.settings = products
            self.started_at = time.time()
            self.scans.clear()
            self.start_crossover_pending = set(products).difference(self.trades)
            self.enabled = True
        self.wake.set()

    def update_lots(self, lots):
        with self.lock:
            if not self.enabled:
                return False
            settings = {symbol: {**product, "lots": lots} for symbol, product in self.settings.items()}
            write_state(self.run_config, settings)
            self.settings = settings
            return True

    def request_close(self, symbol, product_id, size, entry_price):
        with self.lock:
            if symbol in self.close_requests:
                return
            self.close_requests[symbol] = (product_id, size, entry_price)
        self.wake.set()

    def close_requested_position(self, symbol, trade, request):
        product_id, expected_size, expected_entry = request
        if not trade and int(self.public("/v2/products/" + symbol)["id"]) != product_id:
            raise ValueError("Contract changed before the close request. Refresh and try again.")
        position = self.position(product_id)
        size = int(position["size"])
        if not size:
            return
        if size != expected_size or Decimal(str(position["entry_price"])) != expected_entry:
            raise ValueError("Position changed before the close request. Refresh and try again.")
        if trade:
            if (trade["id"] != product_id or (size > 0) != (trade["side"] == "buy")
                    or abs(size) > trade["lots"]):
                raise ValueError("Position differs from the strategy journal. Check Delta.")
            if "maker" in trade:
                raise ValueError("The entry order is still being reconciled. Try again shortly.")
            trade = {key: value for key, value in trade.items() if key != "reverse_after_exit"}
            if trade.get("limit_exit"):
                trade = self.save_limit_exit(symbol, trade, reason="ema-manual-close-")
                self.manage_limit_exit(symbol, trade, size)
                return
        else:
            trade = {"id": product_id, "side": "buy" if size > 0 else "sell",
                     "lots": abs(size)}
        self.start_limit_exit(symbol, {**trade, "filled": True}, size, "ema-manual-close-")

    def status(self):
        with self.lock:
            timeframe = next(iter(self.settings.values()), {}).get("timeframe", EMA_TIMEFRAME)
            return {"running": self.enabled, "positions": len(self.trades), "errors": dict(self.errors),
                    "contracts": list(self.settings) if self.enabled else [],
                    "timeframe": timeframe, "entry_available": True}

    def position_timeframe(self, symbol):
        with self.lock:
            return (self.trades.get(symbol, {}).get("timeframe")
                    or self.settings.get(symbol, {}).get("timeframe")
                    or next(iter(self.settings.values()), {}).get("timeframe", EMA_TIMEFRAME))

    def save_trade(self, symbol, trade):
        # Called with the lock held. Persist before sending an entry.
        updated = dict(self.trades)
        if trade is None:
            updated.pop(symbol, None)
        else:
            updated[symbol] = trade
        write_state(self.journal, updated)
        self.trades = updated

    def call(self, method, path, body=None):
        response = self.private(method, path, body)
        if response.get("success") is not True:
            code = (response.get("error") or {}).get("code", "unknown_error")
            raise DeltaOrderError(method, path, code)
        return response.get("result")

    def position(self, product_id):
        return self.call("GET", "/v2/positions?" + urlencode({"product_id": product_id}))

    def market_entry(self, symbol, side, lots, *, client_id):
        return self.call("POST", "/v2/orders", {
            "product_symbol": symbol, "side": side, "size": lots, "order_type": "market_order",
            "time_in_force": "ioc", "reduce_only": False, "client_order_id": client_id,
        })

    def maker_quote(self, symbol, side):
        book = self.public("/v2/l2orderbook/" + symbol + "?depth=1")
        if not book.get("buy") or not book.get("sell"):
            raise ValueError("Delta order book has no bid or ask.")
        bid, ask = (Decimal(str(book[key][0]["price"])) for key in ("buy", "sell"))
        if not all(price.is_finite() for price in (bid, ask)) or not 0 < bid < ask:
            raise ValueError("Delta did not return a usable bid and ask.")
        return bid if side == "buy" else ask

    def mark_price(self, symbol):
        price = Decimal(str(self.public("/v2/tickers/" + symbol)["mark_price"]))
        if not price.is_finite() or price <= 0:
            raise ValueError("Delta did not return a usable mark price.")
        return price

    def save_maker(self, symbol, trade, **changes):
        updated = {**trade, "maker": {**trade["maker"], **changes}}
        with self.lock:
            self.save_trade(symbol, updated)
        return updated

    def submit_maker(self, symbol, trade, price):
        try:
            self.call("POST", "/v2/orders", {
                "product_symbol": symbol, "side": trade["side"], "size": trade["lots"],
                "order_type": "limit_order", "limit_price": format(price, "f"),
                "time_in_force": "gtc", "post_only": True, "client_order_id": trade["client_id"],
            })
        except DeltaOrderError as error:
            if error.outcome_unknown:
                raise
            post_only = "post_only" in error.code
            self.save_maker(symbol, trade, rejected=True,
                            no_fallback=trade["maker"].get("no_fallback", False) or not post_only)
            if not post_only:
                raise

    def find_order(self, product_id, client_id):
        try:
            return self.call("GET", "/v2/orders/client_order_id/" + client_id)
        except DeltaOrderError as error:
            if error.code != "order_not_found":
                raise
        query = urlencode({"product_ids": product_id, "states": "open,pending"})
        active = self.call("GET", "/v2/orders?" + query)
        return next((item for item in active if item.get("client_order_id") == client_id), None)

    def maker_running(self, trade):
        maker = trade["maker"]
        return (self.enabled and self.started_at == maker["run_started"]
                and time.time() < maker.get("expires", float("inf")))

    @staticmethod
    def entry_prefix(trade):
        if trade.get("strategy") == "ema921_sol":
            return "sol-ema921-entry-"
        if trade.get("strategy") == "ema921_eth":
            return "eth-ema921-entry-"
        if trade.get("strategy") == "ema921":
            return "ema921-entry-"
        if trade.get("strategy") == "ema20":
            return "ema20-entry-"
        return "bb-entry-" if trade.get("entry_target") else "ema-entry-"

    @staticmethod
    def entry_target_for_price(trade, price):
        target = Decimal(trade["entry_target"])
        alternate = trade.get("target_30")
        distance = target - price if trade["side"] == "buy" else price - target
        if alternate is not None and distance > price * Decimal("0.012"):
            return Decimal(alternate)
        return target

    def maker_price_is_safe(self, trade, price):
        if trade.get("strategy") in EMA_STRATEGIES.values():
            return price.is_finite() and price > 0
        stop = Decimal(trade["stop"])
        if trade.get("entry_target"):
            target = self.entry_target_for_price(trade, price)
            return stop < price < target if trade["side"] == "buy" else target < price < stop
        return price > stop if trade["side"] == "buy" else price < stop

    def finish_maker(self, symbol, trade, filled, fallback):
        final = {key: value for key, value in trade.items() if key != "maker"}
        if filled:
            # Cancel the remaining maker size before protecting a partial fill.
            with self.lock:
                self.save_trade(symbol, final)
            self.manage(symbol, final, int(time.time()))
            return
        if fallback:
            price = self.maker_quote(symbol, trade["side"])
            mark_safe = trade.get("strategy") not in MARK_STRATEGIES or self.maker_price_is_safe(trade, self.mark_price(symbol))
            if mark_safe and self.maker_price_is_safe(trade, price) and not int(self.position(trade["id"])["size"]):
                final["client_id"] = strategy_order_id(self.entry_prefix(trade))
                with self.lock:
                    if self.maker_running(trade):
                        self.save_trade(symbol, final)
                    else:
                        self.save_trade(symbol, None)
                        return
                try:
                    self.market_entry(symbol, final["side"], final["lots"], client_id=final["client_id"])
                except DeltaOrderError as error:
                    if not error.outcome_unknown:
                        with self.lock:
                            self.save_trade(symbol, None)
                    raise
                self.manage(symbol, final, int(time.time()))
                return
        with self.lock:
            self.save_trade(symbol, None)

    def cancel_maker(self, symbol, trade, order, fallback):
        trade = self.save_maker(symbol, trade, cancel_requested=True)
        cancelled = self.call("DELETE", "/v2/orders", {"id": order["id"], "product_id": trade["id"]})
        if cancelled and cancelled.get("state") in ("closed", "cancelled"):
            filled = int(cancelled["size"]) - int(cancelled["unfilled_size"])
            self.finish_maker(symbol, trade, filled, fallback and not filled)

    def manage_maker(self, symbol, trade):
        maker = trade["maker"]
        ema_entry = trade.get("strategy") in ("ema20", *MARK_STRATEGIES)
        max_checks = EMA_MAKER_CHECKS if ema_entry else MAKER_MAX_EDITS
        now = time.time()
        with self.lock:
            allowed = self.maker_running(trade)
        expired = now >= maker["deadline"]
        if allowed and not expired and now < maker["next_check"]:
            return
        if ema_entry and allowed and not expired:
            if maker["checks"] >= max_checks:
                return
            # Count each scheduled check once, even when the Delta request fails.
            # Keep replacements on the original timeline and skip missed slots.
            started = maker["deadline"] - EMA_MAKER_SECONDS
            checks = max(maker["checks"] + 1, int((now - started) // MAKER_INTERVAL))
            trade = self.save_maker(symbol, trade, checks=checks,
                                    next_check=started + (checks + 1) * MAKER_INTERVAL)
            maker = trade["maker"]

        rejected = maker.get("rejected", False)
        order = None if rejected else self.find_order(trade["id"], trade["client_id"])
        if not rejected and not order:
            if int(self.position(trade["id"])["size"]):
                self.finish_maker(symbol, trade, True, False)
                return
            trade = self.save_maker(symbol, trade, rejected=True, no_fallback=True)
            maker = trade["maker"]
            rejected = True
        now = time.time()
        expired = now >= maker["deadline"]
        with self.lock:
            allowed = self.maker_running(trade)
        if order:
            state = order["state"]
            filled = int(order["size"]) - int(order["unfilled_size"])
            if state not in ("closed", "cancelled", "rejected"):
                if not allowed or expired or filled:
                    self.cancel_maker(symbol, trade, order, allowed and expired and not maker.get("no_fallback"))
                    return
            else:
                post_only = "post_only" in (order.get("cancellation_reason") or "")
                rejected = state == "rejected" or post_only
                if state == "rejected" and not post_only and not maker.get("no_fallback"):
                    trade = self.save_maker(symbol, trade, no_fallback=True)
                    maker = trade["maker"]
                if filled or not allowed or not rejected:
                    fallback = (allowed and expired and not filled and not maker.get("no_fallback")
                                and not rejected and maker.get("cancel_requested"))
                    self.finish_maker(symbol, trade, filled, fallback)
                    return
        replacements = maker.get("replacements", 0)
        if not ema_entry and rejected and replacements >= MAX_ORDER_ATTEMPTS - 1:
            fallback = allowed and not maker.get("no_fallback")
            self.finish_maker(symbol, trade, 0, fallback)
            if not fallback:
                raise ValueError("Entry abandoned after 50 rejected attempts.")
            return
        if (not ema_entry and allowed and rejected
                and (expired or maker["checks"] >= max_checks)):
            # A rejection can arrive after the resting-order window has elapsed.
            trade = self.save_maker(symbol, trade, rejected=True, deadline=now + MAKER_DEADLINE,
                                    next_check=now + MAKER_INTERVAL, checks=0, no_fallback=True)
            return
        if not allowed or expired:
            fallback = allowed and expired and not maker.get("no_fallback")
            self.finish_maker(symbol, trade, 0, fallback)
            return
        if not ema_entry and maker["checks"] >= max_checks:
            return

        price = self.maker_quote(symbol, trade["side"])
        now = time.time()
        with self.lock:
            allowed = self.maker_running(trade)
        if not allowed or now >= maker["deadline"]:
            return
        mark_safe = trade.get("strategy") not in MARK_STRATEGIES or self.maker_price_is_safe(trade, self.mark_price(symbol))
        if not mark_safe or not self.maker_price_is_safe(trade, price):
            if rejected:
                self.finish_maker(symbol, trade, 0, False)
            else:
                trade = self.save_maker(symbol, trade, deadline=now, no_fallback=True)
                self.cancel_maker(symbol, trade, order, False)
            return
        now = time.time()
        if now >= maker["deadline"]:
            return
        if not ema_entry:
            trade = self.save_maker(symbol, trade, checks=maker["checks"] + 1,
                                    next_check=now + MAKER_INTERVAL)
        if rejected:
            if int(self.position(trade["id"])["size"]):
                self.finish_maker(symbol, trade, True, False)
                return
            with self.lock:
                if not self.maker_running(trade) or time.time() >= maker["deadline"]:
                    return
            trade = {**trade, "client_id": strategy_order_id(self.entry_prefix(trade))}
            deadline = maker["deadline"] if ema_entry else time.time() + MAKER_DEADLINE
            trade = self.save_maker(symbol, trade, rejected=False, replacements=replacements + 1,
                                    deadline=deadline, checks=trade["maker"]["checks"] if ema_entry else 0,
                                    cancel_requested=False, no_fallback=not ema_entry or maker.get("no_fallback", False))
            self.submit_maker(symbol, trade, price)
        elif price != Decimal(str(order["limit_price"])):
            self.call("PUT", "/v2/orders", {"id": order["id"], "product_id": trade["id"],
                                           "limit_price": format(price, "f"), "post_only": True})

    def protect(self, symbol, trade, size, position):
        entry = Decimal(str(position["entry_price"]))
        stop = Decimal(trade["stop"])
        tick = Decimal(trade["tick"])
        direction = 1 if size > 0 else -1
        risk = direction * (entry - stop)
        if trade.get("strategy") == "ema921":
            ratio = Decimal("1.2" if size > 0 else "1.5")
        else:
            ratio = Decimal("1.5")
        target = ((entry + direction * ratio * risk) / tick).quantize(
            Decimal("1"), rounding=ROUND_HALF_UP) * tick
        if trade.get("entry_target"):
            target = self.entry_target_for_price(trade, entry)
        if risk <= 0 or direction * (target - entry) <= 0 or target <= 0:
            raise ValueError("Fill was outside the valid stop range.")
        with self.lock:
            self.save_trade(symbol, {**trade, "stop": format(stop, "f"), "protected": True,
                                     "software_target": format(target, "f"),
                                     "protection_due": time.time() + PROTECTION_DELAY,
                                     "protection_size": abs(size)})

    def place_protection_order(self, symbol, trade, order_kind, trigger_price):
        side = "sell" if trade["side"] == "buy" else "buy"
        client_id = trade.get(order_kind + "_client_id") or strategy_order_id(
            "ema-sl-" if order_kind == "stop" else "ema-tp-"
        )
        trade = {**trade, order_kind + "_client_id": client_id}
        with self.lock:
            self.save_trade(symbol, trade)
        order = {
            "product_id": trade["id"], "product_symbol": symbol,
            "side": side, "size": trade["protection_size"],
            "order_type": "limit_order", "limit_price": format(trigger_price, "f"),
            "time_in_force": "gtc", "reduce_only": True, "client_order_id": client_id,
        }
        if order_kind == "stop":
            order.update({
                "stop_order_type": "stop_loss_order", "stop_price": format(trigger_price, "f"),
                "stop_trigger_method": "mark_price",
            })
        self.call("POST", "/v2/orders", order)

    def ensure_protection_orders(self, symbol, trade):
        if time.time() < trade.get("protection_due", 0):
            return
        if not trade.get("stop_client_id"):
            self.place_protection_order(symbol, trade, "stop", Decimal(trade["stop"]))
            trade = self.trades[symbol]
        if not trade.get("target_client_id"):
            self.place_protection_order(symbol, trade, "target", Decimal(trade["software_target"]))
            trade = self.trades[symbol]
        with self.lock:
            self.save_trade(symbol, {**trade, "protection_due": None})

    def cancel_target_order(self, trade):
        client_id = trade.get("target_client_id")
        if not client_id:
            return True
        order = self.find_order(trade["id"], client_id)
        if not order or order["state"] in ("closed", "cancelled", "rejected"):
            return True
        cancelled = self.call("DELETE", "/v2/orders", {"id": order["id"], "product_id": trade["id"]})
        return bool(cancelled and cancelled.get("state") in ("closed", "cancelled"))

    def prepare_ema_position(self, symbol, trade):
        if trade.get("filled") and trade.get("strategy") == EMA_STRATEGIES[symbol]:
            return trade
        for key in ("stop_client_id", "target_client_id"):
            client_id = trade.get(key)
            if client_id and not self.cancel_target_order({**trade, "target_client_id": client_id}):
                return None
        updated = {key: value for key, value in trade.items() if key not in (
            "stop", "software_target", "stop_client_id", "target_client_id", "protected",
            "protection_due", "protection_size",
        )}
        # Delta has confirmed the position. A later flat reading is a completed
        # exit, not an unresolved entry that could block this symbol's reversal.
        updated.update(strategy=EMA_STRATEGIES[symbol], filled=True)
        with self.lock:
            self.save_trade(symbol, updated)
        return updated

    def save_limit_exit(self, symbol, trade, **changes):
        updated = {**trade, "limit_exit": {**trade["limit_exit"], **changes}}
        with self.lock:
            self.save_trade(symbol, updated)
        return updated

    def start_limit_exit(self, symbol, trade, size, reason):
        started = time.time()
        trade = {**trade, "limit_exit": {
            "reason": reason, "started": started, "fallback_at": started + 12,
            "next_check": started, "market_attempts": 0,
        }}
        with self.lock:
            self.save_trade(symbol, trade)
        self.manage_limit_exit(symbol, trade, size)

    def manage_limit_exit(self, symbol, trade, size):
        if trade.get("target_client_id"):
            if not self.cancel_target_order(trade):
                return
            trade = {**trade, "target_client_id": None}
            with self.lock:
                self.save_trade(symbol, trade)
            remaining = int(self.position(trade["id"])["size"])
            if not remaining or (remaining > 0) != (size > 0) or abs(remaining) > trade["lots"]:
                return
            size = remaining
        state = trade["limit_exit"]
        now = time.time()
        if "fallback_at" not in state:
            started = state.get("started", state.get("deadline", now + 12) - 20)
            trade = self.save_limit_exit(symbol, trade, started=started,
                                         fallback_at=started + 12, next_check=min(state.get("next_check", now), now))
            state = trade["limit_exit"]
        if now < state["next_check"]:
            return
        side = "sell" if size > 0 else "buy"

        # Reconcile a submitted market close before retrying it; never stack close orders.
        market_client_id = state.get("market_client_id")
        if market_client_id:
            market_order = self.find_order(trade["id"], market_client_id)
            if market_order and market_order["state"] not in ("closed", "cancelled", "rejected"):
                self.save_limit_exit(symbol, trade, next_check=now + MAKER_INTERVAL)
                return
            position = self.position(trade["id"])
            remaining = int(position["size"])
            if not remaining:
                # Let manage() reconcile the close and any pending reversal.
                return
            if (remaining > 0) != (size > 0) or abs(remaining) > trade["lots"]:
                raise ValueError("Position changed during market close. Check Delta.")
            size = remaining
            trade = self.save_limit_exit(symbol, trade, market_client_id=None,
                                         client_id=None, next_check=now + MAKER_INTERVAL)
            return

        # After five 2-second checks (12 seconds from the request), cancel the
        # resting maker close and market-close only the still-open reduce-only size.
        if now >= state["fallback_at"]:
            client_id = state.get("client_id")
            if client_id:
                order = self.find_order(trade["id"], client_id)
                if order and order["state"] not in ("closed", "cancelled", "rejected"):
                    cancelled = self.call("DELETE", "/v2/orders", {
                        "id": order["id"], "product_id": trade["id"],
                    })
                    if not cancelled or cancelled.get("state") not in ("closed", "cancelled", "rejected"):
                        self.save_limit_exit(symbol, trade, next_check=now + MAKER_INTERVAL)
                        return
                trade = self.save_limit_exit(symbol, trade, client_id=None)
            position = self.position(trade["id"])
            remaining = int(position["size"])
            if not remaining:
                # A maker fill can race cancellation. Preserve the reversal.
                return
            if (remaining > 0) != (size > 0) or abs(remaining) > trade["lots"]:
                raise ValueError("Position changed before market close. Check Delta.")
            attempts = int(state.get("market_attempts", 0))
            if attempts >= MAX_ORDER_ATTEMPTS:
                raise ValueError("Market close retry limit reached after 50 attempts. Position remains open.")
            market_client_id = strategy_order_id(state["reason"])
            trade = self.save_limit_exit(symbol, trade, market_client_id=market_client_id,
                                         market_attempts=attempts + 1, next_check=now + MAKER_INTERVAL)
            try:
                self.call("POST", "/v2/orders", {
                    "product_symbol": symbol, "side": side, "size": abs(remaining),
                    "order_type": "market_order", "time_in_force": "ioc",
                    "reduce_only": True, "client_order_id": market_client_id,
                })
            except DeltaOrderError as error:
                if not error.outcome_unknown:
                    self.save_limit_exit(symbol, trade, market_client_id=None)
                raise
            return

        client_id = state.get("client_id")
        order = self.find_order(trade["id"], client_id) if client_id else None
        if client_id and (not order or order["state"] in ("closed", "cancelled", "rejected")):
            remaining = int(self.position(trade["id"])["size"])
            if not remaining or (remaining > 0) != (size > 0) or abs(remaining) > trade["lots"]:
                return
            size = remaining
            trade = self.save_limit_exit(symbol, trade, client_id=None)
            order = None
        price = self.maker_quote(symbol, side)
        trade = self.save_limit_exit(symbol, trade, next_check=time.time() + MAKER_INTERVAL)
        if order:
            if price != Decimal(str(order["limit_price"])):
                self.call("PUT", "/v2/orders", {
                    "id": order["id"], "product_id": trade["id"],
                    "limit_price": format(price, "f"), "post_only": True,
                })
        else:
            client_id = strategy_order_id(state["reason"])
            trade = self.save_limit_exit(symbol, trade, client_id=client_id)
            try:
                self.call("POST", "/v2/orders", {
                    "product_symbol": symbol, "side": side, "size": abs(size),
                    "order_type": "limit_order", "limit_price": format(price, "f"),
                    "time_in_force": "gtc", "post_only": True, "reduce_only": True,
                    "client_order_id": client_id,
                })
            except DeltaOrderError as error:
                if not error.outcome_unknown:
                    self.save_limit_exit(symbol, trade, client_id=None)
                raise

    def manage(self, symbol, trade, now):
        if "maker" in trade:
            self.manage_maker(symbol, trade)
            return
        position = self.position(trade["id"])
        size = int(position["size"])
        if not size:
            for key in ("stop_client_id", "target_client_id"):
                if not self.cancel_target_order({**trade, "target_client_id": trade.get(key)}):
                    return
            exit_state = trade.get("limit_exit") or {}
            for client_id in (exit_state.get("client_id"), exit_state.get("market_client_id")):
                if not client_id:
                    continue
                order = self.find_order(trade["id"], client_id)
                if order and order["state"] not in ("closed", "cancelled", "rejected"):
                    cancelled = self.call("DELETE", "/v2/orders", {
                        "id": order["id"], "product_id": trade["id"],
                    })
                    if not cancelled or cancelled.get("state") not in ("closed", "cancelled", "rejected"):
                        return
            if not trade.get("filled"):
                # An ambiguous entry is resolved by its exchange client ID before clearing it.
                order = self.find_order(trade["id"], trade["client_id"])
                if order and order["state"] not in ("closed", "cancelled", "rejected"):
                    return
                filled = order and int(order["size"]) - int(order["unfilled_size"])
                if filled:
                    raise ValueError("Entry filled but position has not been confirmed. Check Delta.")
            reverse = trade.get("reverse_after_exit")
            if reverse and symbol in FUTURES and trade.get("strategy") == EMA_STRATEGIES[symbol]:
                with self.lock:
                    settings = self.settings.get(symbol) if self.enabled else None
                    started = self.started_at
                if settings and self.open_ema_entry(
                    symbol, settings, reverse["side"], reverse["signal_time"], started,
                    time.time() + RESOLUTIONS[settings["timeframe"]][0], verify_direction=True,
                ):
                    return
            with self.lock:
                self.save_trade(symbol, None)
            return
        if (size > 0) != (trade["side"] == "buy") or abs(size) > trade["lots"]:
            raise ValueError("Position differs from the strategy entry. Check Delta.")
        if symbol in FUTURES and (trade.get("strategy") == EMA_STRATEGIES[symbol]
                                  or (symbol == "ETHUSD" and trade.get("strategy") == "ema921")):
            trade = self.prepare_ema_position(symbol, trade)
            if trade is None:
                return
            seconds, _ = RESOLUTIONS[trade["timeframe"]]
            self.manage_mark_indicators(symbol, trade, size, now, seconds)
            return
        if trade.get("limit_exit"):
            self.manage_limit_exit(symbol, trade, size)
            return
        if trade.get("closing"):
            self.start_limit_exit(symbol, trade, size, trade.get("close_reason", "ema-exit-"))
            return
        if not trade.get("protected"):
            trade = {**trade, "filled": True}
            with self.lock:
                self.save_trade(symbol, trade)
            try:
                self.protect(symbol, trade, size, position)
            except (OSError, ValueError, KeyError, ArithmeticError):
                self.start_limit_exit(symbol, trade, size, "ema-save-")
                raise ValueError("Stop and target could not be saved. A reduce-only limit close was requested.")
            return
        if trade.get("protection_due") is not None:
            self.ensure_protection_orders(symbol, trade)
            return
        mark_strategy = trade.get("strategy") in MARK_STRATEGIES
        if trade.get("software_target") and not trade.get("stop_client_id"):
            last = self.mark_price(symbol) if mark_strategy else Decimal(str(self.public("/v2/tickers/" + symbol)["close"]))
            stop, target = Decimal(trade["stop"]), Decimal(trade["software_target"])
            stop_hit = last <= stop if size > 0 else last >= stop
            target_hit = last >= target if size > 0 else last <= target
            # Existing trades may still have a resting target from the prior version.
            if target_hit and not stop_hit and trade.get("target_client_id"):
                order = self.find_order(trade["id"], trade["target_client_id"])
                target_hit = not order or order["state"] in ("closed", "cancelled", "rejected")
            if stop_hit or target_hit:
                reason = "ema-sl-" if stop_hit else "ema-tp-"
                self.start_limit_exit(symbol, trade, size, reason)
                return
        if trade.get("strategy") == "ema20":
            return
        seconds, _ = RESOLUTIONS[trade["timeframe"]]
        if mark_strategy:
            self.manage_mark_indicators(symbol, trade, size, now, seconds)
            return
        traded = fetch_candles(self.public, symbol, trade["timeframe"], now)
        short_threshold = 25 if trade.get("entry_target") and trade["side"] == "sell" else 20
        if rsi_exit(traded, seconds, now, size, short_threshold=short_threshold):
            reason = "ema-rsi-"
            self.start_limit_exit(symbol, trade, size, reason)
            return

    def manage_mark_indicators(self, symbol, trade, size, now, seconds):
        pending = trade.get("limit_exit")
        reverse = trade.get("reverse_after_exit")
        if pending and (reverse or pending.get("reason") == "ema-manual-close-"):
            self.manage_limit_exit(symbol, trade, size)
            return
        if trade.get("closing") and not pending:
            self.start_limit_exit(symbol, trade, size, trade.get("close_reason", "ema-exit-"))
            return
        try:
            candles = fetch_candles(self.public, "MARK:" + symbol, trade["timeframe"], now)
        except (OSError, ValueError, KeyError, TypeError):
            if pending:
                self.manage_limit_exit(symbol, trade, size)
            raise
        current = now // seconds * seconds
        closed = [bar for bar in candles if bar.time < current]
        candles_ready = bool(closed and closed[-1].time == current - seconds)
        if candles_ready and not reverse:
            opposite = "sell" if size > 0 else "buy"
            crossover = ema_only_entry(closed, seconds)
            if (crossover and crossover[0] == opposite
                    and crossover[1].time > trade["signal_time"]):
                reverse = {"side": crossover[0], "signal_time": crossover[1].time}
                trade = {**trade, "reverse_after_exit": reverse}
                with self.lock:
                    self.save_trade(symbol, trade)
        if pending:
            self.manage_limit_exit(symbol, trade, size)
            return
        if reverse:
            self.start_limit_exit(symbol, trade, size, "ema-reverse-")
            return
        if not candles_ready:
            return
        mark = float(self.mark_price(symbol))
        momentum = rsi_with_running_mark(closed, now, seconds, mark)
        long_threshold, short_threshold = (74, 22) if trade.get("strategy") in EMA_STRATEGIES.values() else (78, 21)
        if momentum is not None and (momentum >= long_threshold if size > 0 else momentum < short_threshold):
            self.start_limit_exit(symbol, trade, size, "ema-rsi-")

    def scan(self, symbol, settings, now):
        if symbol not in FUTURES:
            return
        timeframe = settings["timeframe"]
        seconds = RESOLUTIONS[timeframe][0]
        current = now // seconds * seconds
        expected = current - seconds
        with self.lock:
            started = self.started_at
            checked, setup = self.scans.get(symbol, (None, None))
            start_crossover = symbol in self.start_crossover_pending
        if checked != expected:
            cached_start_setup = bool(setup and setup[2] and now < started + seconds)
            if not cached_start_setup:
                recent = fetch_candles(self.public, "MARK:" + symbol, timeframe, now)
                closed = [bar for bar in recent if bar.time < current]
                if not closed or closed[-1].time != expected:
                    return
                signal = (ema_latest_crossover_entry(closed, seconds) if start_crossover else
                          ema_only_entry(closed, seconds))
                setup = None
                if signal and (start_crossover or signal[1].time + seconds > started):
                    side, crossover, _ = signal
                    setup = side, crossover, start_crossover
                if start_crossover:
                    logger.info("%s start scan: %s", symbol, "latest crossover " + setup[0] if setup else
                                "no aligned prior crossover; waiting for a new one")
            with self.lock:
                if not self.enabled or self.started_at != started:
                    return
                self.scans[symbol] = expected, setup
                if start_crossover:
                    self.start_crossover_pending.discard(symbol)
        if not setup:
            return
        side, signal, bootstrap = setup
        expires = started + seconds if bootstrap else current + seconds
        if not self.open_ema_entry(symbol, settings, side, signal.time, started, expires):
            self.discard_setup(symbol, started, expected)

    def open_ema_entry(self, symbol, settings, side, signal_time, started, expires, *, verify_direction=False):
        timeframe = settings["timeframe"]
        seconds = RESOLUTIONS[timeframe][0]
        if verify_direction:
            now = int(time.time())
            candles = fetch_candles(self.public, "MARK:" + symbol, timeframe, now)
            current = now // seconds * seconds
            closed = [bar for bar in candles if bar.time < current]
            if not closed or closed[-1].time != current - seconds:
                raise ValueError("Waiting for the latest mark candle to confirm the reversal.")
            latest = ema_latest_crossover_entry(closed, seconds)
            if not latest or latest[0] != side or latest[1].time < signal_time:
                return False
            signal_time = latest[1].time
        if time.time() >= expires or int(self.position(settings["id"])["size"]):
            return False
        price = self.maker_quote(symbol, side)
        with self.lock:
            submitted_at = time.time()
            if (not self.enabled or self.started_at != started or submitted_at >= expires
                    or symbol not in self.settings):
                return False
            trade = {**self.settings[symbol], "strategy": EMA_STRATEGIES[symbol], "side": side,
                     "signal_time": signal_time,
                     "maker": {"deadline": submitted_at + EMA_MAKER_SECONDS,
                               "next_check": submitted_at + MAKER_INTERVAL, "checks": 0,
                               "run_started": started,
                               "expires": max(expires, submitted_at + EMA_MAKER_SECONDS + MAKER_INTERVAL)}}
            trade["client_id"] = strategy_order_id(self.entry_prefix(trade))
            self.save_trade(symbol, trade)
            self.start_crossover_pending.discard(symbol)
            self.scans[symbol] = int(submitted_at) // seconds * seconds - seconds, None
        self.submit_maker(symbol, trade, price)
        return True

    def discard_setup(self, symbol, started, checked):
        with self.lock:
            if self.started_at == started:
                self.scans[symbol] = checked, None

    def process(self, symbol, trade, now, close_request=None, settings=None):
        try:
            if close_request:
                self.close_requested_position(symbol, trade, close_request)
            elif trade:
                self.manage(symbol, trade, now)
            elif settings:
                self.scan(symbol, settings, now)
        except (OSError, ValueError, KeyError, TypeError, ArithmeticError) as error:
            with self.lock:
                message = str(error)
                if self.errors.get(symbol) != message:
                    logger.warning("Delta strategy %s: %s", symbol, message)
                self.errors[symbol] = message
                if close_request and isinstance(error, (OSError, DeltaOrderError)):
                    self.close_requests.setdefault(symbol, close_request)
        else:
            with self.lock:
                self.errors.pop(symbol, None)

    def run(self):
        # Keep one job per symbol. A slow candle request for one contract must
        # not hold up the other contract's maker checks or cancellation.
        jobs = {}
        next_poll = {}
        with ThreadPoolExecutor(max_workers=10) as pool:
            while True:
                self.wake.clear()
                for symbol, job in list(jobs.items()):
                    if job.done():
                        job.result()
                        del jobs[symbol]
                now = time.time()
                wake_at = now + 1
                with self.lock:
                    settings = self.settings if self.enabled else {}
                    symbols = self.trades.keys() | settings.keys() | self.close_requests.keys()
                    for symbol in symbols - jobs.keys():
                        trade = self.trades.get(symbol)
                        maker = (trade or {}).get("maker")
                        due = next_poll.get(symbol, 0)
                        if maker and self.maker_running(trade) and symbol not in self.close_requests:
                            due = max(due, min(maker["next_check"], maker["deadline"]))
                        if due > now:
                            wake_at = min(wake_at, due)
                            continue
                        next_poll[symbol] = now + 1
                        jobs[symbol] = pool.submit(self.process, symbol, trade, int(now),
                                                   self.close_requests.pop(symbol, None), settings.get(symbol))
                        jobs[symbol].add_done_callback(lambda _: self.wake.set())
                self.wake.wait(max(0, wake_at - time.time()))
