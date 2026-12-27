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
    Candle, RESOLUTIONS, SUPERTREND_SECONDS, SUPERTREND_TIMEFRAME,
    ema_latest_crossover_entry, ema_separation_percent,
    ema_trend_direction, fetch_candles,
    rsi_exit, rsi_with_running_mark,
)


logger = logging.getLogger(__name__)
MAKER_INTERVAL = 2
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
EMA_MIN_SEPARATION_PERCENT = 0.01
EMA_CONFIRMATION_TIMEFRAMES = {
    "1 min": "5 min", "3 min": "5 min", "5 min": "15 min",
    "10 min": "15 min", "15 min": "30 min", "30 min": "1 hr",
    "1 hr": SUPERTREND_TIMEFRAME,
}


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
        self.signal_journal = journal.with_suffix(".ema921.signals.json")
        self.lock = Lock()
        self.wake = Event()
        saved_settings = json.loads(self.run_config.read_text()) if self.run_config.exists() else {}
        self.settings = {symbol: settings for symbol, settings in saved_settings.items()
                         if symbol in FUTURES}
        self.enabled = bool(self.settings)
        self.errors = {}
        self.close_requests = {}
        self.trades = json.loads(journal.read_text()) if journal.exists() else {}
        self.signal_state = json.loads(self.signal_journal.read_text()) if self.signal_journal.exists() else {}
        self.signal_state = {
            symbol: state for symbol, state in self.signal_state.items()
            if symbol in FUTURES and isinstance(state, dict)
        }
        for symbol, trade in self.trades.items():
            if symbol in FUTURES and trade.get("signal_time") is not None:
                state = self.signal_state.setdefault(symbol, {})
                if trade.get("maker") and not trade.get("filled"):
                    # A restart during order reconciliation must not lose the
                    # crossover if Delta ultimately confirms no fill.
                    state.setdefault("pending", {
                        "side": trade["side"], "signal_time": trade["signal_time"],
                    })
                else:
                    state["last_signal_time"] = max(
                        state.get("last_signal_time", 0), trade["signal_time"],
                    )
                    state["pending"] = None
        write_state(self.signal_journal, self.signal_state)
        self.started_at = time.time() if self.enabled else 0
        self.scans = {}
        self.mark_candles = {}
        self.gap_wait_logged = {}
        self.trend_wait_logged = {}
        self.start_crossover_pending = set(self.settings).difference(self.trades)

    def launch(self):
        Thread(target=self.run, daemon=True, name="delta-strategy").start()

    def stop(self):
        with self.lock:
            self.enabled = False
            self.start_crossover_pending.clear()
            # Keep queued crossovers on Stop. Start rechecks them against the
            # latest closed candles before submitting anything.
            write_state(self.signal_journal, self.signal_state)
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
            self.mark_candles.clear()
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

    def queue_signal(self, symbol, signal):
        side, candle, _ = signal
        with self.lock:
            state = self.signal_state.setdefault(symbol, {})
            if candle.time <= state.get("last_signal_time", 0):
                return
            pending = state.get("pending")
            if pending and pending["signal_time"] > candle.time:
                return
            if pending and pending["signal_time"] == candle.time and pending["side"] == side:
                return
            state["pending"] = {"side": side, "signal_time": candle.time}
            write_state(self.signal_journal, self.signal_state)
        logger.info("%s queued %s EMA crossover at candle %s", symbol, side, candle.time)

    def mark_signal_attempt(self, symbol, signal_time, now):
        with self.lock:
            state = self.signal_state.get(symbol, {})
            pending = state.get("pending")
            if not pending or pending["signal_time"] != signal_time:
                return False
            if now - pending.get("last_attempt_at", 0) < 2:
                return False
            pending["last_attempt_at"] = now
            write_state(self.signal_journal, self.signal_state)
            return True

    def consume_signal(self, symbol, trade):
        if trade.get("strategy") not in EMA_STRATEGIES.values():
            return
        signal_time = trade.get("signal_time")
        if signal_time is None:
            return
        with self.lock:
            state = self.signal_state.setdefault(symbol, {})
            state["last_signal_time"] = max(state.get("last_signal_time", 0), signal_time)
            pending = state.get("pending")
            if pending and pending["signal_time"] <= signal_time:
                state["pending"] = None
            write_state(self.signal_journal, self.signal_state)
        logger.info("%s consumed %s EMA crossover at candle %s after a confirmed fill",
                    symbol, trade["side"], signal_time)

    def checked_response(self, method, path, body=None):
        response = self.private(method, path, body)
        if response.get("success") is not True:
            code = (response.get("error") or {}).get("code", "unknown_error")
            raise DeltaOrderError(method, path, code)
        return response

    def call(self, method, path, body=None):
        return self.checked_response(method, path, body).get("result")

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

    @staticmethod
    def entry_rejected(order):
        return (order.get("state") == "rejected" or
                (order.get("state") == "cancelled" and
                 "post_only" in (order.get("cancellation_reason") or "")))

    def record_entry_rejection(self, symbol, trade, reason):
        maker = trade["maker"]
        attempts = maker["attempts"]
        kind = "Market" if maker["market"] else "Limit"
        if attempts >= MAX_ORDER_ATTEMPTS:
            with self.lock:
                self.save_trade(symbol, None)
            self.consume_signal(symbol, trade)
            logger.error("%s crossover exhausted %d rejected entry attempts", symbol, attempts)
            raise ValueError(f"{kind} entry stopped after {attempts} rejected attempts ({reason}).")
        # A rejected request never reaches the market fallback on its own.
        self.save_maker(symbol, trade, rejected=True, deadline=None, checks=0,
                        next_check=maker["submitted_at"] + MAKER_INTERVAL)
        logger.warning("%s %s entry rejected (%s), attempt %d/%d",
                       symbol, kind, reason, attempts, MAX_ORDER_ATTEMPTS)

    def accept_limit(self, symbol, trade):
        accepted = time.time()
        deadline = accepted + EMA_MAKER_SECONDS
        self.save_maker(symbol, trade, checks=0, next_check=accepted + MAKER_INTERVAL,
                        deadline=deadline, expires=max(trade["maker"]["expires"], deadline + MAKER_INTERVAL))

    def submit_entry(self, symbol, trade, price, *, market=False):
        """Journal each POST before sending it. A missing reply requires reconciliation."""
        previous = trade["maker"]
        attempts = previous.get("attempts", 0) if previous.get("market", False) == market else 0
        with self.lock:
            if not self.maker_running(trade):
                self.save_trade(symbol, None)
                return
            submitted = time.time()
            # Keep each fresh attempt valid through its own fill window, even
            # if the initial signal candle ended during the rejection retries.
            expires = max(previous["expires"], submitted + EMA_MAKER_SECONDS + MAKER_INTERVAL)
            trade = {**trade, "client_id": strategy_order_id(self.entry_prefix(trade)),
                     "maker": {"run_started": previous["run_started"], "market": market,
                               "attempts": attempts + 1, "submitted_at": submitted,
                               "expires": expires,
                               "next_check": submitted + MAKER_INTERVAL, "deadline": None, "checks": 0}}
            self.save_trade(symbol, trade)
        try:
            if market:
                order = self.market_entry(symbol, trade["side"], trade["lots"], client_id=trade["client_id"])
            else:
                order = self.call("POST", "/v2/orders", {
                    "product_symbol": symbol, "side": trade["side"], "size": trade["lots"],
                    "order_type": "limit_order", "limit_price": format(price, "f"),
                    "time_in_force": "gtc", "post_only": True, "client_order_id": trade["client_id"],
                })
        except DeltaOrderError as error:
            if error.outcome_unknown:
                raise
            self.record_entry_rejection(symbol, trade, error.code)
            return
        if not order:
            return
        if order.get("state") in ("closed", "cancelled", "rejected"):
            self.resolve_entry_order(symbol, trade, order)
        elif not market:
            self.accept_limit(symbol, trade)

    def find_order(self, product_id, client_id):
        try:
            order = self.call("GET", "/v2/orders/client_order_id/" + client_id)
            if not isinstance(order, dict) or not order.get("state"):
                raise ValueError("Delta returned an incomplete order lookup.")
            return order
        except DeltaOrderError as error:
            if error.code != "order_not_found":
                raise
        return self.search_orders("/v2/orders", client_id, product_ids=product_id, states="open,pending")

    def search_orders(self, path, client_id, **query):
        cursors = set()
        while True:
            page = self.checked_response("GET", path + "?" + urlencode(query))
            if not isinstance(page.get("result"), list):
                raise ValueError("Delta order list unavailable.")
            for order in page["result"]:
                if order.get("client_order_id") == client_id:
                    return order
            cursor = page["meta"]["after"]
            if not cursor:
                return None
            if cursor in cursors:
                raise ValueError("Incomplete Delta order list.")
            cursors.add(cursor)
            query["after"] = cursor

    def maker_running(self, trade):
        maker = trade["maker"]
        return (self.enabled and self.started_at == maker["run_started"] and
                (trade.get("strategy") in EMA_STRATEGIES.values() or time.time() < maker["expires"]))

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

    def finish_entry(self, symbol, trade, filled):
        final = {key: value for key, value in trade.items() if key != "maker"} if filled else None
        with self.lock:
            self.save_trade(symbol, final)
            if not filled and self.enabled and symbol in self.settings and "signal_time" in trade:
                checked, _ = self.scans.get(symbol, (0, None))
                self.scans[symbol] = max(checked or 0, trade["signal_time"]), None
        if filled:
            self.consume_signal(symbol, trade)
            self.manage(symbol, final, int(time.time()))

    def send_next_entry(self, symbol, trade, *, market):
        # Only a confirmed rejection or a confirmed empty cancellation gets here.
        with self.lock:
            active = self.maker_running(trade)
        if not active:
            self.finish_entry(symbol, trade, False)
            return
        now = int(time.time())
        seconds = RESOLUTIONS[trade["timeframe"]][0]
        if (trade.get("strategy") in EMA_STRATEGIES.values() and
                now // seconds != int(trade["maker"]["submitted_at"]) // seconds):
            latest = self.latest_signal(symbol, trade["timeframe"], now)
            if not latest or latest[0] != trade["side"] or latest[1].time != trade["signal_time"]:
                self.finish_entry(symbol, trade, False)
                return
        price = self.maker_quote(symbol, trade["side"])
        if not self.maker_price_is_safe(trade, price) or (
                trade.get("strategy") in MARK_STRATEGIES
                and not self.maker_price_is_safe(trade, self.mark_price(symbol))):
            self.finish_entry(symbol, trade, False)
            return
        if int(self.position(trade["id"])["size"]):
            self.finish_entry(symbol, trade, False)
            raise ValueError("Position already open. Skipped the replacement entry.")
        if int(time.time()) // seconds != now // seconds:
            raise ValueError("Refreshing EMA direction before retrying the entry.")
        self.submit_entry(symbol, trade, price, market=market)

    def resolve_entry_order(self, symbol, trade, order):
        """Handle a terminal order. Any fill takes priority over a retry."""
        maker = trade["maker"]
        rejected = self.entry_rejected(order)
        if "size" in order and "unfilled_size" in order:
            if int(order["size"]) > int(order["unfilled_size"]):
                self.finish_entry(symbol, trade, True)
                return
        elif not rejected:
            raise ValueError("Waiting for Delta to confirm the entry fill quantity.")
        with self.lock:
            allowed = self.maker_running(trade)
        if allowed and rejected and not maker.get("cancel_requested"):
            self.record_entry_rejection(symbol, trade, order.get("cancellation_reason") or "rejected")
        elif (allowed and maker.get("cancel_requested") and maker.get("fallback")
              and order["state"] in ("cancelled", "closed")):
            self.send_next_entry(symbol, trade, market=True)
        else:
            self.finish_entry(symbol, trade, False)

    def cancel_maker(self, symbol, trade, order, fallback):
        trade = self.save_maker(symbol, trade, cancel_requested=True, fallback=fallback)
        cancelled = self.call("DELETE", "/v2/orders", {"id": order["id"], "product_id": trade["id"]})
        if cancelled and cancelled.get("state") in ("closed", "cancelled"):
            self.resolve_entry_order(symbol, trade, cancelled)

    def manage_maker(self, symbol, trade):
        maker = trade["maker"]
        now = time.time()
        with self.lock:
            allowed = self.maker_running(trade)
        if allowed and now < maker["next_check"]:
            return
        if maker.get("rejected"):
            if not allowed:
                self.finish_entry(symbol, trade, False)
                return
            self.send_next_entry(symbol, trade, market=maker["market"])
            return

        deadline = maker.get("deadline")
        if allowed and deadline is not None and now < deadline:
            # Only accepted orders consume fill checks. Edits keep the same clock.
            started = deadline - EMA_MAKER_SECONDS
            checks = max(maker["checks"] + 1, int((now - started) // MAKER_INTERVAL))
            if checks > EMA_MAKER_CHECKS:
                return
            trade = self.save_maker(symbol, trade, checks=checks,
                                    next_check=started + (checks + 1) * MAKER_INTERVAL)
        elif deadline is None:
            # A timeout or a missing reply is not a rejection. Reuse the client
            # ID for lookups and never submit another order until it is resolved.
            trade = self.save_maker(symbol, trade, next_check=now + MAKER_INTERVAL)

        order = self.find_order(trade["id"], trade["client_id"])
        if not order:
            self.reconcile_missing_entry(symbol, trade)
            return
        if order["state"] in ("closed", "cancelled", "rejected"):
            self.resolve_entry_order(symbol, trade, order)
            return
        if maker.get("market"):
            return

        with self.lock:
            allowed = self.maker_running(trade)
        filled = int(order["size"]) - int(order["unfilled_size"])
        expired = deadline is not None and time.time() >= deadline
        if filled or not allowed or expired or maker.get("cancel_requested"):
            fallback = allowed and expired and not filled and maker.get("fallback", True)
            self.cancel_maker(symbol, trade, order, fallback)
            return
        if deadline is None:
            self.accept_limit(symbol, trade)
            return

        price = self.maker_quote(symbol, trade["side"])
        mark_safe = (trade.get("strategy") not in MARK_STRATEGIES
                     or self.maker_price_is_safe(trade, self.mark_price(symbol)))
        if not mark_safe or not self.maker_price_is_safe(trade, price):
            self.cancel_maker(symbol, trade, order, False)
            return
        with self.lock:
            if not self.maker_running(trade) or time.time() >= deadline:
                return
        if price != Decimal(str(order["limit_price"])):
            self.call("PUT", "/v2/orders", {"id": order["id"], "product_id": trade["id"],
                                           "limit_price": format(price, "f"), "post_only": True})

    def reconcile_missing_entry(self, symbol, trade):
        # Direct lookup returned order_not_found and all live order pages were searched.
        maker = trade["maker"]
        submitted = maker["submitted_at"]
        history = self.search_orders("/v2/orders/history", trade["client_id"], product_ids=trade["id"],
                                     start_time=int((submitted - 60) * 1e6), page_size=100)
        if history:
            self.resolve_entry_order(symbol, trade, history)
            return
        if time.time() < submitted + 60 or int(self.position(trade["id"])["size"]):
            raise ValueError("Waiting for Delta to confirm the previous entry order.")
        if "missing_since" not in maker:
            self.save_maker(symbol, trade, missing_since=time.time())
            return
        if time.time() - maker["missing_since"] >= 5:
            logger.warning("%s cleared missing entry after repeat order history and flat position checks", symbol)
            self.finish_entry(symbol, trade, False)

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
        self.consume_signal(symbol, updated)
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
                if symbol in self.settings and trade.get("strategy") == EMA_STRATEGIES.get(symbol):
                    seconds = RESOLUTIONS[self.settings[symbol]["timeframe"]][0]
                    # After an RSI exit wait for a crossover newer than the exit decision.
                    cutoff = exit_state.get("started", now) if exit_state.get("reason") == "ema-rsi-" else now
                    self.scans[symbol] = max(trade["signal_time"], int(cutoff) // seconds * seconds - seconds), None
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
            closed = self.closed_mark_candles(symbol, trade["timeframe"], now)
        except (OSError, ValueError, KeyError, TypeError):
            if pending:
                self.manage_limit_exit(symbol, trade, size)
            raise
        if not reverse:
            opposite = "sell" if size > 0 else "buy"
            crossover = ema_latest_crossover_entry(closed, seconds)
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
        mark = float(self.mark_price(symbol))
        momentum = rsi_with_running_mark(closed, now, seconds, mark)
        long_threshold, short_threshold = (69, 29) if trade.get("strategy") in EMA_STRATEGIES.values() else (78, 21)
        if momentum is not None and (momentum >= long_threshold if size > 0 else momentum < short_threshold):
            self.start_limit_exit(symbol, trade, size, "ema-rsi-")

    def latest_signal(self, symbol, timeframe, now):
        seconds = RESOLUTIONS[timeframe][0]
        current = now // seconds * seconds
        closed = self.closed_mark_candles(symbol, timeframe, now)
        return ema_latest_crossover_entry(closed, seconds)

    def closed_mark_candles(self, symbol, timeframe, now):
        seconds = (SUPERTREND_SECONDS if timeframe == SUPERTREND_TIMEFRAME
                   else RESOLUTIONS[timeframe][0])
        current = now // seconds * seconds
        key = symbol, timeframe
        with self.lock:
            cached = self.mark_candles.get(key)
            if cached and cached[0] == current:
                return cached[1]
        candles = fetch_candles(self.public, "MARK:" + symbol, timeframe, now)
        closed = [bar for bar in candles if bar.time < current]
        if not closed or closed[-1].time != current - seconds:
            raise ValueError("Waiting for the latest closed mark candle.")
        with self.lock:
            self.mark_candles[key] = current, closed
        return closed

    def scan(self, symbol, settings, now):
        if symbol not in FUTURES:
            return
        timeframe = settings["timeframe"]
        seconds = RESOLUTIONS[timeframe][0]
        current = now // seconds * seconds
        expected = current - seconds
        with self.lock:
            started = self.started_at
            start_crossover = symbol in self.start_crossover_pending
            state = self.signal_state.setdefault(symbol, {})
            pending = dict(state["pending"]) if state.get("pending") else None
            last_signal_time = state.get("last_signal_time", 0)

        signal = self.latest_signal(symbol, timeframe, now)
        if signal and signal[1].time > last_signal_time:
            self.queue_signal(symbol, signal)
        with self.lock:
            if not self.enabled or self.started_at != started:
                return
            if start_crossover:
                self.start_crossover_pending.discard(symbol)
            state = self.signal_state.get(symbol, {})
            pending = dict(state["pending"]) if state.get("pending") else None
            self.scans[symbol] = expected, None

        # Never submit an old side after a later crossover has reversed the
        # EMA direction. A missing/uncertain candle read leaves the queued
        # signal intact for the next poll.
        if (not pending or not signal or signal[0] != pending["side"] or
                signal[1].time != pending["signal_time"] or
                not self.mark_signal_attempt(symbol, pending["signal_time"], time.time())):
            return
        self.open_ema_entry(
            symbol, settings, pending["side"], pending["signal_time"], started, current + seconds,
        )

    def open_ema_entry(self, symbol, settings, side, signal_time, started, expires, *, verify_direction=False):
        timeframe = settings["timeframe"]
        seconds = RESOLUTIONS[timeframe][0]
        if not verify_direction:
            latest = self.latest_signal(symbol, timeframe, int(time.time()))
            if not latest or latest[0] != side or latest[1].time != signal_time:
                return False
        if verify_direction:
            now = int(time.time())
            latest = self.latest_signal(symbol, timeframe, now)
            if not latest or latest[1].time < signal_time:
                raise ValueError("Waiting for a confirmed EMA direction after the close.")
            side = latest[0]
            signal_time = latest[1].time
            expires = now // seconds * seconds + seconds
        confirmation_timeframe = EMA_CONFIRMATION_TIMEFRAMES[timeframe]
        confirmation_seconds = (SUPERTREND_SECONDS if confirmation_timeframe == SUPERTREND_TIMEFRAME
                                else RESOLUTIONS[confirmation_timeframe][0])
        confirmation_closed = self.closed_mark_candles(
            symbol, confirmation_timeframe, int(time.time()),
        )
        mark = float(self.mark_price(symbol))
        confirmation_bucket = int(time.time()) // confirmation_seconds * confirmation_seconds
        running_confirmation = [*confirmation_closed, Candle(
            confirmation_bucket, mark, mark, mark, mark, 0,
        )]
        confirmation = ema_trend_direction(running_confirmation)
        if confirmation != side:
            if self.trend_wait_logged.get(symbol) != signal_time:
                logger.info("%s waiting on %s entry: active %s EMA 9/21 direction is %s",
                            symbol, side, confirmation_timeframe, confirmation or "neutral")
                self.trend_wait_logged[symbol] = signal_time
            return False
        self.trend_wait_logged.pop(symbol, None)
        closed = self.closed_mark_candles(symbol, timeframe, int(time.time()))
        separation = ema_separation_percent(closed)
        aligned = (separation is not None and
                   (separation >= EMA_MIN_SEPARATION_PERCENT if side == "buy"
                    else separation <= -EMA_MIN_SEPARATION_PERCENT))
        if not aligned:
            if self.gap_wait_logged.get(symbol) != signal_time:
                shown = "unavailable" if separation is None else f"{separation:.5f}%"
                logger.info("%s waiting on %s crossover: signed EMA 9/21 gap %s; needs at least 0.01%% in direction",
                            symbol, side, shown)
                self.gap_wait_logged[symbol] = signal_time
            return False
        self.gap_wait_logged.pop(symbol, None)
        if time.time() >= expires:
            raise ValueError("Refreshing EMA direction after candle rollover.")
        if int(self.position(settings["id"])["size"]):
            if verify_direction:
                raise ValueError("Waiting for Delta to confirm a flat position before reversing.")
            self.discard_setup(symbol, started, int(expires) - 2 * seconds)
            return False
        price = self.maker_quote(symbol, side)
        with self.lock:
            submitted_at = time.time()
            if not self.enabled or self.started_at != started or symbol not in self.settings:
                return False
            if submitted_at >= expires:
                raise ValueError("Refreshing EMA direction after candle rollover.")
            trade = {**self.settings[symbol], "strategy": EMA_STRATEGIES[symbol], "side": side,
                     "signal_time": signal_time, "maker": {"run_started": started, "expires": expires}}
            self.start_crossover_pending.discard(symbol)
            self.scans[symbol] = int(submitted_at) // seconds * seconds - seconds, None
        self.submit_entry(symbol, trade, price)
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
                            due = max(due, maker["next_check"])
                        if due > now:
                            wake_at = min(wake_at, due)
                            continue
                        next_poll[symbol] = now + 1
                        jobs[symbol] = pool.submit(self.process, symbol, trade, int(now),
                                                   self.close_requests.pop(symbol, None), settings.get(symbol))
                        jobs[symbol].add_done_callback(lambda _: self.wake.set())
                self.wake.wait(max(0, wake_at - time.time()))
