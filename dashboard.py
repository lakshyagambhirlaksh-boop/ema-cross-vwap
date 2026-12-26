"""Serve the local Delta India dashboard."""

import ipaddress
import json
import os
import runpy
import socket
import sys
import time
from datetime import datetime
from decimal import Decimal, InvalidOperation
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.error import URLError
from uuid import uuid4

from delta_strategy import (
    RESOLUTIONS, ema_only_entry, ema_values, fetch_candles, rsi, rsi_with_running_mark,
)
from delta_client import (
    CONTRACTS, DELTA_OPENER, delta_request,
    public_delta, strategy_activity, tradeable_product, valid_contract_symbol,
)
from live_strategy import EMA_TIMEFRAME, FUTURES, LiveStrategy


DASHBOARD = Path(__file__).with_suffix(".html")
POSITIONS_PATH = "/api/positions"
ACTIVITY_PATH = "/api/activity"
POSITIONS_PORT = int(os.environ.get("POSITIONS_PORT", "8770"))
DASHBOARD_PORT = int(os.environ.get("DASHBOARD_PORT", "8768"))
ACTIVITY_CACHE = {"expires": 0, "payload": None}
ACTIVITY_CACHE_LOCK = Lock()


STATE_DIR = Path(os.environ.get("DELTA_STATE_DIR", str(DASHBOARD.parent)))
STRATEGY = LiveStrategy(delta_request, public_delta, STATE_DIR / ".delta-positions.json")


def order_payload(data):
    if not isinstance(data, dict):
        raise ValueError("Invalid order.")
    contract, side, size = (data.get(field) for field in ("contract", "side", "size"))
    if not valid_contract_symbol(contract) or side not in ("buy", "sell"):
        raise ValueError("Select a supported contract and side.")
    if type(size) is not int or not 1 <= size <= 2_147_483_647:
        raise ValueError("Enter a positive whole number of lots.")
    return {"product_symbol": contract, "side": side, "size": size,
            "order_type": "market_order", "client_order_id": uuid4().hex}


class DashboardHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path not in ("/api/orders", "/api/strategy/start", "/api/strategy/stop",
                             "/api/strategy/lots", "/api/positions/close"):
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        origin = f"http://127.0.0.1:{self.server.server_port}"
        if self.headers.get("Origin") != origin or self.headers.get("Host") != urlsplit(origin).netloc:
            self.send_error(HTTPStatus.FORBIDDEN)
            return
        if self.headers.get_content_type() != "application/json":
            self.send_error(HTTPStatus.UNSUPPORTED_MEDIA_TYPE)
            return
        if self.path == "/api/strategy/stop":
            try:
                STRATEGY.stop()
            except OSError:
                self.send_json(503, {"message": "New entries stopped, but Stop could not be saved for a restart."})
                return
            self.send_json(200, STRATEGY.status())
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 4096:
                raise ValueError
            data = json.loads(self.rfile.read(length))
        except (ValueError, UnicodeError):
            self.send_json(400, {"message": "Invalid order. Check the contract, side, and lots."})
            return
        if self.path == "/api/strategy/start":
            try:
                if not isinstance(data, dict):
                    raise ValueError("Invalid options settings.")
                STRATEGY.start(data.get("contracts"), data.get("lots"), data.get("timeframe", EMA_TIMEFRAME))
            except (ValueError, OSError) as error:
                self.send_json(409, {"message": str(error)})
            else:
                self.send_json(200, STRATEGY.status())
            return
        if self.path == "/api/positions/close":
            self.request_position_close(data)
            return
        if self.path == "/api/strategy/lots":
            lots = data.get("lots") if isinstance(data, dict) else None
            if type(lots) is not int or not 1 <= lots <= 2_147_483_647:
                self.send_json(400, {"message": "Enter a valid whole number of lots."})
                return
            try:
                applied = STRATEGY.update_lots(lots)
            except OSError:
                self.send_json(503, {"message": "Could not save the lot size."})
            else:
                self.send_json(200, {"applied": applied})
            return
        try:
            order = order_payload(data)
            tradeable_product(public_delta, order["product_symbol"])
        except ValueError as error:
            self.send_json(400, {"message": str(error)})
            return
        except OSError:
            self.send_json(502, {"message": "Could not verify the Delta contract."})
            return
        try:
            result = delta_request("POST", "/v2/orders", order)
        except (URLError, OSError, ValueError):
            self.send_json(502, {"message": "No usable response from Delta. Check your Delta order history before retrying.",
                                 "reference": order["client_order_id"]})
            return
        if result.get("success") is not True:
            code = result.get("error", {}).get("code", "unknown_error")
            self.send_json(502, {"message": f"Delta reported an order error ({code}). Check Delta before retrying.",
                                 "reference": order["client_order_id"]})
            return
        accepted = result.get("result") or {}
        self.send_json(200, {"id": accepted.get("id"), "state": accepted.get("state")})

    def request_position_close(self, data):
        try:
            symbol, product_id, size, price = (data[key] for key in ("contract", "product_id", "size", "entry"))
            entry = Decimal(str(price))
            if (not valid_contract_symbol(symbol) or type(product_id) is not int or product_id <= 0
                    or type(size) is not int or not 0 < abs(size) <= 2_147_483_647
                    or not entry.is_finite() or entry <= 0):
                raise ValueError
        except (KeyError, TypeError, ValueError, InvalidOperation):
            self.send_json(400, {"message": "Invalid position. Refresh and try again."})
            return
        STRATEGY.request_close(symbol, product_id, size, entry)
        self.send_json(202, {"message": "Close request accepted. The bot tries a reduce-only limit first, then tries a market close after 12 seconds if the position remains open."})

    def send_json(self, status, data, origin=None):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if origin:
            self.send_header("Access-Control-Allow-Origin", origin)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlsplit(self.path)
        path = parsed.path
        if path == "/api/account-balance":
            try:
                wallet = delta_request("GET", "/v2/wallet/balances", timeout=5)
                if wallet.get("success") is not True:
                    raise ValueError("Delta wallet request failed")
                amount = next(row["balance_inr"] for row in wallet["result"]
                              if row.get("asset_symbol") == "USD")
                balance = Decimal(str(amount))
                if not balance.is_finite():
                    raise ValueError("Invalid INR balance")
            except (OSError, ValueError, InvalidOperation, KeyError, StopIteration, TypeError):
                self.send_json(502, {"message": "Account balance unavailable."})
            else:
                self.send_json(200, {"balance_inr": str(balance)})
            return
        if path == POSITIONS_PATH:
            self.send_positions()
            return
        if path == ACTIVITY_PATH:
            self.send_activity()
            return
        if path == "/api/strategy":
            self.send_json(200, STRATEGY.status())
            return
        if path == "/api/strategy-check":
            query = parse_qs(parsed.query)
            symbol = query.get("contract", [FUTURES[0]])[0]
            timeframe = query.get("timeframe", [STRATEGY.status()["timeframe"]])[0]
            if symbol not in FUTURES or timeframe not in RESOLUTIONS:
                self.send_json(400, {"message": "Invalid contract or timeframe."})
                return
            now = int(time.time())
            seconds, _ = RESOLUTIONS[timeframe]
            try:
                tradeable_product(public_delta, symbol)
                mark = fetch_candles(public_delta, "MARK:" + symbol, timeframe, now)
                closed = [candle for candle in mark if candle.time + seconds <= now]
                if not closed:
                    raise ValueError("No closed candles.")
                candle = closed[-1]
                signal = ema_only_entry(closed, seconds)
                positions = delta_request("GET", "/v2/positions/margined")
            except (OSError, ValueError, KeyError):
                self.send_json(502, {"message": "Unable to read Delta strategy data."})
                return
            self.send_json(200, {
                "contract": symbol, "timeframe": timeframe, "candle_time": candle.time,
                "rsi": rsi(closed), "ema9": ema_values(closed, 9)[-1],
                "ema21": ema_values(closed, 21)[-1],
                "mark_candle_available": True,
                "entry_setup": {"side": signal[0], "signal_time": signal[1].time} if signal else None,
                "positions_readable": positions.get("success") is True,
            })
            return
        if path == "/api/market-data":
            try:
                data = public_delta("/v2/tickers?contract_types=perpetual_futures,futures")
                if not isinstance(data, list):
                    raise ValueError("Invalid ticker response")
                tickers = {
                    ticker["symbol"]: {"last": ticker.get("close"), "mark": ticker.get("mark_price")}
                    for ticker in data if ticker.get("symbol") in CONTRACTS or ticker.get("contract_type") == "futures"
                }
                if not tickers:
                    raise ValueError("No supported tickers")
            except (OSError, ValueError):
                self.send_json(502, {"message": "Delta market data unavailable."})
            else:
                self.send_json(200, {"tickers": tickers})
            return
        if path == "/api/delta-status":
            try:
                result = delta_request("GET", "/v2/orders")
                connected = result.get("success") is True
                reason = None if connected else (result.get("error") or {}).get("code", "API check failed")
            except (OSError, ValueError):
                connected, reason = False, "Could not complete the API check"
            self.send_json(200, {"connected": connected, "reason": reason})
            return
        if path == "/api/public-ip":
            try:
                with DELTA_OPENER.open("https://api.ipify.org", timeout=5) as response:
                    address = str(ipaddress.IPv4Address(response.read(128).decode().strip()))
            except (OSError, ValueError):
                self.send_json(502, {"message": "Public IP unavailable."})
            else:
                self.send_json(200, {"ip": address})
            return
        if path not in ("/", "/dashboard.html"):
            self.send_error(HTTPStatus.NOT_FOUND)
            return

        page = DASHBOARD.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(page)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(page)

    def send_positions(self, origin=None):
        if self.headers.get("Host") != f"127.0.0.1:{self.server.server_port}":
            self.send_error(HTTPStatus.FORBIDDEN)
            return
        try:
            positions = STRATEGY.call("GET", "/v2/positions/margined")
            open_positions = [position for position in positions if int(position["size"])]
            rows = []
            for position in open_positions:
                size = int(position["size"])
                symbol = position.get("product_symbol") or str(position["product_id"])
                live_rsi = None
                if symbol in FUTURES:
                    try:
                        now = int(time.time())
                        timeframe = STRATEGY.position_timeframe(symbol)
                        seconds = RESOLUTIONS[timeframe][0]
                        candles = fetch_candles(public_delta, "MARK:" + symbol, timeframe, now)
                        current = now // seconds * seconds
                        closed = [candle for candle in candles if candle.time < current]
                        live_rsi = rsi_with_running_mark(
                            closed, now, seconds, position.get("mark_price"),
                        )
                    except (OSError, ValueError, KeyError, TypeError):
                        live_rsi = None
                rows.append({
                    "contract": symbol,
                    "product_id": int(position["product_id"]),
                    "side": "Long" if size > 0 else "Short",
                    "lots": abs(size),
                    "entry": position.get("entry_price"),
                    "mark": position.get("mark_price"),
                    "pnl": position.get("unrealized_pnl"),
                    "rsi": live_rsi,
                })
        except (OSError, ValueError, KeyError, TypeError):
            self.send_json(502, {"message": "Delta positions unavailable."}, origin)
            return
        self.send_json(200, {"positions": rows}, origin)

    def send_activity(self, origin=None):
        if self.headers.get("Host") != f"127.0.0.1:{self.server.server_port}":
            self.send_error(HTTPStatus.FORBIDDEN)
            return
        try:
            with ACTIVITY_CACHE_LOCK:
                if ACTIVITY_CACHE["payload"] is not None and time.monotonic() < ACTIVITY_CACHE["expires"]:
                    payload = ACTIVITY_CACHE["payload"]
                else:
                    orders = STRATEGY.call("GET", "/v2/orders/history?page_size=50")
                    rows = strategy_activity(orders)
                    row_order_ids = {row["order_id"] for row in rows}
                    matching = [order for order in orders if str(order.get("id")) in row_order_ids]
                    fills = []
                    product_ids = sorted({int(order["product_id"]) for order in matching
                                          if order.get("product_id") is not None})
                    if matching and product_ids:
                        created = [datetime.fromisoformat(order["created_at"].replace("Z", "+00:00"))
                                   for order in matching if order.get("created_at")]
                        start_time = max(0, int((min(created).timestamp() - 2) * 1_000_000)) if created else 0
                        end_time = int(time.time() * 1_000_000)
                        for offset in range(0, len(product_ids), 10):
                            group = product_ids[offset:offset + 10]
                            query = {"product_ids": ",".join(map(str, group)),
                                     "start_time": start_time, "end_time": end_time, "page_size": 50}
                            seen_cursors = set()
                            while True:
                                result = STRATEGY.checked_response(
                                    "GET", "/v2/fills?" + urlencode(query),
                                )
                                page = result.get("result")
                                if not isinstance(page, list):
                                    raise ValueError("Delta fill history unavailable.")
                                fills.extend(page)
                                cursor = (result.get("meta") or {}).get("after")
                                if not cursor or cursor in seen_cursors:
                                    break
                                seen_cursors.add(cursor)
                                query["after"] = cursor
                    rows = strategy_activity(orders, fills)
                    payload = {"activities": rows, "includes_bracket_fills": True,
                               "includes_realized_pnl": True, "includes_liquidity_role": True}
                    ACTIVITY_CACHE["payload"] = payload
                    ACTIVITY_CACHE["expires"] = time.monotonic() + 2
        except (OSError, ValueError, KeyError, TypeError):
            self.send_json(502, {"message": "Delta order history unavailable."}, origin)
            return
        self.send_json(200, payload, origin)


class PositionsHandler(DashboardHandler):
    """Serve the new read-only view while the existing engine stays active."""

    def do_GET(self):
        if self.path not in (POSITIONS_PATH, ACTIVITY_PATH):
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        origin = f"http://127.0.0.1:{DASHBOARD_PORT}"
        if self.headers.get("Origin") != origin:
            self.send_error(HTTPStatus.FORBIDDEN)
            return
        if self.path == POSITIONS_PATH:
            self.send_positions(origin)
        else:
            self.send_activity(origin)

    def do_POST(self):
        self.send_error(HTTPStatus.METHOD_NOT_ALLOWED)


class DashboardServer(ThreadingHTTPServer):
    def server_bind(self):
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.allow_reuse_address = False
            self.allow_reuse_port = False
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def main():
    positions_only = sys.argv[1:] == ["--positions-only"]
    port, handler = (POSITIONS_PORT, PositionsHandler) if positions_only else (DASHBOARD_PORT, DashboardHandler)
    with DashboardServer(("127.0.0.1", port), handler) as server:
        if not positions_only:
            STRATEGY.launch()
        address = f"http://127.0.0.1:{server.server_port}/"
        print(f"{'Read-only positions feed' if positions_only else 'Dashboard'}: {address}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    # Existing Cloud deployments may still use this file as their entry point.
    streamlit_runner = sys.modules.get("streamlit.runtime.scriptrunner")
    if streamlit_runner is not None and streamlit_runner.get_script_run_ctx(suppress_warning=True):
        runpy.run_path(str(Path(__file__).with_name("streamlit_app.py")), run_name="__main__")
    else:
        main()
