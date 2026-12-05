# Delta Strategy Dashboard

The dashboard runs the BTC and ETH daily-options strategy. The futures strategy has been retired from automatic entry. The dashboard can still manage exits for previously tracked futures positions.

Select BTC and/or ETH, enter the lots per leg, save the selection, and click **Start strategy** to enable the daily calendar spread. During the 5:31 PM IST minute, green Supertrend on the last closed 30-minute candle selects calls and red selects puts. The bot buys the second expiry before selling the first expiry at the same strike, closest to 1% out of the money. At 5:30 PM the next day, the short settles on Delta and the bot closes the remaining long at market. The shared expiry dropdown shows listed expiries.

The bot uses market orders and persists each order reference before submission. If Delta gives an ambiguous response, the bot reconciles the original order ID before proceeding. An incomplete leg gets up to 20 retries, at least one second apart. After exhaustion the bot attempts to close the strategy-owned legs with reduce-only market orders. Clicking **Stop strategy** pauses new orders immediately, including any unfinished adjustment. Already submitted orders can still fill.

A local dashboard and Python trading engine for Delta Exchange India futures. The dashboard lists the ten configured perpetuals and any active dated futures returned by Delta India. The engine validates each contract against Delta's product metadata. The dashboard also shows connection status, open positions, and recent order activity. The repository includes a separate TradingView Pine strategy.

## Run locally

Use Python 3.10 or later. The dashboard uses the Python standard library.

1. Copy `.env.example` to `.env`. In PowerShell, run `Copy-Item .env.example .env`.
2. Set `DELTA_API_KEY` and `DELTA_API_SECRET` in your local `.env`. Allowlist the server's public IPv4 address in Delta and enable the key's trading permission for live execution.
3. Run `python dashboard.py` from the project folder.
4. Open [the dashboard](http://127.0.0.1:8768/) in a browser or in the VS Code Integrated Browser.

The engine starts with new entries disabled on a fresh install. Select contracts, submit a timeframe, and set lots per contract before confirming **Start strategy**. The engine saves that choice and resumes scanning new candles after a service restart. **Stop strategy** saves the stopped state and pauses new entries while the engine continues managing tracked positions. Keep the Python process running for software-managed exits.

## Trading rules

- A long setup starts when a candle closes below the lower 20-period, two-deviation Bollinger Band with RSI(14) below 32.
- The bot checks the last traded price for a break above the signal high. The setup can carry into later candles, and a newer qualifying signal replaces it.
- A breakout can open a long only when Supertrend (ATR length 10, multiplier 3) is bullish on the latest completed 2-hour candle.
- A short setup starts when a candle closes above the upper Bollinger Band with RSI(14) above 71. Within the next five candles, a break below the signal low can trigger entry if the last completed 2-hour Supertrend is bearish. A break above the signal high invalidates the setup. The stop is the signal high and the target is the lowest low of the last 55 completed candles at entry.
- If the 55-candle target is more than 1.2% from the entry fill, the bot uses the highest high for a long or the lowest low for a short from the last 30 completed candles saved at the entry trigger.
- Entries start with a post-only limit order at the best bid or ask. The bot checks every two seconds and reprices up to nine times. After about 19 seconds it may use a market order if the maker order has no fills and cancellation is confirmed. If a maker order partially fills, the bot cancels the rest and protects the filled lots. Exchange latency can extend the wait.
- The long stop is the signal candle low. The long target starts at the highest high of the last 55 completed candles at the entry trigger.
- Running-candle RSI triggers a long exit above 71 or a Bollinger Bands short exit at 25 or lower. Legacy short positions retain the 20-or-lower exit.
- For new positions, the bot stores the stop and target locally and monitors Delta's last traded price. Bot-triggered exits use reduce-only post-only limit orders. The bot checks and reprices the order every two seconds for up to 20 seconds, then leaves the limit resting and continues checking it. The position stays open until the exit fills. This requires the bot and its Delta connection to stay online.

The Python engine uses Delta candle data. It builds 10-minute candles from consecutive 5-minute candles and uses UTC day boundaries for session VWAP. Exact indicator parity with Delta's chart and the live order lifecycle have yet to be verified. Strategy entry and exit reason labels are available for orders sent by versions that include reason tags.

## Deploy the Streamlit dashboard

In Streamlit Community Cloud, select this GitHub repository, branch `main`, and main file path `streamlit_app.py`. Existing deployments using `dashboard.py` also open the Streamlit dashboard. For a local preview, run `python -m pip install -r requirements.txt` and `python -m streamlit run streamlit_app.py`.

The Streamlit app opens without credentials. You can connect with a read-only key to see positions and recent orders, or enable live controls by adding these values in Streamlit Cloud's app Secrets:

```toml
DELTA_API_KEY = "your_delta_india_trade_enabled_key"
DELTA_API_SECRET = "your_delta_api_secret"
DASHBOARD_ACCESS_CODE = "a_long_unique_random_access_code"
```

Delta must allowlist the cloud server's outbound IPv4 for the live key. Unlock the dashboard, select contracts and lots, submit your timeframe, and confirm **Start strategy** to enable real orders. **Stop strategy** pauses entries and continues managing positions opened by that engine. Run only one strategy engine for the same account and contracts. If you change the credentials for the same API key, reboot the Streamlit app to refresh the cached trading connection.

Streamlit Community Cloud can sleep or restart. While its process is down, software-managed exits cannot run. Delta's accepted stop-loss and target orders remain on the exchange. Cloud storage also does not guarantee that the position journal survives a redeploy. Use the local engine or an always-on host with persistent storage when continuous management is required.

## Deploy on a VPS

See [VPS deployment](VPS.md) for the Docker Compose setup, private dashboard access over SSH, and persistent position tracking.

## Source files

- `dashboard.py` serves the local dashboard.
- `delta_client.py` provides shared Delta API access and signs requests.
- `dashboard.html` contains the dashboard.
- `delta_strategy.py` evaluates candles and trade rules.
- `live_strategy.py` places orders and tracks strategy positions.
- `ema-cross-vwap.pine` is the TradingView strategy for chart testing.

Keep `.env`, API credentials, and the local position journal outside version control.
