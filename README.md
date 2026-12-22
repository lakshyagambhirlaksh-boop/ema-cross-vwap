# EMA 9/21 Futures Strategy

Select **ETHUSD**, **SOLUSD**, or both. Each contract uses its own Delta Mark Price candles, orders and position. Both use the dashboard's timeframe and lots per contract. Choose 1, 3, 5, 10, 15 or 30 minutes, or 1 hour. The default is 15 minutes, and the active timeframe is locked until new entries are stopped.

## Run locally

Use Python 3.10 or later. The dashboard uses the Python standard library.

1. Copy `.env.example` to `.env`. In PowerShell, run `Copy-Item .env.example .env`.
2. Set `DELTA_API_KEY` and `DELTA_API_SECRET` in your local `.env`. Allowlist the server's public IPv4 address in Delta and enable the key's trading permission for live execution.
3. Run `python dashboard.py` from the project folder.
4. Open [the dashboard](http://127.0.0.1:8768/) in a browser or in the VS Code Integrated Browser.

The engine starts with new entries disabled on a fresh install. Select contracts and set lots per contract before confirming **Start strategy**. The engine saves that choice and resumes scanning new candles after a service restart. **Stop strategy** saves the stopped state and pauses new entries while the engine continues managing tracked positions. Keep the Python process running for software-managed exits.

## Trading rules

- **Start strategy** checks the latest completed EMA 9/21 crossover for each selected contract with no open position. If the EMAs still agree, the bot can enter immediately. EMA 9 crossing above EMA 21 signals a long. Crossing below signals a short.
- An opposite crossover on a completed candle triggers a close for that contract. With entries enabled, the bot rechecks the direction after Delta confirms the position is flat, then attempts the reverse entry.
- Live Mark Price RSI (14) triggers a long exit at 74 or higher and a short exit below 22. After an RSI exit, the bot waits for a new crossover. Neither contract uses a stop-loss or target order.
- ETHUSD and SOLUSD entries, including reversals, start as post-only limits at the best bid for buys or best ask for sells.
- **Rejected entry.** After an explicit rejection the bot checks that the position is flat and retries the same order type at two-second intervals. Each type has a limit of 50 attempts including its first submission. If all 50 limit attempts fail, the bot abandons that entry. An uncertain response triggers a lookup using the existing order ID before any further submission.
- **Accepted limit.** Acceptance starts a separate timer. The bot checks and reprices the order as needed at 2, 4, 6, 8 and 10 seconds. Price edits keep the same deadline. A rejected edit does not trigger a duplicate order.
- **Unfilled limit.** At 12 seconds the bot cancels the resting entry and requests a market order once Delta confirms the original order is cleared, there are no fills and the position is flat. A partial fill cancels the remainder and the bot manages the filled lots. Delta response times can delay submission.
- Exits use reduce-only orders and can switch to market for the remaining size after 12 seconds once any resting limit is cleared.
- The VPS shows active symbols beside **Running live**. To change contracts, use **Stop strategy**, select the contracts, then confirm **Start strategy**. Saving a selection during a run applies the lot size to future entries and keeps the contract choice for the next start.

## Deploy the Streamlit dashboard

In Streamlit Community Cloud, select this GitHub repository, branch `main`, and main file path `streamlit_app.py`. Existing deployments using `dashboard.py` also open the Streamlit dashboard. For a local preview, run `python -m pip install -r requirements.txt` and `python -m streamlit run streamlit_app.py`.

The Streamlit app opens without credentials. You can connect with a read-only key to see positions and recent orders, or enable live controls by adding these values in Streamlit Cloud's app Secrets:

```toml
DELTA_API_KEY = "your_delta_india_trade_enabled_key"
DELTA_API_SECRET = "your_delta_api_secret"
DASHBOARD_ACCESS_CODE = "a_long_unique_random_access_code"
```

Delta must allowlist the cloud server's outbound IPv4 for the live key. Unlock the dashboard, select contracts and lots, and confirm **Start strategy** to enable real orders. **Stop strategy** pauses entries and continues managing positions opened by that engine. Run only one strategy engine for the same account and contracts. If you change the credentials for the same API key, reboot the Streamlit app to refresh the cached trading connection.

Streamlit Community Cloud can sleep or restart. While its process is down, software-managed exits cannot run. Cloud storage also does not guarantee that the position journal survives a redeploy. Use the local engine or an always-on host with persistent storage when continuous management is required.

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
