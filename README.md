# EMA 9/21 Futures Strategy

The VPS scans the selected Delta perpetual futures on Mark Price candles after **Start strategy**. Choose 1, 3, 5, 10, 15 or 30 minutes, or 1 hour. The default is 15 minutes, and the active timeframe is locked until new entries are stopped.

## Run locally

Use Python 3.10 or later. The dashboard uses the Python standard library.

1. Copy `.env.example` to `.env`. In PowerShell, run `Copy-Item .env.example .env`.
2. Set `DELTA_API_KEY` and `DELTA_API_SECRET` in your local `.env`. Allowlist the server's public IPv4 address in Delta and enable the key's trading permission for live execution.
3. Run `python dashboard.py` from the project folder.
4. Open [the dashboard](http://127.0.0.1:8768/) in a browser or in the VS Code Integrated Browser.

The engine starts with new entries disabled on a fresh install. Select contracts and set lots per contract before confirming **Start strategy**. The engine saves that choice and resumes scanning new candles after a service restart. **Stop strategy** saves the stopped state and pauses new entries while the engine continues managing tracked positions. Keep the Python process running for software-managed exits.

## Trading rules

- For ETHUSD, EMA 9 crossing above EMA 21 on a completed candle signals a long, and crossing below signals a short. When Start is clicked, ETH immediately checks the latest completed crossover in the loaded Delta candle history and attempts an entry in that direction if the EMA lines still agree. After an RSI exit, it waits for a new crossover. ETH uses no Bollinger entry condition. Other contracts require the EMA crossover and Bollinger middle-line cross within the seven-candle setup window.
- EMA 9/21 crossover and a Bollinger middle-line cross must both occur within the seven-candle setup window. Entry is attempted when both conditions qualify. A newer opposite crossover replaces the setup.
- For contracts other than ETH, the stop-loss is the lowest low of the latest three completed candles for longs and the highest high for shorts. Targets use the actual fill and stop distance at 1.8R for longs and 2.5R for shorts, rounded to the contract tick. Ten seconds after a confirmed fill, the bot places a reduce-only conditional stop-loss limit order and a separate reduce-only target limit order on Delta.
- ETH has no stop-loss or target order. It stays open until running-candle RSI (14) reaches 73 or higher for a long or falls below 23 for a short. An opposite EMA crossover does not close ETH. After an RSI exit, it waits for a new EMA 9/21 crossover before entering again.
- Other contracts exit at running-candle RSI 78 or higher for longs and below 21 for shorts. A confirmed reverse EMA crossover also triggers an exit.
- Signals, RSI and stop/target monitoring use Delta Mark Price. Order placement uses the best bid and ask.
- Entries start with a post-only maker limit, checked and repriced at two-second intervals up to five times. After 12 seconds a market fallback can be attempted after confirmed cancellation with no fills, while the entry remains valid. A partial fill cancels the remainder and manages the filled lots.
- Software-managed exits use reduce-only post-only limits with repricing for up to 20 seconds. The last limit stays resting after that window, and the position stays open until the exit fills. Keep the engine online.

## Deploy the Streamlit dashboard

In Streamlit Community Cloud, select this GitHub repository, branch `main`, and main file path `streamlit_app.py`. Existing deployments using `dashboard.py` also open the Streamlit dashboard. For a local preview, run `python -m pip install -r requirements.txt` and `python -m streamlit run streamlit_app.py`.

The Streamlit app opens without credentials. You can connect with a read-only key to see positions and recent orders, or enable live controls by adding these values in Streamlit Cloud's app Secrets:

```toml
DELTA_API_KEY = "your_delta_india_trade_enabled_key"
DELTA_API_SECRET = "your_delta_api_secret"
DASHBOARD_ACCESS_CODE = "a_long_unique_random_access_code"
```

Delta must allowlist the cloud server's outbound IPv4 for the live key. Unlock the dashboard, select contracts and lots, and confirm **Start strategy** to enable real orders. **Stop strategy** pauses entries and continues managing positions opened by that engine. Run only one strategy engine for the same account and contracts. If you change the credentials for the same API key, reboot the Streamlit app to refresh the cached trading connection.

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
