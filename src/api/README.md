## Data Sources & API Behavior

### Yahoo Finance (`src/api/yfinance_client.py`)
- **Lazy execution:** `yf.Ticker(symbol)` performs no network I/O. Each attribute/method (`.info`, `.history()`, `.calendar`, `.options`) triggers a separate HTTP request to a different backend endpoint.
- **Rate limits:** Looping over `N` tickers across multiple attributes scales requests multiplicatively, so keep `.history()` and `.info` separated, and avoid chaining extra `.info`-style properties in tight loops.