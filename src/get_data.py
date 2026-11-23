from datetime import datetime, timezone
from pathlib import Path
from src.api.fred_client import fetch_fred_series
from src.api.yfinance_client import fetch_stock_prices

LANDING_DIR = Path("data/landing")
TICKERS = ["AAPL", "MSFT", "NVDA", "GOOGL"]


def main() -> None:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    prices_dir = LANDING_DIR / "stock_prices"
    macro_dir = LANDING_DIR / "macro_rates"
    prices_dir.mkdir(parents=True, exist_ok=True)
    macro_dir.mkdir(parents=True, exist_ok=True)

    # Fetch stock OHLCV from Yahoo Finance 
    prices_df = fetch_stock_prices(TICKERS, period="1mo")
    prices_file = prices_dir / f"prices_{ts}.parquet"
    prices_df.write_parquet(prices_file)
    print(f"Landed {len(prices_df)} stock rows -> {prices_file}")

    # Fetch macroeconomic time series from FRED
    macro_df = fetch_fred_series("DGS10")
    macro_file = macro_dir / f"fred_dgs10_{ts}.parquet"
    macro_df.write_parquet(macro_file)
    print(f"Landed {len(macro_df)} macro rows -> {macro_file}")


if __name__ == "__main__":
    main()