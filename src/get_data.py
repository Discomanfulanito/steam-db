from datetime import UTC, datetime
from pathlib import Path

from src.api.fred_client import fetch_fred_series
from src.api.yfinance_client import fetch_stock_prices, fetch_ticker_profiles

LANDING_DIR = Path("data/landing")
TICKERS = ["AAPL", "MSFT", "NVDA", "GOOGL"]


def main() -> None:
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")

    prices_dir = LANDING_DIR / "stock_prices"
    macro_dir = LANDING_DIR / "macro_rates"
    profiles_dir = LANDING_DIR / "ticker_profiles"
    prices_dir.mkdir(parents=True, exist_ok=True)
    profiles_dir.mkdir(parents=True, exist_ok=True)
    macro_dir.mkdir(parents=True, exist_ok=True)

    # Yahoo Finance - Stock OHLCV
    prices_df = fetch_stock_prices(TICKERS, period="1mo")
    prices_file = prices_dir / f"prices_{ts}.parquet"
    prices_df.write_parquet(prices_file)
    print(f"Landed {len(prices_df)} stock rows -> {prices_file}")

    # Yahoo Finance - Slowly-changing ticker attributes (SCD2)
    profiles_df = fetch_ticker_profiles(TICKERS)
    profiles_file = profiles_dir / f"profiles_{ts}.parquet"
    profiles_df.write_parquet(profiles_file)
    print(f"Landed {len(profiles_df)} profile rows -> {profiles_file}")

    # FRED - Macroeconomic time series
    macro_df = fetch_fred_series("DGS10")
    macro_file = macro_dir / f"fred_dgs10_{ts}.parquet"
    macro_df.write_parquet(macro_file)
    print(f"Landed {len(macro_df)} macro rows -> {macro_file}")


if __name__ == "__main__":
    main()
