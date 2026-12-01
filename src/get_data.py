from datetime import UTC, datetime
from pathlib import Path

from prefect import task

from src.api.fred_client import fetch_fred_series
from src.api.yfinance_client import fetch_stock_prices, fetch_ticker_profiles

LANDING_DIR = Path("data/landing")
TICKERS = ["AAPL", "MSFT", "NVDA", "GOOGL"]


def _save_landing(df, table_name: str) -> Path:
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out_dir = LANDING_DIR / table_name
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{table_name}_{ts}.parquet"
    df.write_parquet(path)
    return path


@task(name="fetch-stock-prices", retries=3, retry_delay_seconds=15)
def fetch_prices_task() -> Path:
    df = fetch_stock_prices(TICKERS, period="1mo")
    return _save_landing(df, "stock_prices")


@task(name="fetch-ticker-profiles", retries=3, retry_delay_seconds=15)
def fetch_profiles_task() -> Path:
    df = fetch_ticker_profiles(TICKERS)
    return _save_landing(df, "ticker_profiles")


@task(name="fetch-macro-rates", retries=3, retry_delay_seconds=15)
def fetch_macro_task() -> Path:
    df = fetch_fred_series("DGS10")
    return _save_landing(df, "macro_rates")
