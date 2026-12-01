from datetime import UTC, datetime

import polars as pl
import yfinance as yf


def fetch_stock_prices(tickers: list[str], period: str = "1mo") -> pl.DataFrame:
    """Fetches daily OHLCV bars from Yahoo Finance."""
    frames: list[pl.DataFrame] = []
    ingested_at = datetime.now(UTC)

    for symbol in tickers:
        hist = yf.Ticker(symbol).history(period=period).reset_index()
        if hist.empty:
            continue

        df = pl.from_pandas(hist).select(
            pl.lit(symbol).alias("ticker"),
            pl.col("Date").dt.date().alias("trade_date"),
            pl.col("Open").cast(pl.Float64).alias("open"),
            pl.col("High").cast(pl.Float64).alias("high"),
            pl.col("Low").cast(pl.Float64).alias("low"),
            pl.col("Close").cast(pl.Float64).alias("close"),
            pl.col("Volume").cast(pl.Int64).alias("volume"),
            pl.lit("yfinance").alias("source"),
            pl.lit(ingested_at).cast(pl.Datetime("us", "UTC")).alias("ingested_at"),
        )
        frames.append(df)

    if not frames:
        raise RuntimeError("No stock data returned from yfinance.")

    return pl.concat(frames)


PROFILE_FIELDS = {
    "company_name": "longName",
    "sector": "sector",
    "industry": "industry",
    "exchange": "exchange",
    "currency": "currency",
    "country": "country",
}


def fetch_ticker_profiles(tickers: list[str]) -> pl.DataFrame:
    """Fetches slowly-changing descriptive attributes per ticker."""
    ingested_at = datetime.now(UTC)
    rows: list[dict[str, str | None]] = []

    for symbol in tickers:
        info = yf.Ticker(symbol).info or {}
        row: dict[str, str | None] = {"ticker": symbol}
        for col, yf_key in PROFILE_FIELDS.items():
            value = info.get(yf_key)
            row[col] = str(value) if value is not None else None
        rows.append(row)

    schema = {"ticker": pl.String, **{c: pl.String for c in PROFILE_FIELDS}}
    return pl.DataFrame(rows, schema=schema).with_columns(
        pl.lit("yfinance").alias("source"),
        pl.lit(ingested_at).cast(pl.Datetime("us", "UTC")).alias("ingested_at"),
    )

