from datetime import datetime, timezone
import polars as pl
import yfinance as yf


def fetch_stock_prices(tickers: list[str], period: str = "1mo") -> pl.DataFrame:
    """Fetches daily OHLCV bars from Yahoo Finance."""
    frames: list[pl.DataFrame] = []
    ingested_at = datetime.now(timezone.utc)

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