from datetime import datetime, timezone
from io import BytesIO
import httpx
import polars as pl


def fetch_fred_series(series_id: str = "DGS10") -> pl.DataFrame:
    """Fetches macroeconomic time series from FRED's public CSV endpoint."""
    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
    response = httpx.get(url, timeout=30.0)
    response.raise_for_status()

    ingested_at = datetime.now(timezone.utc)

    # FRED represents bank holidays / missing observations as "."
    raw = pl.read_csv(BytesIO(response.content), null_values=["."])
    date_col, val_col = raw.columns[0], raw.columns[1]

    return raw.select(
        pl.lit(series_id).alias("series_id"),
        pl.col(date_col).str.to_date("%Y-%m-%d").alias("observation_date"),
        pl.col(val_col).cast(pl.Float64).alias("value"),
        pl.lit("fred").alias("source"),
        pl.lit(ingested_at).cast(pl.Datetime("us", "UTC")).alias("ingested_at"),
    ).drop_nulls(subset=["value"])