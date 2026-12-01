"""End-to-end SCD2: landing -> bronze -> silver dim -> silver snapshot.

Runs the real pipelines against a throwaway Iceberg warehouse in tmp_path.
"""

from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from src.lakehouse import get_catalog
from src.pipelines import bronze_ingest, silver_dim_ticker, silver_transform

TS = pl.Datetime("us", "UTC")
T1 = datetime(2026, 11, 5, 9, 0, tzinfo=UTC)
T2 = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
TRADE_DATES = [
    date(2026, 11, 18),
    date(2026, 11, 19),
    date(2026, 11, 20),
    date(2026, 11, 23),
]


@pytest.fixture
def landing(tmp_path, monkeypatch) -> Path:
    monkeypatch.setattr("src.lakehouse.DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(bronze_ingest, "LANDING_DIR", tmp_path / "landing")
    return tmp_path / "landing"


def land(landing: Path, table: str, name: str, df: pl.DataFrame) -> None:
    folder = landing / table
    folder.mkdir(parents=True, exist_ok=True)
    df.write_parquet(folder / name)


def prices_df() -> pl.DataFrame:
    n = len(TRADE_DATES)
    return pl.DataFrame(
        {
            "ticker": ["AAPL"] * n,
            "trade_date": TRADE_DATES,
            "open": [100.0] * n,
            "high": [101.0] * n,
            "low": [99.0] * n,
            "close": [100.0 + i for i in range(n)],
            "volume": [1_000] * n,
            "source": ["test"] * n,
            "ingested_at": [T1] * n,
        },
        schema={
            "ticker": pl.String,
            "trade_date": pl.Date,
            "open": pl.Float64,
            "high": pl.Float64,
            "low": pl.Float64,
            "close": pl.Float64,
            "volume": pl.Int64,
            "source": pl.String,
            "ingested_at": TS,
        },
    )


def macro_df() -> pl.DataFrame:
    n = len(TRADE_DATES)
    return pl.DataFrame(
        {
            "series_id": ["DGS10"] * n,
            "observation_date": TRADE_DATES,
            "value": [4.2] * n,
            "source": ["test"] * n,
            "ingested_at": [T1] * n,
        },
        schema={
            "series_id": pl.String,
            "observation_date": pl.Date,
            "value": pl.Float64,
            "source": pl.String,
            "ingested_at": TS,
        },
    )


def profile_df(sector: str, ingested_at: datetime) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "ticker": ["AAPL"],
            "company_name": ["Apple Inc."],
            "sector": [sector],
            "industry": ["Hardware"],
            "exchange": ["NMS"],
            "currency": ["USD"],
            "country": ["United States"],
            "source": ["test"],
            "ingested_at": [ingested_at],
        },
        schema={
            "ticker": pl.String,
            "company_name": pl.String,
            "sector": pl.String,
            "industry": pl.String,
            "exchange": pl.String,
            "currency": pl.String,
            "country": pl.String,
            "source": pl.String,
            "ingested_at": TS,
        },
    )


def sector_by_date(catalog) -> dict[date, str | None]:
    silver = catalog.load_table("silver.daily_market_snapshot").scan().to_polars()
    return dict(zip(silver["trade_date"].to_list(), silver["sector"].to_list()))


def test_attribute_change_flows_through_to_point_in_time_facts(landing):
    # --- Day 1: initial load -------------------------------------------------
    land(landing, "stock_prices", "prices_1.parquet", prices_df())
    land(landing, "macro_rates", "macro_1.parquet", macro_df())
    land(landing, "ticker_profiles", "profiles_1.parquet", profile_df("Technology", T1))

    bronze_ingest.main()
    silver_dim_ticker.main()
    silver_transform.main()

    catalog = get_catalog()
    dim = catalog.load_table("silver.dim_ticker").scan().to_polars()
    assert dim.height == 1
    first = dim.row(0, named=True)
    assert first["valid_from"] == datetime(1970, 1, 1, tzinfo=UTC)  # backdated
    assert first["valid_to"] is None and first["is_current"] is True
    assert set(sector_by_date(catalog).values()) == {"Technology"}

    # --- Day 2: source changes the sector; a crashed run left a stale branch --
    profiles = catalog.load_table("bronze.ticker_profiles")
    snap = profiles.current_snapshot()
    assert snap is not None
    profiles.manage_snapshots().create_branch(
        snapshot_id=snap.snapshot_id, branch_name="audit"
    ).commit()

    land(
        landing,
        "ticker_profiles",
        "profiles_2.parquet",
        profile_df("Communication", T2),
    )
    bronze_ingest.main()  # must survive the stale branch and clean up after itself
    profiles.refresh()
    assert "audit" not in profiles.metadata.refs

    silver_dim_ticker.main()
    silver_transform.main()  # normal upsert path now that files have all columns

    # --- Dimension holds both versions, contiguous ---------------------------
    dim = catalog.load_table("silver.dim_ticker").scan().to_polars().sort("valid_from")
    assert dim.height == 2
    old, new = dim.row(0, named=True), dim.row(1, named=True)
    assert (old["sector"], old["is_current"], old["valid_to"]) == (
        "Technology",
        False,
        T2,
    )
    assert (new["sector"], new["is_current"], new["valid_from"]) == (
        "Communication",
        True,
        T2,
    )
    assert new["valid_to"] is None

    # --- Facts carry the sector that was valid on their trade date -----------
    assert sector_by_date(catalog) == {
        date(2026, 11, 18): "Technology",
        date(2026, 11, 19): "Technology",
        date(2026, 11, 20): "Communication",
        date(2026, 11, 23): "Communication",
    }

    # --- Re-running with no new data is a no-op for the dimension ------------
    silver_dim_ticker.main()
    assert catalog.load_table("silver.dim_ticker").scan().to_polars().height == 2
