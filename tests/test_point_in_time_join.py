"""Tests the real silver SQL against tiny DuckDB fixtures (no Iceberg needed)."""

from datetime import date, datetime
from pathlib import Path

import duckdb
import pytest

SQL_PATH = Path("sql/transforms/silver_daily_market.sql")
EPOCH = date(1970, 1, 1)
CHANGE = date(2026, 11, 20)
INGESTED = datetime(2026, 11, 1)


@pytest.fixture
def con():
    con = duckdb.connect()
    con.execute(
        """CREATE TABLE bronze_stock_prices (
            ticker VARCHAR, trade_date DATE, open DOUBLE, high DOUBLE, low DOUBLE,
            close DOUBLE, volume BIGINT, ingested_at TIMESTAMP)"""
    )
    con.execute(
        """CREATE TABLE bronze_macro_rates (
            series_id VARCHAR, observation_date DATE, value DOUBLE, ingested_at TIMESTAMP)"""
    )
    con.execute(
        """CREATE TABLE silver_dim_ticker (
            ticker VARCHAR, company_name VARCHAR, sector VARCHAR, industry VARCHAR,
            valid_from_date DATE, valid_to_date DATE)"""
    )
    # AAPL changes sector on 2026-11-20; MSFT has no dimension row at all
    con.executemany(
        "INSERT INTO silver_dim_ticker VALUES (?, ?, ?, ?, ?, ?)",
        [
            ("AAPL", "Apple Inc.", "Technology", "Hardware", EPOCH, CHANGE),
            ("AAPL", "Apple Inc.", "Communication", "Hardware", CHANGE, None),
        ],
    )
    prices = [
        ("AAPL", date(2026, 11, 19)),
        ("AAPL", date(2026, 11, 20)),  # boundary: valid_to is exclusive
        ("AAPL", date(2026, 11, 23)),
        ("MSFT", date(2026, 11, 19)),
    ]
    con.executemany(
        "INSERT INTO bronze_stock_prices VALUES (?, ?, 100, 101, 99, 100, 1000, ?)",
        [(t, d, INGESTED) for t, d in prices],
    )
    con.execute(
        "INSERT INTO bronze_macro_rates VALUES ('DGS10', DATE '2026-11-19', 4.2, ?)",
        [INGESTED],
    )
    return con


def run_sql(con) -> dict[tuple[str, date], dict]:
    rel = con.sql(SQL_PATH.read_text(encoding="utf-8"))
    cols = rel.columns
    rows = [dict(zip(cols, r)) for r in rel.fetchall()]
    return {(r["ticker"], r["trade_date"]): r for r in rows}


def test_each_trade_date_gets_the_version_valid_on_that_date(con):
    out = run_sql(con)
    assert out[("AAPL", date(2026, 11, 19))]["sector"] == "Technology"
    assert out[("AAPL", date(2026, 11, 20))]["sector"] == "Communication"
    assert out[("AAPL", date(2026, 11, 23))]["sector"] == "Communication"


def test_join_does_not_fan_out_facts(con):
    assert len(run_sql(con)) == 4  # one row per (ticker, trade_date)


def test_ticker_without_dimension_row_is_kept_with_null_attributes(con):
    row = run_sql(con)[("MSFT", date(2026, 11, 19))]
    assert row["sector"] is None and row["company_name"] is None
    assert row["close"] == 100
