from datetime import date, datetime, timezone
import polars as pl
import pytest
from src.lakehouse import build_schema_and_partition, load_contract, validate_quality


def test_silver_contract_schema_builds():
    contract = load_contract("contracts/silver/silver_contract.yml")
    table_spec = contract["tables"]["daily_market_snapshot"]
    schema, partition_spec = build_schema_and_partition(table_spec)

    assert "ticker" in schema.column_names
    assert len(partition_spec.fields) == 1


def test_silver_quality_gate_blocks_negative_prices():
    contract = load_contract("contracts/silver/silver_contract.yml")
    table_spec = contract["tables"]["daily_market_snapshot"]

    bad_df = pl.DataFrame(
        {
            "ticker": ["AAPL"],
            "trade_date": [date(2026, 11, 20)],
            "open": [220.0],
            "high": [225.0],
            "low": [219.0],
            "close": [-10.0],  # Invalid negative close price
            "volume": [50_000_000],
            "daily_return_pct": [0.5],
            "treasury_10y_yield": [4.25],
            "updated_at": [datetime.now(timezone.utc)],
        }
    )

    with pytest.raises(ValueError, match="non-positive"):
        validate_quality(bad_df, table_spec)