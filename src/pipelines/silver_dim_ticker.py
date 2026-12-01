from pathlib import Path
from prefect import task
import polars as pl

from src.lakehouse import (
    get_catalog,
    get_or_create_table,
    load_contract,
    to_aligned_arrow,
    validate_quality,
)
from src.scd2 import assert_single_current, compute_scd2_changes

CONTRACT_PATH = Path("contracts/silver/silver_contract.yml")
TABLE_NAME = "dim_ticker"


@task(name="silver-dim-ticker")
def update_dim_ticker() -> None:
    catalog = get_catalog()
    contract = load_contract(CONTRACT_PATH)
    namespace = contract["namespace"]
    table_spec = contract["tables"][TABLE_NAME]
    key = table_spec["scd2"]["business_key"]
    tracked = table_spec["scd2"]["tracked_columns"]

    # Latest bronze snapshot per ticker
    bronze = catalog.load_table("bronze.ticker_profiles").scan().to_polars()
    incoming = (
        bronze.with_columns(pl.col("ticker").str.strip_chars().str.to_uppercase())
        .sort("ingested_at")
        .unique(subset=key, keep="last", maintain_order=True)
        .select([*key, *tracked, "ingested_at"])
    )

    dim_table = get_or_create_table(catalog, namespace, TABLE_NAME, table_spec)
    current = dim_table.scan().to_polars()

    changes = compute_scd2_changes(current, incoming, key=key, tracked=tracked)
    if changes.is_empty():
        print("dim_ticker: no attribute changes detected.")
        return

    validate_quality(changes, table_spec)

    # One atomic commit: closes old versions (PK match -> update) and
    # inserts new versions (new PK -> insert).
    result = dim_table.upsert(
        df=to_aligned_arrow(changes, dim_table),
        join_cols=table_spec["primary_key"],
    )
    print(
        f"dim_ticker SCD2 -> new versions: {result.rows_inserted}, "
        f"closed versions: {result.rows_updated}"
    )

    final = dim_table.scan().to_polars()
    assert_single_current(final, key)
    print(final.sort([*key, "valid_from"]))


if __name__ == "__main__":
    update_dim_ticker()
