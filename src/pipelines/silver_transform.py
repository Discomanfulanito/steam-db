import argparse
from pathlib import Path

import duckdb
import polars as pl
from prefect import task

from src.lakehouse import (
    evolve_schema,
    get_catalog,
    get_or_create_table,
    load_contract,
    to_aligned_arrow,
    validate_quality,
)

CONTRACT_PATH = Path("contracts/silver/silver_contract.yml")
SQL_PATH = Path("sql/transforms/silver_daily_market.sql")


@task(name="silver-daily-market")
def build_daily_market(full_refresh: bool = False) -> None:
    catalog = get_catalog()
    contract = load_contract(CONTRACT_PATH)
    namespace = contract["namespace"]
    table_name = "daily_market_snapshot"
    table_spec = contract["tables"][table_name]

    prices_table = catalog.load_table("bronze.stock_prices")
    macro_table = catalog.load_table("bronze.macro_rates")

    dim_df = (
        catalog.load_table(f"{namespace}.dim_ticker")
        .scan()
        .to_polars()
        .with_columns(
            pl.col("valid_from").dt.date().alias("valid_from_date"),
            pl.col("valid_to").dt.date().alias("valid_to_date"),
        )
    )

    con = duckdb.connect()
    con.register("silver_dim_ticker", dim_df.to_arrow())
    prices_table.scan().to_duckdb(table_name="bronze_stock_prices", connection=con)
    macro_table.scan().to_duckdb(table_name="bronze_macro_rates", connection=con)

    query = SQL_PATH.read_text(encoding="utf-8")
    silver_df = con.sql(query).pl()

    validate_quality(silver_df, table_spec)

    # Guard: overlapping dim versions would fan out facts and duplicate PKs
    pk = table_spec["primary_key"]
    if silver_df.select(pl.struct(pk).is_duplicated().any()).item():
        raise ValueError(
            "Duplicate (ticker, trade_date) after dim join: overlapping SCD2 versions."
        )

    silver_table = get_or_create_table(catalog, namespace, table_name, table_spec)
    added = evolve_schema(silver_table, table_spec)
    if added:
        print(f"Schema evolved, added columns: {added}")
    aligned_arrow = to_aligned_arrow(silver_df, silver_table)

    if full_refresh:
        # The transform recomputes every row from bronze, so overwriting is safe.
        # Needed once after schema evolution: upsert can't compare against data
        # files written before the new columns existed.
        silver_table.overwrite(aligned_arrow)
        print(f"Silver full refresh complete -> {aligned_arrow.num_rows} rows")
    else:
        upsert_result = silver_table.upsert(
            df=aligned_arrow,
            join_cols=table_spec["primary_key"],
        )
        print(
            f"Silver upsert complete -> "
            f"inserted: {upsert_result.rows_inserted}, updated: {upsert_result.rows_updated}"
        )

    print("\nLatest Silver Rows:")
    print(silver_table.scan().to_polars().tail(8))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Overwrite the silver table instead of upserting (use after schema changes).",
    )
    build_daily_market(full_refresh=parser.parse_args().full_refresh)
