from pathlib import Path
import polars as pl
import duckdb
from src.lakehouse import (
    get_catalog,
    get_or_create_table,
    load_contract,
    to_aligned_arrow,
    validate_quality,
)

CONTRACT_PATH = Path("contracts/silver/silver_contract.yml")
SQL_PATH = Path("sql/transforms/silver_daily_market.sql")


def main() -> None:
    catalog = get_catalog()
    contract = load_contract(CONTRACT_PATH)
    namespace = contract["namespace"]
    table_name = "daily_market_snapshot"
    table_spec = contract["tables"][table_name]

    # 1. Load Bronze Iceberg tables into DuckDB via zero-copy Arrow scans
    prices_table = catalog.load_table("bronze.stock_prices")
    macro_table = catalog.load_table("bronze.macro_rates")

    con = duckdb.connect()
    prices_table.scan().to_duckdb(table_name="bronze_stock_prices", connection=con)
    macro_table.scan().to_duckdb(table_name="bronze_macro_rates", connection=con)

    # 2. Execute SQL transformation -> Polars DataFrame
    query = SQL_PATH.read_text(encoding="utf-8")
    silver_df = con.sql(query).pl()

    # 3. Enforce Silver YAML contract quality checks BEFORE writing
    validate_quality(silver_df, table_spec)

    # 4. Upsert (MERGE) into Silver Iceberg table using primary keys
    silver_table = get_or_create_table(catalog, namespace, table_name, table_spec)
    aligned_arrow = to_aligned_arrow(silver_df, silver_table)

    upsert_result = silver_table.upsert(
        df=aligned_arrow,
        join_cols=table_spec["primary_key"],
    )
    print(
        f"Silver upsert complete -> "
        f"inserted: {upsert_result.rows_inserted}, updated: {upsert_result.rows_updated}"
    )

    # Preview latest output
    print("\nLatest Silver Rows:")
    print(silver_table.scan().to_polars().tail(8))


if __name__ == "__main__":
    main()