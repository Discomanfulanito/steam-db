from pathlib import Path

import polars as pl
from prefect import task
from prefect.futures import PrefectFuture

from src.lakehouse import (
    get_catalog,
    get_or_create_table,
    load_contract,
    to_aligned_arrow,
)

CONTRACT_PATH = Path("contracts/bronze/bronze_contract.yml")


@task(name="bronze-ingest", task_run_name="bronze-{table_name}", retries=2)
def ingest_bronze_task(
    table_name: str, parquet_path: Path | PrefectFuture[Path]
) -> None:
    catalog = get_catalog()
    contract = load_contract(CONTRACT_PATH)
    namespace = contract["namespace"]
    table_spec = contract["tables"][table_name]

    resolved_path = (
        parquet_path.result()
        if isinstance(parquet_path, PrefectFuture)
        else parquet_path
    )

    df = pl.read_parquet(resolved_path)
    if df.is_empty():
        print(f"Skipping empty file for {namespace}.{table_name}")
        resolved_path.unlink(missing_ok=True)
        return

    table = get_or_create_table(catalog, namespace, table_name, table_spec)

    # Evolve schema if upstream added columns, then atomically append
    with table.update_schema() as schema_update:
        schema_update.union_by_name(df.to_arrow().schema)

    table.append(to_aligned_arrow(df, table))

    # Clean up staged file only AFTER Iceberg commit succeeds
    resolved_path.unlink(missing_ok=True)
    print(f"Committed {len(df)} rows to {namespace}.{table_name}")
