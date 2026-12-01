import argparse
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
from prefect import flow, task

from src.lakehouse import get_catalog, load_contract, to_aligned_arrow

BRONZE_CONTRACT = Path("contracts/bronze/bronze_contract.yml")
SILVER_CONTRACT = Path("contracts/silver/silver_contract.yml")


def _discover_tables(contract_paths: list[Path]) -> list[tuple[str, str]]:
    """Returns all (namespace, table_name) pairs declared in the given contracts."""
    tables: list[tuple[str, str]] = []
    for path in contract_paths:
        contract = load_contract(path)
        namespace = contract["namespace"]
        for table_name in contract["tables"]:
            tables.append((namespace, table_name))
    return tables


@task(name="compact-bronze-table")
def compact_bronze_table(
    namespace: str,
    table_name: str,
    min_files: int = 3,
    target_size_mb: int = 128,
    dry_run: bool = False,
) -> int:
    """Merges small Parquet files within fragmented day partitions into single files.

    Returns the number of partitions compacted.
    """
    catalog = get_catalog()
    full_name = f"{namespace}.{table_name}"
    table = catalog.load_table(full_name)

    files_df = pl.from_arrow(table.inspect.files())
    if not isinstance(files_df, pl.DataFrame) or files_df.is_empty():
        return 0
    if "partition" not in files_df.columns:
        return 0

    target_bytes = target_size_mb * 1024 * 1024

    # Unnest partition struct (e.g., ingested_at_day) and find fragmented partitions
    partitioned = files_df.unnest("partition")
    if "ingested_at_day" not in partitioned.columns:
        return 0

    candidates = (
        partitioned.filter(pl.col("file_size_in_bytes") < target_bytes)
        .group_by("ingested_at_day")
        .agg(
            pl.len().alias("file_count"),
            pl.col("file_size_in_bytes").sum().alias("total_bytes"),
        )
        .filter(pl.col("file_count") >= min_files)
        .sort("ingested_at_day")
    )

    if candidates.is_empty():
        print(f"{full_name}: no partitions need compaction.")
        return 0

    compacted = 0
    for row in candidates.iter_rows(named=True):
        day = row["ingested_at_day"]
        next_day = day + timedelta(days=1)
        row_filter = (
            f"ingested_at >= '{day.isoformat()}T00:00:00+00:00' "
            f"AND ingested_at < '{next_day.isoformat()}T00:00:00+00:00'"
        )

        if dry_run:
            print(
                f"[DRY RUN] {full_name} ({day}): would compact "
                f"{row['file_count']} files ({row['total_bytes'] / 1024:.1f} KB)"
            )
            compacted += 1
            continue

        part_df = table.scan(row_filter=row_filter).to_polars()
        aligned = to_aligned_arrow(part_df, table)

        # Atomically replaces only the matching partition files with 1 ZSTD file
        table.overwrite(aligned, overwrite_filter=row_filter)
        print(
            f"{full_name} ({day}): compacted {row['file_count']} files -> "
            f"1 file ({aligned.num_rows} rows)"
        )
        compacted += 1

    return compacted


@task(name="expire-table-snapshots")
def expire_table_snapshots(
    namespace: str,
    table_name: str,
    retention_days: int = 7,
    min_snapshots_to_keep: int = 5,
    dry_run: bool = False,
) -> int:
    """Expires Iceberg snapshots older than retention_days while preserving min_snapshots_to_keep.

    Returns the number of snapshots removed.
    """
    catalog = get_catalog()
    full_name = f"{namespace}.{table_name}"
    table = catalog.load_table(full_name)

    snapshots = sorted(table.snapshots(), key=lambda s: s.timestamp_ms)
    before_count = len(snapshots)
    if before_count <= min_snapshots_to_keep:
        print(
            f"{full_name}: {before_count} snapshots (<= min {min_snapshots_to_keep}), skipping."
        )
        return 0

    cutoff = datetime.now(UTC) - timedelta(days=retention_days)
    cutoff_ms = int(cutoff.timestamp() * 1000)

    desired_props: dict[str, str] = {
        "history.expire.max-snapshot-age-ms": str(retention_days * 24 * 60 * 60 * 1000),
        "history.expire.min-snapshots-to-keep": str(min_snapshots_to_keep),
    }
    if (
        any(table.properties.get(k) != v for k, v in desired_props.items())
        and not dry_run
    ):
        with table.transaction() as tx:
            tx.set_properties(desired_props)

    # Never touch the newest `min_snapshots_to_keep` snapshots or the active snapshot
    protected_ids = {s.snapshot_id for s in snapshots[-min_snapshots_to_keep:]}
    if current := table.current_snapshot():
        protected_ids.add(current.snapshot_id)

    to_expire = [
        s.snapshot_id
        for s in snapshots
        if s.timestamp_ms < cutoff_ms and s.snapshot_id not in protected_ids
    ]

    if not to_expire:
        print(f"{full_name}: no snapshots older than {retention_days}d.")
        return 0

    if dry_run:
        print(
            f"[DRY RUN] {full_name}: would expire {len(to_expire)} of {before_count} snapshots."
        )
        return len(to_expire)

    table.maintenance.expire_snapshots().older_than(cutoff).commit()

    after_count = len(table.snapshots())
    removed = before_count - after_count
    print(
        f"{full_name}: expired {removed} snapshots ({before_count} -> {after_count})."
    )
    return removed


@flow(name="lakehouse-maintenance")
def maintenance_flow(
    bronze_retention_days: int = 14,
    silver_retention_days: int = 5,
    min_snapshots: int = 5,
    min_files_to_compact: int = 3,
    dry_run: bool = False,
) -> None:
    bronze_tables = _discover_tables([BRONZE_CONTRACT])
    silver_tables = _discover_tables([SILVER_CONTRACT])

    # 1. Compact fragmented Bronze partitions first (creates a clean snapshot)
    for ns, tbl in bronze_tables:
        compact_bronze_table(
            namespace=ns,
            table_name=tbl,
            min_files=min_files_to_compact,
            dry_run=dry_run,
        )

    # 2. Expire old snapshots and delete unreferenced Parquet/manifest files
    for ns, tbl in bronze_tables:
        expire_table_snapshots(
            namespace=ns,
            table_name=tbl,
            retention_days=bronze_retention_days,
            min_snapshots_to_keep=min_snapshots,
            dry_run=dry_run,
        )

    for ns, tbl in silver_tables:
        expire_table_snapshots(
            namespace=ns,
            table_name=tbl,
            retention_days=silver_retention_days,
            min_snapshots_to_keep=min_snapshots,
            dry_run=dry_run,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Compact files and expire Iceberg snapshots."
    )
    parser.add_argument("--bronze-days", type=int, default=14)
    parser.add_argument("--silver-days", type=int, default=5)
    parser.add_argument("--min-snapshots", type=int, default=5)
    parser.add_argument("--min-files", type=int, default=3)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    maintenance_flow(
        bronze_retention_days=args.bronze_days,
        silver_retention_days=args.silver_days,
        min_snapshots=args.min_snapshots,
        min_files_to_compact=args.min_files,
        dry_run=args.dry_run,
    )
