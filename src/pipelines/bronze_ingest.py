import shutil
from pathlib import Path

import polars as pl
from pyiceberg.table import Table

from src.lakehouse import (
    get_catalog,
    get_or_create_table,
    load_contract,
    to_aligned_arrow,
)

LANDING_DIR = Path("data/landing")
CONTRACT_PATH = Path("contracts/bronze/bronze_contract.yml")


AUDIT_BRANCH = "audit"


def _remove_branch_if_exists(table: Table, branch: str) -> None:
    table.refresh()
    if branch in table.metadata.refs:
        table.manage_snapshots().remove_branch(branch).commit()


def ingest_table(catalog, namespace: str, table_name: str, table_spec: dict) -> None:
    source_dir = LANDING_DIR / table_name
    files = sorted(source_dir.glob("*.parquet"))
    if not files:
        print(f"No new landing files for {namespace}.{table_name}")
        return

    df = pl.concat([pl.read_parquet(f) for f in files])
    table = get_or_create_table(catalog, namespace, table_name, table_spec)

    # Evolve schema if upstream source added new columns
    with table.update_schema() as schema_update:
        schema_update.union_by_name(df.to_arrow().schema)

    arrow_data = to_aligned_arrow(df, table)

    # Write-Audit-Publish (WAP) using an Iceberg branch
    snapshot = table.current_snapshot()

    if snapshot is None:
        table.append(arrow_data)
    else:
        main_id = snapshot.snapshot_id

        # A crashed earlier run may have left its branch behind; it only ever
        # holds unpublished data, so it is safe to discard.
        _remove_branch_if_exists(table, AUDIT_BRANCH)
        table.manage_snapshots().create_branch(
            snapshot_id=main_id, branch_name=AUDIT_BRANCH
        ).commit()

        try:
            table.append(arrow_data, branch=AUDIT_BRANCH)

            # Audit the staged branch before promoting to main
            audit_snap = table.snapshot_by_name(AUDIT_BRANCH)
            assert audit_snap is not None, "Audit branch snapshot missing"
            staged_rows = (
                table.scan(snapshot_id=audit_snap.snapshot_id).to_arrow().num_rows
            )
            assert staged_rows > 0, "Audit failed: staged branch is empty"

            # Publish: point `main` to the audit branch snapshot
            table.manage_snapshots().set_current_snapshot(
                ref_name=AUDIT_BRANCH
            ).commit()
        finally:
            # Runs on success and on failure, so no branch is ever left behind
            _remove_branch_if_exists(table, AUDIT_BRANCH)

    # Move processed files so re-runs stay idempotent
    archive_dir = source_dir / "_processed"
    archive_dir.mkdir(exist_ok=True)
    for f in files:
        shutil.move(str(f), str(archive_dir / f.name))

    committed_snapshot = table.current_snapshot()
    assert committed_snapshot is not None
    print(
        f"Committed {len(df)} rows to {namespace}.{table_name} (snapshot: {committed_snapshot.snapshot_id})"
    )


def main() -> None:
    catalog = get_catalog()
    contract = load_contract(CONTRACT_PATH)
    namespace = contract["namespace"]

    for table_name, table_spec in contract["tables"].items():
        ingest_table(catalog, namespace, table_name, table_spec)


if __name__ == "__main__":
    main()
