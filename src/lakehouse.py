from pathlib import Path

import polars as pl
import pyarrow as pa
import yaml
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform, MonthTransform
from pyiceberg.types import (
    BooleanType,
    DateType,
    DoubleType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

TYPE_MAP = {
    "string": StringType(),
    "boolean": BooleanType(),
    "date": DateType(),
    "double": DoubleType(),
    "long": LongType(),
    "timestamptz": TimestamptzType(),
}

TRANSFORM_MAP = {
    "day": DayTransform(),
    "month": MonthTransform(),
}


def get_catalog() -> Catalog:
    """Loads a local SQLite-backed Iceberg catalog rooted at ./data."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    return load_catalog(
        "local_lakehouse",
        type="sql",
        uri=f"sqlite:///{DATA_DIR}/catalog.db",
        warehouse=DATA_DIR.as_uri(),
    )


def load_contract(contract_path: str | Path) -> dict:
    with open(contract_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_schema_and_partition(table_spec: dict) -> tuple[Schema, PartitionSpec]:
    """Converts a YAML contract table definition into PyIceberg Schema & PartitionSpec."""
    name_to_id: dict[str, int] = {}
    fields: list[NestedField] = []

    for col in table_spec["columns"]:
        name_to_id[col["name"]] = col["id"]
        fields.append(
            NestedField(
                field_id=col["id"],
                name=col["name"],
                field_type=TYPE_MAP[col["type"]],
                required=col.get("required", False),
            )
        )

    pk_names = table_spec.get("primary_key", [])
    identifier_ids = [name_to_id[name] for name in pk_names]
    schema = Schema(*fields, identifier_field_ids=identifier_ids)

    part_col = table_spec.get("partition_by")
    if part_col:
        transform = TRANSFORM_MAP[table_spec.get("partition_transform", "day")]
        partition_spec = PartitionSpec(
            PartitionField(
                source_id=name_to_id[part_col],
                field_id=1000,
                transform=transform,
                name=f"{part_col}_{table_spec.get('partition_transform', 'day')}",
            )
        )
    else:
        partition_spec = PartitionSpec()

    return schema, partition_spec


def get_or_create_table(
    catalog: Catalog, namespace: str, table_name: str, table_spec: dict
) -> Table:
    try:
        catalog.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass

    full_name = f"{namespace}.{table_name}"
    schema, partition_spec = build_schema_and_partition(table_spec)

    try:
        return catalog.create_table(
            identifier=full_name,
            schema=schema,
            partition_spec=partition_spec,
            properties={
                "format-version": "2",
                "write.parquet.compression-codec": "zstd",
            },
        )
    except TableAlreadyExistsError:
        return catalog.load_table(full_name)


def evolve_schema(table: Table, table_spec: dict) -> list[str]:
    """Adds contract columns missing from the table (always as optional).

    Additive only; never changes nullability of existing columns, so primary
    key fields stay required. Returns the names of added columns.
    """
    existing = {f.name for f in table.schema().fields}
    missing = [c for c in table_spec["columns"] if c["name"] not in existing]
    if missing:
        with table.update_schema() as update:
            for col in missing:
                update.add_column(col["name"], TYPE_MAP[col["type"]], required=False)
    return [c["name"] for c in missing]


def validate_quality(df: pl.DataFrame, table_spec: dict) -> None:
    """Enforces quality rules declared in the YAML contract."""
    checks = table_spec.get("quality_checks", {})

    for col in checks.get("not_null", []):
        null_count = df.filter(pl.col(col).is_null()).height
        if null_count > 0:
            raise ValueError(
                f"Contract violation: column '{col}' has {null_count} null values."
            )

    for col in checks.get("positive", []):
        bad_count = df.filter(pl.col(col) <= 0).height
        if bad_count > 0:
            raise ValueError(
                f"Contract violation: column '{col}' has {bad_count} non-positive values."
            )


def to_aligned_arrow(df: pl.DataFrame, table: Table) -> pa.Table:
    """Aligns Polars Arrow nullability and column order with the target Iceberg schema."""
    target_arrow_schema = table.schema().as_arrow()
    ordered_df = df.select([field.name for field in target_arrow_schema])
    return ordered_df.to_arrow().cast(target_arrow_schema)
