"""Reusable SCD Type 2 change detection.

Pure Polars, no Iceberg dependency, so it is easy to unit test.

Dimension row layout (besides business key + tracked columns):
    valid_from  timestamptz  start of validity (inclusive)
    valid_to    timestamptz  end of validity (exclusive); NULL while open
    is_current  boolean      True for the single open version per key
"""

from datetime import UTC, datetime

import polars as pl

TS = pl.Datetime("us", "UTC")

# First-ever version of a key is valid "since forever", so facts dated before we
# first ingested the attributes still join to a dimension row.
INITIAL_VALID_FROM = datetime(1970, 1, 1, tzinfo=UTC)


def compute_scd2_changes(
    current: pl.DataFrame,
    incoming: pl.DataFrame,
    *,
    key: list[str],
    tracked: list[str],
    effective_col: str = "ingested_at",
    initial_valid_from: datetime = INITIAL_VALID_FROM,
) -> pl.DataFrame:
    """Returns the rows to upsert into the dimension (empty if nothing changed).

    The result contains:
      * closed rows  - the previously current version, with valid_to set and
                       is_current=False (same PK as the existing row -> UPDATE)
      * new versions - brand new keys (valid_from=initial_valid_from, so the
                       first version covers all earlier history) or a changed
                       key's new version (valid_from=effective_col);
                       is_current=True (-> INSERT)

    `incoming` must hold at most one row per key (latest snapshot).
    Re-running with the same snapshot is a no-op (idempotent); snapshots that
    are not newer than the current version are ignored (out-of-order replays).
    """
    open_rows = current.filter(pl.col("is_current"))

    prev_cols = ["valid_from", *tracked]
    prev = open_rows.select([*key, *prev_cols]).rename(
        {c: f"{c}__prev" for c in prev_cols}
    )
    joined = incoming.join(prev, on=key, how="left")

    is_new = pl.col("valid_from__prev").is_null()
    # ne_missing: NULL vs value counts as a change, NULL vs NULL does not
    changed = pl.any_horizontal(
        [pl.col(c).ne_missing(pl.col(f"{c}__prev")) for c in tracked]
    )
    is_newer = pl.col(effective_col) > pl.col("valid_from__prev")
    todo = joined.filter(is_new | (changed & is_newer))

    new_versions = todo.select(
        *key,
        *tracked,
        pl.when(is_new)
        .then(pl.lit(initial_valid_from, dtype=TS))
        .otherwise(pl.col(effective_col))
        .alias("valid_from"),
        pl.lit(None, dtype=TS).alias("valid_to"),
        pl.lit(True).alias("is_current"),
    )

    closed = (
        open_rows.join(
            todo.select(*key, pl.col(effective_col).alias("_new_from")),
            on=key,
            how="inner",
        )
        .with_columns(
            pl.col("_new_from").alias("valid_to"),
            pl.lit(False).alias("is_current"),
        )
        .drop("_new_from")
    )

    return pl.concat(
        [closed, new_versions.select(closed.columns)], how="vertical_relaxed"
    )


def assert_single_current(dim: pl.DataFrame, key: list[str]) -> None:
    """Invariant: exactly one open version per business key, no overlaps."""
    dupes = (
        dim.filter(pl.col("is_current"))
        .group_by(key)
        .len()
        .filter(pl.col("len") > 1)
    )
    if dupes.height:
        raise ValueError(f"SCD2 violation: {dupes.height} keys have >1 current row.")

    # Each non-current row must be closed, and no gaps/overlaps between versions
    ordered = dim.sort([*key, "valid_from"]).with_columns(
        pl.col("valid_from").shift(-1).over(key).alias("_next_from")
    )
    bad = ordered.filter(
        pl.col("_next_from").is_not_null()
        & (pl.col("valid_to").is_null() | (pl.col("valid_to") != pl.col("_next_from")))
    )
    if bad.height:
        raise ValueError(f"SCD2 violation: {bad.height} versions overlap or have gaps.")
    