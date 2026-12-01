from datetime import UTC, datetime

import polars as pl

from src.scd2 import INITIAL_VALID_FROM, assert_single_current, compute_scd2_changes

KEY = ["ticker"]
TRACKED = ["sector", "industry"]
TS = pl.Datetime("us", "UTC")
T1 = datetime(2026, 11, 1, tzinfo=UTC)
T2 = datetime(2026, 11, 15, tzinfo=UTC)
T3 = datetime(2026, 12, 1, tzinfo=UTC)


def dim(rows: list[tuple]) -> pl.DataFrame:
    return pl.DataFrame(
        rows,
        schema={
            "ticker": pl.String,
            "sector": pl.String,
            "industry": pl.String,
            "valid_from": TS,
            "valid_to": TS,
            "is_current": pl.Boolean,
        },
        orient="row",
    )


def snap(rows: list[tuple]) -> pl.DataFrame:
    return pl.DataFrame(
        rows,
        schema={
            "ticker": pl.String,
            "sector": pl.String,
            "industry": pl.String,
            "ingested_at": TS,
        },
        orient="row",
    )


def run(current, incoming):
    return compute_scd2_changes(current, incoming, key=KEY, tracked=TRACKED)


def test_first_load_inserts_open_versions_backdated():
    out = run(dim([]), snap([("AAPL", "Tech", "Hardware", T1)]))
    assert out.height == 1
    row = out.row(0, named=True)
    assert row["valid_from"] == INITIAL_VALID_FROM  # not T1: covers earlier facts
    assert row["valid_to"] is None and row["is_current"] is True


def test_new_key_is_backdated_but_changed_key_uses_real_timestamp():
    cur = dim([("AAPL", "Tech", "Hardware", INITIAL_VALID_FROM, None, True)])
    out = run(
        cur,
        snap(
            [
                ("AAPL", "Tech", "Consumer Electronics", T2),
                ("MSFT", "Tech", "Software", T2),
            ]
        ),
    )
    by = {(r["ticker"], r["is_current"]): r for r in out.iter_rows(named=True)}
    assert by[("MSFT", True)]["valid_from"] == INITIAL_VALID_FROM
    assert by[("AAPL", True)]["valid_from"] == T2
    assert by[("AAPL", False)]["valid_to"] == T2


def test_unchanged_snapshot_is_noop():
    cur = dim([("AAPL", "Tech", "Hardware", T1, None, True)])
    assert run(cur, snap([("AAPL", "Tech", "Hardware", T2)])).is_empty()


def test_change_closes_old_and_opens_new():
    cur = dim([("AAPL", "Tech", "Hardware", T1, None, True)])
    out = run(cur, snap([("AAPL", "Tech", "Consumer Electronics", T2)])).sort(
        "valid_from"
    )
    old, new = out.row(0, named=True), out.row(1, named=True)

    assert (old["valid_from"], old["valid_to"], old["is_current"]) == (T1, T2, False)
    assert (new["valid_from"], new["valid_to"], new["is_current"]) == (T2, None, True)
    assert new["industry"] == "Consumer Electronics"


def test_null_to_value_is_a_change_and_null_to_null_is_not():
    cur = dim([("AAPL", "Tech", None, T1, None, True)])
    assert run(cur, snap([("AAPL", "Tech", None, T2)])).is_empty()
    assert run(cur, snap([("AAPL", "Tech", "Hardware", T2)])).height == 2


def test_stale_snapshot_is_ignored():
    cur = dim([("AAPL", "Tech", "Hardware", T2, None, True)])
    assert run(cur, snap([("AAPL", "Energy", "Oil", T1)])).is_empty()


def test_rerun_is_idempotent_and_invariants_hold():
    cur = dim([("AAPL", "Tech", "Hardware", T1, None, True)])
    incoming = snap([("AAPL", "Tech", "Consumer Electronics", T2)])
    changes = run(cur, incoming)

    # Apply changes like the Iceberg upsert: replace rows on (ticker, valid_from)
    merged = pl.concat([cur, changes], how="vertical_relaxed").unique(
        subset=["ticker", "valid_from"], keep="last"
    )
    assert_single_current(merged, KEY)
    assert run(merged, incoming).is_empty()
