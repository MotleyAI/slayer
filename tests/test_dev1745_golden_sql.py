"""Golden SQL baseline for the "SQL-identical refactor" claim.

Existing suites passing unchanged is supporting evidence, not proof: they cover
the shapes someone already thought to test. This harness pins the emitted SQL
for a matrix that deliberately targets the Mode-A surfaces this PR rewires —
every migrated call site, each scope kind, and the dialects where quoting and
serialization differ — and FAILS on any unlisted delta.

Workflow
--------
The golden file is the BEFORE state, generated against the pre-refactor code.
When an implementation commit changes emitted SQL, this test fails with a diff.
That diff is the per-test approval artifact required by the golden-SQL approval protocol.

Blessing a change is deliberately a four-step loop:

1. The suite fails with a diff for ``<case_id>::<dialect>``.
2. Review it, then add that exact key to :data:`ALLOWED_DELTAS` with the reason.
3. ``SLAYER_UPDATE_GOLDEN=1 poetry run pytest tests/test_dev1745_golden_sql.py``
   — which rewrites **only** the listed keys.
4. Delete the now-stale manifest entries.

Step 3 is what makes ``SLAYER_UPDATE_GOLDEN`` safe: it can no longer regenerate
all 70 entries at once, so a change nobody listed cannot ride along on someone
else's approval. Step 4 is enforced by
:func:`test_allowed_deltas_are_not_stale` — an entry that has already been
blessed would otherwise sit there silently pre-authorising the *next*,
unintended change to the same key. Every committed state therefore has an empty
manifest.

Never regenerate to make the suite green. The whole point is that a change you
did not intend cannot pass silently.

Some baseline entries record currently-BROKEN SQL (a derived-of-derived field
emitted as a dangling reference; a `_cm_` CTE missing a fragment's join). Those
are expected to change — that is the fix landing, and the diff documents it.

Entries that raise record a structured ``{"error": ..., "message": ...}`` with
the exception's COMPLETE message, compared exactly. A bare type name would let
any new leak in the same case pass unnoticed; the full message pins the unbound
reference, the scope it leaked in, and the SQL that accompanied it, so those
entries carry the same evidentiary weight as the ones that emit SQL.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasetRelationship,
    SlayerDataset,
)
from slayer.core.query import SlayerQuery

from tests._engine_helpers import _engine_generate
from tests._golden_harness import (
    GoldenSuite,
    load_or_regenerate,
    merge_regenerated as _merge_regenerated,
    record_raise,
)


GOLDEN_PATH = Path(__file__).parent / "golden" / "dev1745_sql_baseline.json"

DIALECTS = ["postgres", "sqlite", "duckdb", "tsql", "bigquery"]

# ``<case_id>::<dialect>`` -> why this entry is allowed to change right now.
#
# This is a PENDING list, not a log: ``SLAYER_UPDATE_GOLDEN=1`` rewrites only
# these keys, and once a key has been regenerated its entry is stale and must be
# deleted (see the module docstring and ``test_allowed_deltas_are_not_stale``).
# A committed state always has this empty.
ALLOWED_DELTAS: dict[str, str] = {}


# --------------------------------------------------------------------------- #
# Dataset graph — every Mode-A surface is represented at least once.
# --------------------------------------------------------------------------- #
def _regions() -> SlayerDataset:
    return SlayerDataset(
        name="regions", data_source="test", sql_table="regions",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="population", datatype=DataType.FLOAT),
            DatasetField(name="weight", datatype=DataType.FLOAT),
            # DatasetField.sql — derived on a two-hop target
            DatasetField(name="pop_x2", expression="population * 2", datatype=DataType.FLOAT),
        ],
    )


def _customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers", data_source="test", sql_table="customers",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="region_id", datatype=DataType.INTEGER),
            DatasetField(name="spend", datatype=DataType.FLOAT),
            DatasetField(name="tier", datatype=DataType.STRING),
        ],
        relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
        aggregations=[
            Aggregation(
                name="wscaled_sum", expression="SUM({value} * {w})",
                params=[AggregationParam(name="w", sql="regions.weight")],
            ),
        ],
    )


def _orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders", data_source="test", sql_table="orders",
        # SlayerModel.filters — a Mode-A always-applied WHERE
        filters=["amount >= 0"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
            # 'status' also exists on regions — same-name collision
            DatasetField(name="status", datatype=DataType.STRING),
            # a field named like a statement keyword
            DatasetField(name="select", datatype=DataType.STRING),
            DatasetField(name="doubled", expression="amount * 2", datatype=DataType.FLOAT),
            # DatasetField.filter — Mode-A predicate crossing a relationship
            DatasetField(name="eu_amount", expression="amount",
                   filter="customers.tier = 'eu'", datatype=DataType.FLOAT),
            # raw ref that inlines to a constant (dual-scan contract)
            DatasetField(name="flag_const", expression="1", datatype=DataType.INTEGER),
            # Quoted dotted identifier. Mode-A is raw SQL for the TARGET
            # dialect, and this spelling is Postgres-flavoured: BigQuery quotes
            # identifiers with backticks and reads "..." as a STRING, so there
            # it parses as the literal expression 'customers'.'spend' — no
            # column reference, therefore no join to discover. The BigQuery
            # baseline entry records exactly that, which is what the dialect
            # does with this input rather than a defect to fix here. Mode-A
            # portability across quoting styles is a separate concern.
            DatasetField(name="quoted_cross", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression='"customers"."spend"') for d in ("BIGQUERY", "DUCKDB", "POSTGRES", "SQLITE", "TSQL")]),
                   datatype=DataType.FLOAT),
            # derived-of-derived, two hops (currently BROKEN — see module doc)
            DatasetField(name="deep_pop", expression="customers.regions.pop_x2",
                   datatype=DataType.FLOAT),
            DatasetField(name="multi_dataset",
                   expression="customers.spend + customers.regions.population",
                   datatype=DataType.FLOAT),
        ],
        relationships=[DatasetRelationship(
            to="customers", from_columns=["customer_id"], to_columns=["id"],
        )],
    )


def _q(**kw) -> SlayerQuery:
    kw.setdefault("population", "orders")
    return SlayerQuery(**kw)


# --------------------------------------------------------------------------- #
# The matrix. Keys are stable ids — renaming one is a golden change.
# --------------------------------------------------------------------------- #
def _cases() -> dict:
    dim_status = ["orders.status"]
    return {
        # --- host scope, plain Mode-A surfaces ---
        "host/model_filter": _q(
            dimensions=dim_status,
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
        ),
        "host/column_sql_derived": _q(
            dimensions=["orders.doubled"],
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
        ),
        "host/column_filter_crossing": _q(
            dimensions=dim_status,
            metrics=[{"metric": "sum(orders.eu_amount)", "alias": "m"}],
        ),
        "host/const_expanding_ref": _q(
            dimensions=dim_status,
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
            filters=["orders.flag_const == 1"],
        ),
        "host/quoted_dotted_identifier": _q(
            dimensions=["orders.quoted_cross"],
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
        ),
        "host/statement_keyword_column": _q(
            dimensions=["orders.select"],
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
        ),
        "host/same_named_column_and_model": _q(
            dimensions=dim_status,
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
            filters=["orders.status == 'x'"],
        ),
        # --- derived expansion ---
        "expand/derived_of_derived": _q(
            dimensions=["orders.deep_pop"],
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
        ),
        "expand/multi_model_derived": _q(
            dimensions=["orders.multi_dataset"],
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
        ),
        # --- cross-dataset _cm_ scope ---
        "cm/joined_measure": _q(
            to_many_handling="broadcast",
            dimensions=dim_status,
            metrics=[{"metric": "sum(customers.spend)"}],
        ),
        "cm/fragment_default_crossing": _q(
            to_many_handling="broadcast",
            dimensions=dim_status,
            metrics=[{"metric": "wscaled_sum(customers.spend)"}],
        ),
        "cm/outer_where_wrapper": _q(
            dimensions=dim_status,
            metrics=[{"metric": "sum(orders.eu_amount)", "alias": "eu"}],
            filters=["sum(orders.eu_amount) > 100"],
        ),
        # --- windowed _src scope ---
        "windowed/src_scope": _q(
            time_dimensions=[{
                "field": "orders.created_at", "granularity": "month",
                "date_range": ["2024-01-01", "2024-12-31"],
            }],
            metrics=[{"metric": "sum(orders.eu_amount)", "alias": "m"}],
        ),
        "windowed/date_range_filter": _q(
            time_dimensions=[{
                "field": "orders.created_at", "granularity": "month",
                "date_range": ["2024-01-01", "2024-12-31"],
            }],
            metrics=[{"metric": "sum(orders.amount)", "alias": "m"}],
        ),
    }


async def _generate_one(query: SlayerQuery, dialect: str):
    """Emitted SQL as a string, or a structured record of the raised error.

    The error record keeps the COMPLETE message, not just the type: a type name
    alone lets any *new* failure in the same case pass, which is exactly the
    blind spot this harness exists to close.
    """
    try:
        return await _engine_generate(
            query=query, dataset=_orders(), dialect=dialect, validate=False,
            extra_datasets=[_customers(), _regions()],
        )
    except Exception as exc:  # noqa: BLE001 — the exception itself is contract
        return record_raise(exc)


async def _generate_for(case_id: str, dialect: str):
    return await _generate_one(_cases()[case_id], dialect)


def _suite() -> GoldenSuite:
    return GoldenSuite(
        case_ids=sorted(_cases()), dialects=DIALECTS, allowed=ALLOWED_DELTAS,
    )


@pytest.fixture(scope="module")
def baseline() -> dict:
    return load_or_regenerate(
        path=GOLDEN_PATH, case_ids=sorted(_cases()), dialects=DIALECTS,
        render=_generate_for, allowed=ALLOWED_DELTAS,
    )


@pytest.mark.parametrize("case_id", sorted(_cases()))
@pytest.mark.parametrize("dialect", DIALECTS)
def test_emitted_sql_matches_golden(case_id: str, dialect: str, baseline) -> None:
    _suite().assert_matches(
        key=f"{case_id}::{dialect}",
        actual=asyncio.run(_generate_one(_cases()[case_id], dialect)),
        baseline=baseline,
    )


def test_baseline_covers_every_case_and_dialect(baseline) -> None:
    _suite().assert_covers_every_case(baseline)


def test_baseline_has_no_orphan_entries(baseline) -> None:
    _suite().assert_no_orphans(baseline)


def test_allowed_deltas_name_real_keys() -> None:
    _suite().assert_allowed_deltas_name_real_keys()


def test_allowed_deltas_carry_a_reason() -> None:
    _suite().assert_allowed_deltas_carry_a_reason()


class TestRegenerationGate:
    """D11 / deferred item 10 — ``SLAYER_UPDATE_GOLDEN`` must not be able to
    bless all 70 entries at once. Only listed keys may overwrite an approved
    value."""

    EXPECTED = {"a::postgres", "b::postgres", "c::postgres"}

    def test_unlisted_delta_is_not_written(self) -> None:
        merged = _merge_regenerated(
            existing={"a::postgres": "OLD", "b::postgres": "OLD"},
            fresh={"a::postgres": "NEW", "b::postgres": "NEW"},
            allowed={},
            expected=self.EXPECTED,
        )
        assert merged == {"a::postgres": "OLD", "b::postgres": "OLD"}, (
            "regeneration overwrote a golden value nobody approved"
        )

    def test_listed_delta_is_written(self) -> None:
        merged = _merge_regenerated(
            existing={"a::postgres": "OLD", "b::postgres": "OLD"},
            fresh={"a::postgres": "NEW", "b::postgres": "NEW"},
            allowed={"a::postgres": "because"},
            expected=self.EXPECTED,
        )
        assert merged["a::postgres"] == "NEW"
        assert merged["b::postgres"] == "OLD", (
            "an unlisted key rode along on a listed key's approval"
        )

    def test_new_case_is_added_without_approval(self) -> None:
        merged = _merge_regenerated(
            existing={"a::postgres": "OLD"},
            fresh={"a::postgres": "NEW", "c::postgres": "FRESH"},
            allowed={},
            expected=self.EXPECTED,
        )
        assert merged["c::postgres"] == "FRESH", (
            "a brand-new case has no prior approval to protect"
        )
        assert merged["a::postgres"] == "OLD"

    def test_removed_case_is_pruned(self) -> None:
        merged = _merge_regenerated(
            existing={"a::postgres": "OLD", "gone::postgres": "OLD"},
            fresh={"a::postgres": "OLD"},
            allowed={},
            expected=self.EXPECTED,
        )
        assert "gone::postgres" not in merged

    def test_manifest_key_outside_the_matrix_raises(self) -> None:
        with pytest.raises(AssertionError, match="not in the matrix"):
            _merge_regenerated(
                existing={"a::postgres": "OLD"},
                fresh={"a::postgres": "NEW"},
                allowed={"typo::postgres": "because"},
                expected=self.EXPECTED,
            )

    def test_first_generation_writes_everything(self) -> None:
        merged = _merge_regenerated(
            existing=None,
            fresh={"a::postgres": "NEW"},
            allowed={},
            expected=self.EXPECTED,
        )
        assert merged == {"a::postgres": "NEW"}


def test_error_entries_record_the_full_message(baseline) -> None:
    """Deferred item 11 — a bare exception TYPE lets any new failure in the
    same case pass. Every error entry must carry its message.

    The baseline currently records NO exceptions: the five ``_cm_`` fragment-join
    entries were fixed by the one-Mode-A-door work, and the last three (BigQuery
    dotted-alias corruption in the grain join-back) later. So this now
    guards the FORMAT rather than the existence of error entries — it is vacuous
    while the baseline is clean, and constrains the next entry that appears.
    """
    errors = {k: v for k, v in baseline.items() if isinstance(v, dict)}
    for key, value in sorted(errors.items()):
        assert value.get("error"), f"{key} has no exception type"
        assert value.get("message", "").strip(), (
            f"{key} records an exception type with no message — a different "
            f"failure of the same type would pass unnoticed"
        )


def test_record_raise_redacts_volatile_paths_only() -> None:
    """Recorded exception messages embed volatile absolute paths
    (tempdir, repo root, CI checkout) that would differ run-to-run. They are
    redacted to ``<PATH>``; a URL and compact SQL division must survive intact
    so the message still pins the FAILURE, not where the test ran."""
    msg = record_raise(
        ValueError(
            "open /tmp/pytest-1/db.sqlite under /workspace failed via "
            "https://x.io/a/b while evaluating a/b/c"
        ),
    )["message"]
    assert "/tmp/pytest-1/db.sqlite" not in msg, msg
    assert "/workspace" not in msg, msg  # single-segment path also redacted
    assert "<PATH>" in msg, msg
    assert "https://x.io/a/b" in msg, msg  # URL untouched
    assert "a/b/c" in msg, msg  # compact division untouched


def test_allowed_deltas_are_not_stale(baseline) -> None:
    """A manifest entry is only valid while its delta is still PENDING.

    Once regenerated, golden == actual and the entry has done its job. Leaving
    it behind would silently pre-authorise the *next* change to the same key —
    the wholesale-blessing hole D11 exists to close. So a blessed entry is a
    failure until it is deleted, which is what keeps every committed state's
    manifest empty.
    """
    stale = []
    for key in sorted(ALLOWED_DELTAS):
        case_id, _, dialect = key.partition("::")
        if case_id not in _cases() or dialect not in DIALECTS:
            continue
        actual = asyncio.run(_generate_one(_cases()[case_id], dialect))
        if key in baseline and actual == baseline[key]:
            stale.append(key)
    assert not stale, (
        f"these ALLOWED_DELTAS entries have already been blessed — the golden "
        f"file now matches. Delete them: {stale}"
    )
