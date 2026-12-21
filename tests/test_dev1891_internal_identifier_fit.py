"""Fit over-limit INTERNAL identifiers at emission.

The prior projection-alias pass fits only the plan-derived projection aliases;
internal CTE column aliases (canonical aggregate names, over the forced FIT_LIMIT in ``NESTED_LONG`` below)
reach Postgres unfitted and are silently truncated at 63 bytes — two aliases
sharing their first 63 bytes collapse. The emission pass must scan the
assembled SQL for over-limit quoted identifiers (literals/comments masked),
fit each through the pure ``fit_identifier``, exempt user-authored
identifiers, and fail closed on anything unaccounted.
"""

from __future__ import annotations

import json
import os
import tempfile
from typing import TypeVar

import pytest
import sqlglot
from sqlglot import exp

import slayer.sql._identifier_fit as fitmod
import slayer.sql.dialects as dialects_registry
from slayer.core.enums import DataType
from slayer.core.errors import IdentifierCollisionError
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.query import DatasetExtension, DatasetMetric, QueryDimension, QueryMetric, SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql._identifier_fit import SqlLexis, fit_identifier, substitute_quoted
from slayer.sql.dialects import get_dialect
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.naming import encode_alias
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev1739_fixtures import _seed_duckdb, _seed_sqlite, dev1739_datasets, gen
from tests._engine_helpers import build_exec_engine
from tests._name_encoding import encoded_sql
from tests._dev1824_fixtures import BAND35, dev1824_datasets, q
from tests.test_dev1824_golden_sql import GOLDEN_PATH, _cases

# Dev-1891 machinery — absent until the implementation lands (collapse to plain
# imports then); guarded so the file collects and tests fail via _need instead.
try:
    from slayer.core.errors import IdentifierLengthError  # pyright: ignore[reportAttributeAccessIssue]
except ImportError:
    IdentifierLengthError = None
try:
    from slayer.sql._identifier_fit import find_overlimit_quoted  # pyright: ignore[reportAttributeAccessIssue]
except ImportError:
    find_overlimit_quoted = None
try:
    from slayer.sql._identifier_fit import overlimit_tokens  # pyright: ignore[reportAttributeAccessIssue]
except ImportError:
    overlimit_tokens = None

_T = TypeVar("_T")


def _need(feature: _T | None) -> _T:
    assert feature is not None, "dev-1891 identifier-fitting machinery not implemented yet"
    return feature


PG_LIMIT = 63
DS = "test"

# A single over-limit SLayer-shaped alias for the string-level unit tests.
LONG = "amount_sum_partition_by_" + "verbose_user_column_" * 3 + "region_city"  # 95 bytes
FIT_LONG = fit_identifier(name=LONG, limit=PG_LIMIT)

# Two over-limit names sharing head and tail within the 63-byte fit budget, so a
# forced-constant digest makes them fit to one identical form.
_TWIN_HEAD = "shared_head_" + "h" * 28
_TWIN_TAIL = "t" * 28 + "_shared_tail"
TWIN_A = f"{_TWIN_HEAD}_111_{_TWIN_TAIL}"
TWIN_B = f"{_TWIN_HEAD}_222_{_TWIN_TAIL}"

# Over-limit user-authored physical identifiers for the exemption tests.
PHYS_COL = "physical_metric_column_" + "x" * 56  # 79 bytes
PHYS_TBL = "physical_table_" + "y" * 60          # 75 bytes
LONG_COL_NAME = "user_metric_" + "z" * 60        # 72 bytes, a user COLUMN NAME

# The 63-byte-prefix collision pair: internal producer aliases of the two banded
# computed dimensions below; identical up to FORCED_LIMIT bytes.
CANON_REGION = "amount_sum_partition_by_region"
CANON_CITY = "amount_sum_partition_by_city"
FORCED_LIMIT = 24
# Every derived name folds at 48 characters, so the repro's internal aliases exceed only forced limits: both exceed
# FIT_LIMIT; after BigQuery's mangling, only the ``orders.``-prefixed one exceeds BQ_LIMIT.
FIT_LIMIT = 40
BQ_LIMIT = 50
RBAND = "CASE WHEN sum(orders.amount, partition_by=orders.region) > 55 THEN 1 ELSE 0 END"
COLLIDE_QUERY = q(
    dimensions=[
        "orders.region",
        {"field": RBAND, "alias": "rband"},
        {"field": BAND35, "alias": "cband"},
    ],
    metrics=[QueryMetric(metric="sum(orders.amount)", alias="s")],
)

_GOLDEN_CASES = _cases()
NESTED = _GOLDEN_CASES["lift/nested_attach"]
# The repro: one bare (``b2``'s, 261 bytes) and one ``orders.``-prefixed (the unaliased, ordered window
# metric's, 332 bytes) over-limit alias.
_WINDOW = "sum(orders.amount, partition_by=[band, b2])"
_WIDE_B2 = (
    "sum(orders.amount, partition_by=[band, orders.region, orders.customer_id, orders.channel, orders.status, "
    "orders.ordered_at, orders.city, orders.id, orders.customers.tier, orders.customers.spend, "
    "orders.customers.signup_at, orders.customers.region_id, orders.customers.regions.name, "
    "orders.customers.regions.id, orders.customers.id, orders.amount, orders.ok_amount])"
)
NESTED_LONG = SlayerQuery.model_validate({
    **NESTED.model_dump(mode="json", exclude_none=True),
    "dimensions": [{"field": BAND35, "alias": "band"}, {"field": _WIDE_B2, "alias": "b2"}],
    "metrics": [*(m.model_dump(mode="json", exclude_none=True) for m in NESTED.metrics or []), {"metric": _WINDOW}],
    "order": [{"field": _WINDOW}],
})
WINDOW_PARTITION = _GOLDEN_CASES["lift/window_partition"]


def _nbytes(s: str) -> int:
    return len(s.encode("utf-8"))


def _identifiers(sql: str, dialect: str) -> list[str]:
    tree = sqlglot.parse_one(sql, dialect=dialect)
    return [n.this for n in tree.find_all(exp.Identifier) if isinstance(n.this, str)]


def _golden(key: str) -> str:
    return json.loads(GOLDEN_PATH.read_text())[key]


async def _canonical_internal_aliases() -> list[str]:
    """The repro's over-limit internal QUOTED aliases, read off the unbounded
    SQLite emission (canonical naming is dialect-independent). Excludes the bare
    CTE names — those are fitted at mint and out of dev-1891's scope."""
    sql = await gen(NESTED_LONG, dialect="sqlite")
    tree = sqlglot.parse_one(sql, dialect="sqlite")
    names = sorted({
        n.this for n in tree.find_all(exp.Identifier)
        if n.quoted and isinstance(n.this, str) and _nbytes(n.this) > FIT_LIMIT
    })
    assert len(names) == 2, names  # the bare and the ``orders.``-prefixed alias
    return names


async def _dry_run(datasets: list[SlayerDataset], query, *, dialect: str = "postgres"):
    with tempfile.TemporaryDirectory() as d:
        storage = YAMLStorage(base_dir=d)
        await storage.save_datasource(DatasourceConfig(name=DS, type=dialect))
        for m in datasets:
            await storage.save_dataset(m, _validate=False)
        resp = await SlayerQueryEngine(storage=storage).execute(query, dry_run=True)
        assert resp.sql is not None
        return resp


async def _dry_sql(datasets: list[SlayerDataset], query, *, dialect: str = "postgres") -> str:
    resp = await _dry_run(datasets, query, dialect=dialect)
    assert resp.sql is not None
    return resp.sql


def _pg_rewrite(sql: str, **kw) -> str:
    return get_dialect("postgres").rewrite_emitted_sql(sql, **kw)


def _force_limit(monkeypatch: pytest.MonkeyPatch, name: str, limit: int) -> SqlDialect:
    patched = get_dialect(name).model_copy(update={"max_identifier_bytes": limit})
    monkeypatch.setitem(dialects_registry._BY_SQLGLOT_NAME, name, patched)
    for alias in patched.ds_type_aliases:
        monkeypatch.setitem(dialects_registry._BY_DS_TYPE, alias, patched)
    return patched


# The premise: the repro aliases really are over the limits, and the collision
# pair really shares its first FORCED_LIMIT bytes.


class TestPremise:
    async def test_nested_attach_aliases_exceed_every_bounded_tier1_limit(self) -> None:
        names = await _canonical_internal_aliases()
        prefixed = [n for n in names if n.startswith("orders.")]
        bare = [n for n in names if not n.startswith("orders.")]
        assert len(prefixed) == 1, names
        assert len(bare) == 1, names
        assert all(_nbytes(n) > FIT_LIMIT for n in names)              # forced postgres / duckdb / tsql
        assert _nbytes(encode_alias(prefixed[0])) > BQ_LIMIT           # forced bigquery, post-mangle
        assert _nbytes(encode_alias(bare[0])) <= BQ_LIMIT              # forced bigquery, under budget

    def test_collision_pair_shares_its_first_limit_bytes(self) -> None:
        assert _nbytes(CANON_REGION) > FORCED_LIMIT
        assert _nbytes(CANON_CITY) > FORCED_LIMIT
        assert CANON_REGION.encode()[:FORCED_LIMIT] == CANON_CITY.encode()[:FORCED_LIMIT]


# Repro: nested_attach on bounded dialects (delta spec requirement 1, scenario 1).


class TestNestedAttachEmission:
    @pytest.mark.parametrize("dialect", ["postgres", "duckdb"])
    async def test_no_over_limit_identifier(self, dialect: str, monkeypatch: pytest.MonkeyPatch) -> None:
        _force_limit(monkeypatch, dialect, FIT_LIMIT)
        sql = await gen(NESTED_LONG, dialect=dialect)
        over = [n for n in _identifiers(sql, dialect) if _nbytes(n) > FIT_LIMIT]
        assert not over, f"{over}\n{sql}"

    @pytest.mark.parametrize("dialect", ["postgres", "duckdb"])
    async def test_fitted_alias_at_definition_and_every_reference(
        self, dialect: str, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        limit = FIT_LIMIT
        names = [n for n in await _canonical_internal_aliases() if _nbytes(n) > limit]
        d = _force_limit(monkeypatch, dialect, limit)
        assert names, "no alias exceeds this dialect's limit; test is vacuous"
        sql = await gen(NESTED_LONG, dialect=dialect)
        for name in names:
            assert name not in sql
            fitted = d.quote_identifier(fit_identifier(name=name, limit=limit))
            assert sql.count(fitted) >= 2, f"{fitted} not at definition+reference\n{sql}"

    async def test_repro_still_parses(self) -> None:
        sql = await gen(NESTED_LONG, dialect="postgres")
        assert len(sqlglot.parse(sql, dialect="postgres")) == 1

    async def test_query_backed_model_backing_sql_stays_fit_eligible(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """SLayer-generated backing SQL is not a user surface: over-limit
        aliases inside an expanded query-backed dataset are fitted, not exempted."""
        names = await _canonical_internal_aliases()
        _force_limit(monkeypatch, "postgres", FIT_LIMIT)
        qb = SlayerDataset(name="qb", source_queries=[NESTED_LONG], data_source=DS)
        query = SlayerQuery(
            population="qb",
            dimensions=[QueryDimension(field="qb.band")],
            metrics=[QueryMetric(metric="sum(qb.s)", alias="t")],
        )
        sql = await _dry_sql([*dev1824_datasets(), qb], query)
        over = [n for n in _identifiers(sql, "postgres") if _nbytes(n) > FIT_LIMIT]
        assert not over, f"{over}\n{sql}"
        for name in names:
            assert name not in sql
            assert fit_identifier(name=name, limit=FIT_LIMIT) in sql


# No churn (requirement 1, scenarios 2+3): under-limit queries byte-identical,
# unbounded dialects untouched — pinned against the blessed goldens.


class TestNoChurn:
    @pytest.mark.parametrize("dialect", ["postgres", "sqlite", "duckdb", "tsql", "bigquery"])
    async def test_under_limit_query_byte_identical(self, dialect: str) -> None:
        sql = await gen(WINDOW_PARTITION, dialect=dialect)
        assert sql == _golden(f"lift/window_partition::{dialect}")

    async def test_unbounded_sqlite_keeps_over_limit_aliases_byte_identical(self) -> None:
        sql = await gen(NESTED, dialect="sqlite")
        assert sql == _golden("lift/nested_attach::sqlite")

    async def test_unbounded_clickhouse_keeps_canonical_aliases(self) -> None:
        names = await _canonical_internal_aliases()
        sql = await gen(NESTED_LONG, dialect="clickhouse")
        for name in names:
            assert name in sql


# Distinct names stay distinct (requirement 2, scenario 1): forced low limit on
# an executing backend; the pair collides under plain truncation.


class TestForcedLimitExecution:
    @pytest.fixture(params=["sqlite", "duckdb"])
    def exec_dialect(self, request) -> str:
        if request.param == "duckdb":
            pytest.importorskip("duckdb")
        return request.param

    @staticmethod
    def _grouped(resp) -> dict:
        return {
            (r["orders.region"], r["rband"], r["cband"]): r["s"]
            for r in resp.data
        }

    async def test_prefix_colliding_aliases_fit_distinct_and_results_match(
        self, exec_dialect: str, tmp_path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        db_path = str(tmp_path / f"data.{exec_dialect}")
        (_seed_sqlite if exec_dialect == "sqlite" else _seed_duckdb)(db_path)

        engine_free = await build_exec_engine(db_path, dialect=exec_dialect, datasets=dev1739_datasets())
        sql_free = (await engine_free.execute(COLLIDE_QUERY, dry_run=True)).sql
        assert sql_free is not None
        quote = get_dialect(exec_dialect).quote_identifier
        assert quote(CANON_REGION) in sql_free, sql_free  # fixture still mints the pair
        assert quote(CANON_CITY) in sql_free, sql_free
        rows_free = self._grouped(await engine_free.execute(COLLIDE_QUERY))
        assert len(rows_free) == 4

        _force_limit(monkeypatch, exec_dialect, FORCED_LIMIT)
        engine_fit = await build_exec_engine(db_path, dialect=exec_dialect, datasets=dev1739_datasets())
        sql_fit = (await engine_fit.execute(COLLIDE_QUERY, dry_run=True)).sql
        assert sql_fit is not None
        for canon in (CANON_REGION, CANON_CITY):
            assert quote(canon) not in sql_fit, sql_fit
        fit_region = fit_identifier(name=CANON_REGION, limit=FORCED_LIMIT)
        fit_city = fit_identifier(name=CANON_CITY, limit=FORCED_LIMIT)
        assert fit_region != fit_city
        assert fit_region.encode()[:FORCED_LIMIT] != fit_city.encode()[:FORCED_LIMIT]
        assert quote(fit_region) in sql_fit, sql_fit
        assert quote(fit_city) in sql_fit, sql_fit
        over = [n for n in _identifiers(sql_fit, exec_dialect) if _nbytes(n) > FORCED_LIMIT]
        assert not over, f"{over}\n{sql_fit}"

        assert self._grouped(await engine_fit.execute(COLLIDE_QUERY)) == rows_free


# User-authored identifiers pass through byte-identical (requirement 3), one
# test per extraction surface. Generation succeeding at all also pins that the
# backstop treats these tokens as exempt.


class TestUserSurfacesExempt:
    @staticmethod
    def _orders(**kw) -> SlayerDataset:
        cols = [
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            *kw.pop("extra_columns", []),
        ]
        return SlayerDataset(
            name=kw.pop("name", "orders"), data_source=DS,
            source=kw.pop("sql_table", "orders"), fields=cols, primary_key=['id'], **kw,
        )

    @staticmethod
    def _query(metric: str) -> SlayerQuery:
        return SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.region")],
            metrics=[QueryMetric(metric=metric, alias="w")],
        )

    async def test_column_sql_survives(self) -> None:
        model = self._orders(extra_columns=[
            DatasetField(name="wide", expression=f'"{PHYS_COL}"', datatype=DataType.FLOAT),
        ])
        sql = await _dry_sql([model], self._query("sum(orders.wide)"))
        assert f'"{PHYS_COL}"' in sql

    async def test_column_filter_survives(self) -> None:
        model = self._orders(extra_columns=[
            DatasetField(name="okwide", expression="amount", filter=f'"{PHYS_COL}" > 0', datatype=DataType.FLOAT),
        ])
        sql = await _dry_sql([model], self._query("sum(orders.okwide)"))
        assert f'"{PHYS_COL}"' in sql

    async def test_model_filters_survive(self) -> None:
        model = self._orders(filters=[f'"{PHYS_COL}" IS NOT NULL'])
        sql = await _dry_sql([model], self._query("sum(orders.amount)"))
        assert f'"{PHYS_COL}"' in sql

    async def test_sql_table_survives(self) -> None:
        model = self._orders(name="wtab", sql_table=PHYS_TBL)
        query = SlayerQuery(
            population="wtab",
            dimensions=[QueryDimension(field="wtab.region")],
            metrics=[QueryMetric(metric="sum(wtab.amount)", alias="s")],
        )
        sql = await _dry_sql([model], query)
        assert PHYS_TBL in sql

    async def test_extension_measure_survives(self) -> None:
        model = self._orders(extra_columns=[
            DatasetField(name="wide", expression=f'"{PHYS_COL}"', datatype=DataType.FLOAT),
        ])
        ext = DatasetExtension(
            dataset="orders",
            metrics=[DatasetMetric(name="extwide", expression="sum(wide)")],
        )
        query = SlayerQuery(
            population="orders",
            extensions=[ext],
            dimensions=[QueryDimension(field="orders.region")],
            metrics=[QueryMetric(metric="orders.extwide", alias="w")],
        )
        sql = await _dry_sql([model], query)
        assert f'"{PHYS_COL}"' in sql

    async def test_non_root_named_stage_model_survives(self) -> None:
        wide_src = self._orders(name="wide_src", extra_columns=[
            DatasetField(name="wide", expression=f'"{PHYS_COL}"', datatype=DataType.FLOAT),
        ])
        inner = SlayerQuery(
            name="s1", population="wide_src",
            dimensions=[QueryDimension(field="wide_src.region")],
            metrics=[QueryMetric(metric="sum(wide_src.wide)", alias="w")],
        )
        outer = SlayerQuery(
            population="s1",
            dimensions=[QueryDimension(field="s1.region")],
            metrics=[QueryMetric(metric="sum(s1.w)", alias="tw")],
        )
        sql = await _dry_sql([wide_src], [inner, outer])
        assert f'"{PHYS_COL}"' in sql

    async def test_model_sql_survives(self) -> None:
        model = SlayerDataset(
            name="sqlm", data_source=DS,
            source=f'SELECT id, region, amount, "{PHYS_COL}" AS wide FROM base_orders',
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="region", datatype=DataType.STRING),
                DatasetField(name="amount", datatype=DataType.FLOAT),
                DatasetField(name="wide", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
        query = SlayerQuery(
            population="sqlm",
            dimensions=[QueryDimension(field="sqlm.region")],
            metrics=[QueryMetric(metric="sum(sqlm.wide)", alias="w")],
        )
        sql = await _dry_sql([model], query)
        assert f'"{PHYS_COL}"' in sql

    async def test_inline_model_survives(self) -> None:
        stored = self._orders(name="inline_orders", extra_columns=[
            DatasetField(name="wide", expression=f'"{PHYS_COL}"', datatype=DataType.FLOAT),
        ])
        query = SlayerQuery(
            population="inline_orders",
            dimensions=[QueryDimension(field="inline_orders.region")],
            metrics=[QueryMetric(metric="sum(inline_orders.wide)", alias="w")],
        )
        sql = await _dry_sql([stored], query)
        assert f'"{PHYS_COL}"' in sql

    async def test_referenced_model_column_survives(self) -> None:
        dims = SlayerDataset(
            name="dims", data_source=DS, source="dims",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="wide", expression=f'"{PHYS_COL}"', datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
        host = self._orders(
            extra_columns=[DatasetField(name="dim_id", datatype=DataType.INTEGER)],
            relationships=[DatasetRelationship(to="dims", from_columns=["dim_id"], to_columns=["id"])],
        )
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.region")],
            metrics=[QueryMetric(metric="sum(dims.wide)", alias="w")],
        )
        sql = await _dry_sql([host, dims], query)
        assert f'"{PHYS_COL}"' in sql

    async def test_column_name_is_exempt_but_its_projection_alias_is_fitted(self) -> None:
        """The bare user column NAME passes through; the SLayer-minted dotted
        alias built FROM it is a different spelling and stays fitted."""
        model = self._orders(extra_columns=[
            DatasetField(name=LONG_COL_NAME, datatype=DataType.FLOAT),
        ])
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field=f"orders.{LONG_COL_NAME}")],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="s")],
        )
        sql = await _dry_sql([model], query)
        assert LONG_COL_NAME in sql
        assert f'"orders.{LONG_COL_NAME}"' not in sql


# The emission scan itself, unit-level on the base rewrite hook.


class TestEmissionScan:
    def test_scan_fits_definition_and_references_without_an_alias_map(self) -> None:
        sql = f'SELECT t.x AS "{LONG}", t.y AS "short"\nFROM t\nGROUP BY\n  "{LONG}"'
        out = _pg_rewrite(sql)
        assert LONG not in out
        assert out.count(f'"{FIT_LONG}"') == 2, out
        assert '"short"' in out

    def test_under_limit_sql_is_byte_identical(self) -> None:
        sql = 'SELECT a AS "x", b AS "y" FROM t'
        assert _pg_rewrite(sql) == sql

    def test_unbounded_dialect_is_identity(self) -> None:
        sql = f'SELECT t.x AS "{LONG}" FROM t'
        assert get_dialect("sqlite").rewrite_emitted_sql(sql) == sql

    def test_exempt_name_passes_through(self) -> None:
        sql = f'SELECT t.x AS "{LONG}" FROM t GROUP BY "{LONG}"'
        assert _pg_rewrite(sql, exempt=frozenset({LONG})) == sql

    def test_exempt_wins_over_the_alias_map_on_a_spelling_tie(self) -> None:
        sql = f'SELECT t.x AS "{LONG}" FROM t'
        assert _pg_rewrite(sql, aliases=[LONG], exempt=frozenset({LONG})) == sql

    def test_byte_budget_counts_utf8_bytes(self) -> None:
        name = "ü" * 40  # 40 chars, 80 bytes
        fitted = fit_identifier(name=name, limit=PG_LIMIT)
        out = _pg_rewrite(f'SELECT t.x AS "{name}" FROM t GROUP BY "{name}"')
        assert name not in out
        assert out.count(f'"{fitted}"') == 2
        assert _nbytes(fitted) <= PG_LIMIT

    def test_candidate_containing_the_quote_char_is_skipped(self) -> None:
        tricky = 'evil""name_' + "e" * 60  # user text, not a SLayer-minted name
        sql = f'SELECT t.x AS "{tricky}" FROM t'
        assert _pg_rewrite(sql) == sql

    def test_forced_digest_collision_raises_naming_both_parties(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(fitmod, "_digest", lambda name: "deadbeef")
        sql = f'SELECT a AS "{TWIN_A}", b AS "{TWIN_B}" FROM t'
        with pytest.raises(IdentifierCollisionError) as exc:
            _pg_rewrite(sql)
        assert TWIN_A in str(exc.value)
        assert TWIN_B in str(exc.value)

    def test_fitted_form_colliding_with_an_existing_token_raises(self) -> None:
        sql = f'SELECT a AS "{LONG}", b AS "{FIT_LONG}" FROM t'
        with pytest.raises(IdentifierCollisionError) as exc:
            _pg_rewrite(sql)
        assert LONG in str(exc.value)
        assert FIT_LONG in str(exc.value)

    def test_identical_short_names_in_independent_scopes_pass(self) -> None:
        sql = (
            'WITH c1 AS (SELECT 1 AS "city"), c2 AS (SELECT 2 AS "city")\n'
            'SELECT c1."city", c2."city" FROM c1, c2'
        )
        assert _pg_rewrite(sql) == sql


# Fitting never rewrites literals or comments (requirement 4) — masking shared
# by the scan and by substitute_quoted (also hardening the projection-alias pass).


class TestMasking:
    def test_scan_leaves_string_literals(self) -> None:
        literal = f'\'ref: "{LONG}" inside\''
        sql = f'SELECT t.x AS "{LONG}", {literal} AS note FROM t'
        out = _pg_rewrite(sql)
        assert literal in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_scan_leaves_literals_with_doubled_quotes(self) -> None:
        literal = f'\'it\'\'s "{LONG}" quoted\''
        sql = f'SELECT t.x AS "{LONG}" FROM t WHERE note = {literal}'
        out = _pg_rewrite(sql)
        assert literal in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_scan_leaves_line_and_block_comments(self) -> None:
        sql = f'SELECT t.x AS "{LONG}" -- see "{LONG}"\nFROM t /* also "{LONG}" */'
        out = _pg_rewrite(sql)
        assert f'-- see "{LONG}"' in out
        assert f'/* also "{LONG}" */' in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_scan_leaves_dollar_quoted_bodies(self) -> None:
        body = f'$$ref "{LONG}"$$'
        sql = f'SELECT t.x AS "{LONG}", {body} AS doc FROM t'
        out = _pg_rewrite(sql)
        assert body in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_scan_leaves_escape_string_with_escaped_quote(self) -> None:
        """A backslash-escaped quote in an ``E'...'`` literal must not end the
        literal early and expose the trailing identifier to fitting."""
        literal = f"E'left \\' ref \"{LONG}\" right'"
        sql = f'SELECT t.x AS "{LONG}", {literal} AS note FROM t'
        out = _pg_rewrite(sql)
        assert literal in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_scan_leaves_tagged_dollar_quoted_bodies(self) -> None:
        body = f'$tag$ref "{LONG}"$tag$'
        sql = f'SELECT t.x AS "{LONG}", {body} AS doc FROM t'
        out = _pg_rewrite(sql)
        assert body in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_scan_leaves_nested_block_comments(self) -> None:
        comment = f'/* outer /* inner "{LONG}" */ still "{LONG}" */'
        sql = f'SELECT t.x AS "{LONG}" FROM t {comment}'
        out = _pg_rewrite(sql)
        assert comment in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_scan_leaves_multibyte_literal_content(self) -> None:
        """Masking is code-point aligned: a multibyte char inside a literal keeps
        offsets valid, so the literal survives and only the outside alias is fitted."""
        literal = f'\'café "{LONG}" note\''
        sql = f'SELECT t.x AS "{LONG}", {literal} AS n FROM t'
        out = _pg_rewrite(sql)
        assert literal in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_dollar_quote_requires_a_boundary_before_the_opener(self) -> None:
        """On a dollar-quoting dialect, a ``$`` right after an identifier char does
        not open a dollar-quote (body stays visible); at a boundary it does (masked)."""
        dq = SqlLexis(dollar_quotes=True)
        assert "body" in fitmod._mask_sql("a$$body$$", lexis=dq)
        assert "body" in fitmod._mask_sql("a$tag$body$tag$", lexis=dq)
        assert "body" not in fitmod._mask_sql(" $$body$$", lexis=dq)
        assert "body" not in fitmod._mask_sql(" $tag$body$tag$", lexis=dq)

    def test_mask_sql_ordinary_string_honours_backslash_escapes_when_flagged(self) -> None:
        """Ordinary ``'...'`` masking closes at ``\\'`` only with escapes OFF
        (Postgres); ON (MySQL) the escaped quote stays inside the masked body."""
        assert "tail" in fitmod._mask_sql("'a\\' tail'")
        assert "tail" not in fitmod._mask_sql("'a\\' tail'", lexis=SqlLexis(backslash_escapes=True))

    def test_scan_leaves_backslash_escaped_ordinary_string_on_mysql(self) -> None:
        """MySQL ordinary strings honour backslash escapes, so ``'..\\'..'`` masks
        its whole body — the trailing identifier must not be exposed to fitting."""
        d = get_dialect("mysql")
        assert d.backslash_escapes_strings
        assert d.max_identifier_bytes is not None
        quote = d.quote_identifier
        literal = f"'left \\' ref {quote(LONG)} right'"
        sql = f"SELECT t.x AS {quote(LONG)}, {literal} AS note FROM t"
        out = d.rewrite_emitted_sql(sql)
        assert literal in out
        assert out.count(quote(d.fit_alias(LONG))) == 1

    def test_substitute_quoted_leaves_literals(self) -> None:
        quote = get_dialect("postgres").quote_identifier
        literal = f'\'ref: "{LONG}"\''
        sql = f'SELECT {literal} AS lit, t.x AS "{LONG}" FROM t'
        out = substitute_quoted(sql, {LONG: FIT_LONG}, quote=quote)
        assert literal in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_substitute_quoted_leaves_comments(self) -> None:
        quote = get_dialect("postgres").quote_identifier
        sql = f'SELECT t.x AS "{LONG}" FROM t -- "{LONG}"'
        out = substitute_quoted(sql, {LONG: FIT_LONG}, quote=quote)
        assert out.endswith(f'-- "{LONG}"')
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_substitute_quoted_leaves_escaped_quote_identifier(self) -> None:
        """A whole-span rewrite must not clip the suffix of a ``"a""b"`` identifier
        that happens to end in a fitting target's spelling."""
        quote = get_dialect("postgres").quote_identifier
        sql = f'SELECT x AS "prefix""{LONG}", y AS "{LONG}" FROM t'
        out = substitute_quoted(sql, {LONG: FIT_LONG}, quote=quote)
        assert f'"prefix""{LONG}"' in out
        assert out.count(f'"{FIT_LONG}"') == 1

    def test_substitute_quoted_leaves_escape_string(self) -> None:
        """The shared mask keeps ``substitute_quoted`` off ``E'...'`` bodies whose
        escaped quote would otherwise expose a mapped identifier."""
        quote = get_dialect("postgres").quote_identifier
        literal = f"E'left \\' \"{LONG}\"'"
        sql = f'SELECT {literal} AS lit, t.x AS "{LONG}" FROM t'
        out = substitute_quoted(sql, {LONG: FIT_LONG}, quote=quote)
        assert literal in out
        assert out.count(f'"{FIT_LONG}"') == 1

    @pytest.mark.parametrize("weird", ["a'b", "a--b", "a/*b", "a$tag$b", 'a""b'])
    def test_delimiter_inside_a_quoted_identifier_does_not_corrupt_masking(
        self, weird: str,
    ) -> None:
        """A string/comment delimiter inside a quoted identifier is opaque: it must
        not hijack masking and corrupt fitting of a following over-limit alias."""
        ident = f'"{weird}"'
        sql = f'SELECT x AS {ident}, y AS "{LONG}" FROM t GROUP BY "{LONG}"'
        out = _pg_rewrite(sql)
        assert ident in out                     # the odd identifier survives verbatim
        assert out.count(f'"{FIT_LONG}"') == 2  # the over-limit alias still fits
        assert LONG not in out


# Masking is dialect-aware: comment nesting, dollar-quoting and
# ordinary-string backslash escapes are gated by sqlglot's tokenizer, so the masker
# never over-masks live SQL on a dialect whose grammar differs from Postgres.


class TestMaskingLexis:
    @pytest.mark.parametrize(
        "dialect,nested,backslash,dollar",
        [
            ("postgres", True, False, True),
            ("mysql", False, True, False),
            ("tsql", True, False, False),
            ("duckdb", True, False, True),
            ("bigquery", False, True, False),
            ("sqlite", False, False, False),
            ("clickhouse", True, True, True),
            ("snowflake", False, True, True),
        ],
    )
    def test_lexis_derived_from_sqlglot(
        self, dialect: str, nested: bool, backslash: bool, dollar: bool,
    ) -> None:
        lexis = get_dialect(dialect).identifier_masking_lexis
        assert lexis.nested_comments == nested
        assert lexis.backslash_escapes == backslash
        assert lexis.dollar_quotes == dollar

    @pytest.mark.parametrize("dialect", ["postgres", "mysql", "tsql", "bigquery"])
    def test_lexis_identifier_quote_matches_emitter_anchor(self, dialect: str) -> None:
        d = get_dialect(dialect)
        assert d.identifier_masking_lexis.identifier_quote == d._identifier_quote_anchors()

    def test_non_nesting_dialect_closes_block_comment_at_first_terminator(self) -> None:
        """MySQL (no nesting) exposes text after the first ``*/``; a nesting dialect
        masks through to the outer close — universal nesting would fail open."""
        mysql = get_dialect("mysql").identifier_masking_lexis
        assert not mysql.nested_comments
        assert "live" in fitmod._mask_sql("/* a /* b */ live */", lexis=mysql)
        assert "live" not in fitmod._mask_sql(
            "/* a /* b */ live */", lexis=SqlLexis(nested_comments=True)
        )

    def test_dialect_without_dollar_quotes_leaves_them_as_live_sql(self) -> None:
        """MySQL has no dollar-quoting, so ``$tag$...$tag$`` stays live SQL rather
        than a masked literal (universal masking would hide identifiers inside)."""
        mysql = get_dialect("mysql").identifier_masking_lexis
        assert not mysql.dollar_quotes
        assert "body" in fitmod._mask_sql(" $tag$body$tag$", lexis=mysql)
        assert "body" not in fitmod._mask_sql(
            " $tag$body$tag$", lexis=SqlLexis(dollar_quotes=True)
        )


# The shared scan/extraction helpers (tasks 2.1).


class TestScanHelpers:
    def test_find_overlimit_quoted_masks_literals_and_comments(self) -> None:
        find = _need(find_overlimit_quoted)
        sql = (
            f'SELECT t.x AS "{LONG}", \'lit "{LONG}"\' AS note, t.y AS "short"\n'
            f'FROM t -- comment "{LONG}"'
        )
        found = set(find(sql, limit=PG_LIMIT, quote_open='"', quote_close='"'))
        assert found == {LONG}

    def test_find_overlimit_quoted_skips_quote_bearing_candidates(self) -> None:
        find = _need(find_overlimit_quoted)
        tricky = 'evil""name_' + "e" * 60
        sql = f'SELECT t.x AS "{tricky}" FROM t'
        assert set(find(sql, limit=PG_LIMIT, quote_open='"', quote_close='"')) == set()

    def test_find_overlimit_quoted_measures_bytes(self) -> None:
        find = _need(find_overlimit_quoted)
        name = "ü" * 40  # under 63 chars, over 63 bytes
        sql = f'SELECT t.x AS "{name}" FROM t'
        assert set(find(sql, limit=PG_LIMIT, quote_open='"', quote_close='"')) == {name}

    def test_find_overlimit_quoted_bracket_anchors(self) -> None:
        find = _need(find_overlimit_quoted)
        sql = f'SELECT t.x AS [{LONG}] FROM t'
        assert set(find(sql, limit=PG_LIMIT, quote_open="[", quote_close="]")) == {LONG}

    def test_overlimit_tokens_extracts_bare_and_quoted(self) -> None:
        tokens = _need(overlimit_tokens)
        text = f'SELECT "{LONG}" AS a, {PHYS_TBL}.amount AS b, short FROM {PHYS_TBL}'
        assert set(tokens(text, limit=PG_LIMIT)) == {LONG, PHYS_TBL}

    def test_overlimit_tokens_measures_bytes(self) -> None:
        tokens = _need(overlimit_tokens)
        name = "ü" * 40
        assert set(tokens(f"SELECT {name} FROM t", limit=PG_LIMIT)) == {name}

    def test_overlimit_tokens_ignores_long_numeric_literals(self) -> None:
        """A long number is not an unquoted identifier, so the backstop must not
        flag it; a digit-leading quoted identifier still counts."""
        tokens = _need(overlimit_tokens)
        assert set(tokens(f"SELECT amount > {'9' * 80} FROM t", limit=PG_LIMIT)) == set()
        quoted = "1" + "z" * 70
        assert set(tokens(f'SELECT "{quoted}" FROM t', limit=PG_LIMIT)) == {quoted}


# Surviving over-limit identifiers fail closed (requirement 5): the backstop is
# independent of the rewrite hook and of any test-harness env flag. The exempt
# counterpart (survivors that must NOT be rejected) is TestUserSurfacesExempt.


class TestBackstop:
    @pytest.mark.parametrize("scopes_env", [True, False])
    async def test_unfitted_survivor_is_rejected(
        self, scopes_env: bool, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        if scopes_env:
            monkeypatch.setenv("SLAYER_VALIDATE_SCOPES", "1")
        else:
            monkeypatch.delenv("SLAYER_VALIDATE_SCOPES", raising=False)
            assert os.environ.get("SLAYER_VALIDATE_SCOPES") is None
        error = _need(IdentifierLengthError)
        _force_limit(monkeypatch, "postgres", FIT_LIMIT)
        monkeypatch.setattr(SqlDialect, "fit_emitted", lambda self, text, **kw: text)
        with pytest.raises(error) as exc:
            await gen(NESTED, dialect="postgres")
        assert str(FIT_LIMIT) in str(exc.value)
        assert "amount_sum_partition_by" in str(exc.value)

    def test_bracket_array_syntax_is_not_flagged_on_a_non_bracket_dialect(self) -> None:
        """``[…]`` is array syntax on Postgres, not an identifier: a long array
        literal must not trip the backstop. The scan uses only the dialect's own
        identifier quote style, so ``[…]`` is inert here (unlike T-SQL below)."""
        d = get_dialect("postgres")
        arr = "ARRAY[" + ", ".join(str(i) for i in range(40)) + "]"  # >63-byte [...] span
        d.assert_no_overlimit_identifiers(f"SELECT {arr} AS a FROM t")  # must not raise

    def test_overlimit_bracket_identifier_is_still_flagged_on_tsql(self) -> None:
        """T-SQL quotes identifiers with ``[…]``, so an over-limit bracketed survivor
        there is still rejected — the fix narrows scanning by dialect, not blindly."""
        d = get_dialect("tsql")
        over = "z" * 130  # over T-SQL's 128-byte limit
        with pytest.raises(_need(IdentifierLengthError)):
            d.assert_no_overlimit_identifiers(f"SELECT 1 AS [{over}]")


# Fitting composes with dialect alias mangling (requirement 6): budgets sized
# against the post-mangle form, result keys stay canonical.


class TestManglingComposition:
    async def test_bigquery_fits_only_post_mangle_over_budget_names(self, monkeypatch: pytest.MonkeyPatch) -> None:
        names = await _canonical_internal_aliases()
        bq = _force_limit(monkeypatch, "bigquery", BQ_LIMIT)
        sql = await gen(NESTED_LONG, dialect="bigquery")
        over = [n for n in _identifiers(sql, "bigquery") if _nbytes(n) > BQ_LIMIT]
        assert not over, f"{over}\n{sql}"
        fitted_names = [n for n in names if _nbytes(encode_alias(n)) > BQ_LIMIT]
        assert fitted_names, "no alias exceeds the post-mangle budget; test is vacuous"
        for n in fitted_names:
            assert encode_alias(n) not in sql
            assert encode_alias(bq.fit_alias(n)) in sql
        # Under the post-mangle budget -> untouched, even though over FIT_LIMIT bytes.
        for n in [n for n in names if _nbytes(encode_alias(n)) <= BQ_LIMIT]:
            assert encode_alias(n) in sql

    async def test_tsql_fits_and_mangles_within_budget(self, monkeypatch: pytest.MonkeyPatch) -> None:
        names = await _canonical_internal_aliases()
        ts = _force_limit(monkeypatch, "tsql", FIT_LIMIT)
        sql = await gen(NESTED_LONG, dialect="tsql")
        over = [n for n in _identifiers(sql, "tsql") if _nbytes(n) > FIT_LIMIT]
        assert not over, f"{over}\n{sql}"
        for n in names:
            assert _nbytes(encode_alias(n)) > FIT_LIMIT  # both legs need fitting on tsql
            assert encode_alias(n) not in sql
            assert encode_alias(ts.fit_alias(n)) in sql

    def test_dotted_alias_only_mangling_pushes_over_is_still_fitted(self) -> None:
        """Budget sized against the post-mangle form: a dotted alias within the raw
        limit but over it once ``.``→``___`` expands must still be fitted, or the
        mangle would push the final identifier over and trip the backstop."""
        bq = get_dialect("bigquery")
        name = "orders." + "a" * 292  # raw 299 <= 300; encode_alias -> 301 > 300
        assert _nbytes(name) <= 300 < _nbytes(encode_alias(name))
        out = encoded_sql(bq, f"SELECT 1 AS {bq.quote_identifier(name)}")
        assert encode_alias(name) not in out
        assert encode_alias(bq.fit_alias(name)) in out
        assert not [n for n in _identifiers(out, "bigquery") if _nbytes(n) > 300]
        bq.assert_no_overlimit_identifiers(out)  # must not falsely reject

    def test_a_dotted_qualifier_is_never_mangled(self) -> None:
        """A dotted schema (``[sales.v1].orders``) qualifies a name, so it keeps its dot; a dotted alias is mangled."""
        ts = get_dialect("tsql")
        out = encoded_sql(ts, "SELECT COUNT(*) AS [orders.n] FROM [sales.v1].orders AS orders")
        assert "[sales.v1].orders" in out
        assert f"[{encode_alias('orders.n')}]" in out

    @pytest.mark.parametrize("dialect", ["bigquery", "tsql"])
    async def test_result_keys_stay_canonical_and_decode(self, dialect: str) -> None:
        """The emitted outer aliases must be exactly ``emit_alias`` of the
        canonical result keys — that identity is what result-key decoding
        rebuilds — and decode must return the canonical dotted names."""
        d = get_dialect(dialect)
        resp = await _dry_run(dev1824_datasets(), NESTED, dialect=dialect)
        assert resp.columns == ["band", "b2", "s"]
        assert resp.sql is not None
        tree = sqlglot.parse_one(resp.sql, dialect=dialect)
        outer = next(iter(tree.find_all(exp.Select)))
        projected = set(outer.named_selects)
        assert {d.emit_alias(c) for c in resp.columns} <= projected, projected
        rows = [{d.emit_alias(c): 1 for c in resp.columns}]
        decoded = d.decode_result_keys(rows, aliases=list(resp.columns))
        assert list(decoded[0].keys()) == list(resp.columns)
