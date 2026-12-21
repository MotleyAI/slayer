"""Unit tests for the ``assert_scope_closed`` scope validator.

These tests pin the validator's *contract* against hand-written SQL strings that
faithfully mirror the shapes the typed-pipeline generator emits (host base,
first/last ranked subquery, forward ``_cm_*`` CTE + combined SELECT, host-rooted
``_fm_`` / windowed ``_wm_`` legacy shapes, ``time_shift`` CTE pair, RLS-wrapped
correlated ``EXISTS``). They are intentionally decoupled from the generator
so they never break when a later stage — or Stage 11's
legacy deletion — changes what the generator emits: the validator must keep
closing/flagging *these SQL shapes* regardless of who produces them.

Two closure laws (Law 2 / the ``assert_scope_closed`` contract):
  C1 — every table qualifier referenced in a scope binds to that scope's own
       FROM/JOIN sources (or a visible CTE).
  C2 — a reference resolving into another SELECT scope must name a column that
       scope projects (star projection without EXCEPT/REPLACE ⇒ unprovable ⇒
       allowed; conservative, no false positives).

Pre-RLS by default; ``allow_rls_correlation=True`` whitelists the intentional
``_rls_src`` correlation the session-policy transform injects post-generation.
"""

from __future__ import annotations

import itertools
from typing import Callable

import pytest
import sqlglot

import slayer.sql.scope_check as sc
from slayer.sql.scope_check import (
    ScopeLeakError,
    assert_scope_closed,
    check_scope_closed,
    maybe_validate_scopes,
)

# --------------------------------------------------------------------------- #
# Faithful SQL shape fixtures (lifted from real typed-pipeline emission).
# --------------------------------------------------------------------------- #

# Plain host base SELECT with a LEFT JOIN — every qualifier bound in-scope.
SQL_HOST_BASE = """
SELECT
  orders.status AS "orders.status",
  SUM(orders.revenue) AS "orders.revenue_sum"
FROM orders AS orders
LEFT JOIN customers AS customers ON orders.customer_id = customers.id
WHERE customers.region_id = 5
GROUP BY orders.status
""".strip()

# first/last ranked subquery: derived table aliased to the source relation,
# projecting ``orders.*`` (a plain star). The outer scope references
# ``orders.balance`` — legal because the inner star projects everything.
SQL_FIRST_LAST_RANKED = """
SELECT
  DATE_TRUNC('MONTH', orders.created_at) AS "orders.created_at_month",
  MAX(CASE WHEN orders._last_rn = 1 THEN orders.balance END) AS "orders.balance_last"
FROM (
  SELECT
    orders.*,
    ROW_NUMBER() OVER (PARTITION BY DATE_TRUNC('MONTH', created_at) ORDER BY ordered_at DESC) AS _last_rn
  FROM orders AS orders
) AS orders
GROUP BY DATE_TRUNC('MONTH', orders.created_at)
""".strip()

# forward cross-dataset ``_cm_*`` CTE + combined SELECT. The combined SELECT names
# only projected columns of ``_base`` / ``_cm_customers``.
SQL_CROSS_DATASET_CM = """
WITH _base AS (
  SELECT orders.status AS "orders.status", SUM(orders.revenue) AS "orders.revenue_sum"
  FROM orders AS orders
  GROUP BY orders.status
),
_cm_customers AS (
  SELECT orders.status AS "orders.status", SUM(customers.balance) AS "customers.balance_sum"
  FROM orders AS orders
  LEFT JOIN customers AS customers ON orders.customer_id = customers.id
  GROUP BY orders.status
)
SELECT _base."orders.status", _base."orders.revenue_sum", _cm_customers."customers.balance_sum"
FROM _base
LEFT JOIN _cm_customers ON _base."orders.status" = _cm_customers."orders.status"
""".strip()

# time_shift: shifted_x re-aggregates with the shifted time column; sjoin_x
# carries prior aliases forward and LEFT JOINs shifted_x. All CTE-qualified.
SQL_TIME_SHIFT = """
WITH base AS (
  SELECT orders.created_at AS "orders.created_at", SUM(orders.revenue) AS "orders.revenue_sum"
  FROM orders AS orders
  GROUP BY orders.created_at
),
shifted_x AS (
  SELECT orders.created_at AS "orders.created_at", SUM(orders.revenue) AS shifted_val
  FROM orders AS orders
  GROUP BY orders.created_at
),
sjoin_x AS (
  SELECT base.*, shifted_x.shifted_val AS "orders.revenue_sum_prev"
  FROM base
  LEFT JOIN shifted_x ON base."orders.created_at" = shifted_x."orders.created_at"
)
SELECT sjoin_x."orders.created_at", sjoin_x."orders.revenue_sum", sjoin_x."orders.revenue_sum_prev"
FROM sjoin_x
""".strip()

# Legacy host-rooted filtered-metric ``_fm_`` shape (J3=C: validator must close
# it even though the typed pipeline re-expresses it as a ``_cm_`` w/ cte_root_model).
SQL_LEGACY_FM = """
WITH _fm_paid AS (
  SELECT orders.status AS "orders.status", SUM(orders.revenue) AS "orders.paid_revenue_sum"
  FROM orders AS orders
  WHERE orders.paid = TRUE
  GROUP BY orders.status
)
SELECT orders.status AS "orders.status",
       SUM(orders.revenue) AS "orders.revenue_sum",
       _fm_paid."orders.paid_revenue_sum"
FROM orders AS orders
LEFT JOIN _fm_paid ON orders.status = _fm_paid."orders.status"
GROUP BY orders.status, _fm_paid."orders.paid_revenue_sum"
""".strip()

# Legacy windowed-metric ``_wm_`` range-join shape (the intended Stage-10 typed
# shape too — validator must close it now via hand-written SQL).
SQL_LEGACY_WM = """
WITH _wm_orders__revenue_90d AS (
  SELECT _base."orders.status" AS "orders.status",
         SUM(_src.revenue) AS "orders.revenue_90d"
  FROM (SELECT DISTINCT orders.status AS "orders.status" FROM orders AS orders) AS _base
  LEFT JOIN orders AS _src
    ON _src.status = _base."orders.status"
   AND _src.created_at >= _base."orders.status"
  GROUP BY _base."orders.status"
)
SELECT _wm_orders__revenue_90d."orders.status",
       _wm_orders__revenue_90d."orders.revenue_90d"
FROM _wm_orders__revenue_90d
""".strip()

# Mixed-case / reserved-word quoted identifiers.
SQL_QUOTED_MIXED_CASE = """
SELECT "Orders"."Grant" AS "Orders.Grant", SUM("Orders"."Revenue") AS "Orders.Revenue_sum"
FROM "Orders" AS "Orders"
GROUP BY "Orders"."Grant"
""".strip()

# UNION CTE referenced downstream — public names are positional (first leg).
SQL_UNION_CTE = """
WITH u AS (
  SELECT a.x AS k, a.v AS val FROM a AS a
  UNION ALL
  SELECT b.y AS k2, b.w AS val2 FROM b AS b
)
SELECT u.k, u.val FROM u
""".strip()


# --------------------------------------------------------------------------- #
# Positive: closed SQL must pass across every scope shape and several dialects.
# --------------------------------------------------------------------------- #
class TestClosedShapesPass:
    @pytest.mark.parametrize(
        "sql",
        [
            SQL_HOST_BASE,
            SQL_FIRST_LAST_RANKED,
            SQL_CROSS_DATASET_CM,
            SQL_TIME_SHIFT,
            SQL_LEGACY_FM,
            SQL_LEGACY_WM,
            SQL_UNION_CTE,
        ],
    )
    def test_closed_sql_does_not_raise(self, sql: str) -> None:
        assert_scope_closed(sql)  # pre-RLS default; must not raise
        assert check_scope_closed(sql).closed is True

    @pytest.mark.parametrize("dialect", ["postgres", "sqlite", "duckdb", "mysql", "snowflake"])
    def test_closed_sql_across_dialects(self, dialect: str) -> None:
        assert_scope_closed(SQL_CROSS_DATASET_CM, dialect=dialect)

    def test_quoted_mixed_case_qualifiers_close(self) -> None:
        # Reserved-word / mixed-case quoted identifiers must not
        # be miscompared (no false positive from naive casefolding).
        assert_scope_closed(SQL_QUOTED_MIXED_CASE, dialect="postgres")

    def test_ranked_star_projection_allows_any_source_column(self) -> None:
        # The outer scope references orders.balance / orders.created_at, which
        # only exist behind the inner ``orders.*`` star — the star exception
        # must permit them (no false positive).
        assert check_scope_closed(SQL_FIRST_LAST_RANKED).closed is True

    def test_plain_unqualified_star_projection_allows_column(self) -> None:
        # A derived SELECT projecting a bare ``*`` (not ``rel.*``) also exports
        # every name — a reference to ``c.a`` through it must not be flagged.
        assert_scope_closed("SELECT c.a FROM (SELECT * FROM t AS t) AS c")

    def test_star_replace_keeps_projected_names(self) -> None:
        # ``t.* REPLACE (x + 1 AS x)`` still projects ``x`` (and every other
        # column) — a reference to ``c.x`` must not leak.
        assert_scope_closed(
            "SELECT c.x FROM (SELECT t.* REPLACE (t.x + 1 AS x) FROM t AS t) AS c",
            dialect="duckdb",
        )

    def test_order_group_having_alias_refs_not_flagged(self) -> None:
        sql = (
            'SELECT orders.status AS "orders.status", '
            'SUM(orders.revenue) AS "orders.revenue_sum" '
            "FROM orders AS orders "
            'GROUP BY orders.status HAVING SUM(orders.revenue) > 100 '
            'ORDER BY "orders.revenue_sum" DESC'
        )
        assert_scope_closed(sql)

    def test_window_function_over_partition_not_flagged(self) -> None:
        sql = (
            "SELECT orders.status AS s, "
            "SUM(orders.revenue) OVER (PARTITION BY orders.status) AS running "
            "FROM orders AS orders"
        )
        assert_scope_closed(sql)


# --------------------------------------------------------------------------- #
# Negative: genuine scope leaks must raise ScopeLeakError with a useful message.
# --------------------------------------------------------------------------- #
class TestLeaksRaise:
    def test_outer_references_table_bound_only_in_inner_cte(self) -> None:
        # ``t1`` is bound inside CTE ``c`` but referenced by the outer SELECT.
        sql = "WITH c AS (SELECT t1.x AS x FROM t1 AS t1) SELECT t1.y FROM c"
        with pytest.raises(ScopeLeakError, match=r"t1"):
            assert_scope_closed(sql)

    def test_dev1531_first_last_out_of_scope_source_ref(self) -> None:
        # The canonical leak: the outer aggregate body references
        # ``regions.population`` (a further-join column) that lives only inside
        # the ranked subquery and is NOT projected out of it.
        sql = """
SELECT
  DATE_TRUNC('MONTH', orders.created_at) AS "orders.created_at_month",
  MAX(CASE WHEN orders._last_rn = 1 THEN regions.population END) AS "orders.rp_last"
FROM (
  SELECT orders.*, ROW_NUMBER() OVER (ORDER BY orders.ordered_at DESC) AS _last_rn
  FROM orders AS orders
  LEFT JOIN regions AS regions ON orders.region_id = regions.id
) AS orders
GROUP BY DATE_TRUNC('MONTH', orders.created_at)
""".strip()
        with pytest.raises(ScopeLeakError, match=r"regions"):
            assert_scope_closed(sql)

    def test_combined_references_unprojected_cte_column(self) -> None:
        # The combined SELECT names ``_cm_customers.balance_sum`` but the CTE
        # projects only ``balance_total`` — an unprojected-column leak (C2).
        sql = """
WITH _cm_customers AS (
  SELECT orders.status AS "orders.status", SUM(customers.balance) AS balance_total
  FROM orders AS orders
  LEFT JOIN customers AS customers ON orders.customer_id = customers.id
  GROUP BY orders.status
)
SELECT _cm_customers."orders.status", _cm_customers.balance_sum
FROM _cm_customers
""".strip()
        with pytest.raises(ScopeLeakError, match=r"balance_sum"):
            assert_scope_closed(sql)

    def test_star_except_hides_column_is_a_leak(self) -> None:
        # ``c`` projects ``t.* EXCEPT (a)`` — a reference to ``c.a`` must NOT be
        # excused by the star exception.
        sql = "SELECT c.a FROM (SELECT t.* EXCEPT (a) FROM t AS t) AS c"
        with pytest.raises(ScopeLeakError, match=r"\ba\b"):
            assert_scope_closed(sql, dialect="duckdb")

    def test_union_cte_second_leg_name_is_a_leak(self) -> None:
        # A UNION scope's public schema is positional (first leg): ``k``/``val``.
        # Referencing the second leg's name ``k2`` downstream is a leak (C2 #4).
        sql = """
WITH u AS (
  SELECT a.x AS k, a.v AS val FROM a AS a
  UNION ALL
  SELECT b.y AS k2, b.w AS val2 FROM b AS b
)
SELECT u.k2 FROM u
""".strip()
        with pytest.raises(ScopeLeakError, match=r"k2"):
            assert_scope_closed(sql)

    def test_leak_result_lists_offending_reference_c1(self) -> None:
        # C1 (unbound table) leak — structured result, not just the exception.
        sql = "WITH c AS (SELECT t1.x AS x FROM t1 AS t1) SELECT t1.y FROM c"
        result = check_scope_closed(sql)
        assert result.closed is False
        assert result.skipped is False
        assert result.leaks, "expected at least one recorded leak"
        assert any(leak.reference == "t1.y" for leak in result.leaks), result.leaks

    def test_leak_result_lists_offending_reference_c2(self) -> None:
        # C2 (unprojected column) leak — structured result names the ref.
        sql = (
            "WITH _cm_customers AS (SELECT orders.status AS s, "
            "SUM(customers.balance) AS balance_total FROM orders AS orders "
            "LEFT JOIN customers AS customers ON orders.customer_id = customers.id "
            "GROUP BY orders.status) SELECT _cm_customers.balance_sum FROM _cm_customers"
        )
        result = check_scope_closed(sql)
        assert result.closed is False
        assert result.skipped is False
        assert any(leak.reference.endswith("balance_sum") for leak in result.leaks), result.leaks

    def test_multiple_distinct_leaks_all_reported(self) -> None:
        # Two distinct unbound qualifiers in the outer scope — both reported.
        sql = (
            "WITH c AS (SELECT t1.x AS x, t2.y AS y FROM t1 AS t1 "
            "CROSS JOIN t2 AS t2) SELECT t1.a, t2.b FROM c"
        )
        result = check_scope_closed(sql)
        refs = {leak.reference for leak in result.leaks}
        assert {"t1.a", "t2.b"} <= refs, refs


# --------------------------------------------------------------------------- #
# RLS: pre-RLS strictness vs. post-RLS correlated-EXISTS allowlist.
# --------------------------------------------------------------------------- #
class TestRlsCorrelationAllowlist:
    # Faithful RLS wrap (session_policy.py): ``orders`` becomes a filtered
    # subquery whose EXISTS body correlates ``_rls_j0`` back to ``_rls_src``.
    RLS_WRAPPED = """
SELECT orders.status AS "orders.status", SUM(orders.revenue) AS "orders.revenue_sum"
FROM (
  SELECT * FROM orders AS _rls_src
  WHERE EXISTS (
    SELECT 1 FROM customers AS _rls_j0
    WHERE _rls_j0.id = _rls_src.customer_id AND _rls_j0.organization_uuid = '7ef3'
  )
) AS orders
GROUP BY orders.status
""".strip()

    def test_rls_correlation_accepted_without_the_allowlist(self) -> None:
        # The validator is correlation-aware: a qualifier bound in
        # an ancestor scope resolves through an expression-subquery boundary,
        # so the ``_rls_src`` correlation passes even in pre-RLS mode.
        assert_scope_closed(self.RLS_WRAPPED)
        assert check_scope_closed(self.RLS_WRAPPED).closed is True

    def test_rls_correlation_allowed_in_post_rls_mode(self) -> None:
        assert_scope_closed(self.RLS_WRAPPED, allow_rls_correlation=True)
        assert check_scope_closed(self.RLS_WRAPPED, allow_rls_correlation=True).closed is True

    def test_allowlist_does_not_excuse_a_real_leak(self) -> None:
        # A non-RLS out-of-scope ref must still raise even in post-RLS mode.
        sql = "WITH c AS (SELECT t1.x AS x FROM t1 AS t1) SELECT t1.y FROM c"
        with pytest.raises(ScopeLeakError):
            assert_scope_closed(sql, allow_rls_correlation=True)

    def test_allowlist_preserves_real_leak_alongside_rls_correlation(self) -> None:
        # One statement carrying BOTH an allowed `_rls_src` correlation AND a
        # genuine out-of-scope ref (`ghost.col`): in post-RLS mode only the
        # real leak survives.
        sql = (
            "SELECT ghost.col AS leaked FROM ("
            "  SELECT * FROM orders AS _rls_src"
            "  WHERE EXISTS (SELECT 1 FROM customers AS _rls_j0"
            "                WHERE _rls_j0.id = _rls_src.customer_id)"
            ") AS orders"
        )
        result = check_scope_closed(sql, allow_rls_correlation=True)
        assert result.closed is False
        refs = {leak.reference for leak in result.leaks}
        assert any(r.startswith("ghost.") for r in refs), refs
        assert not any("_rls_src" in r for r in refs), refs


# --------------------------------------------------------------------------- #
# Best-effort / documented limitations (J1=A: sound-on-corpus, never a false +).
# --------------------------------------------------------------------------- #
class TestBestEffortLimitations:
    def test_unqualified_ambiguous_ref_is_unverifiable_not_a_leak(self) -> None:
        # ``id`` could come from either joined source; with no schema the
        # validator cannot resolve it — it must classify as unverifiable and
        # NOT raise (no false positive), never silently assert validity either.
        sql = (
            "SELECT id FROM a AS a "
            "LEFT JOIN b AS b ON a.k = b.k"
        )
        assert_scope_closed(sql)  # must not raise

    def test_recursive_cte_self_reference_not_flagged(self) -> None:
        # Generator emits no recursion; validator must not choke on / falsely
        # flag a self-referential CTE if one is ever handed to it.
        sql = (
            "WITH RECURSIVE r AS ("
            "  SELECT n.x AS x FROM n AS n "
            "  UNION ALL "
            "  SELECT r.x + 1 AS x FROM r WHERE r.x < 10"
            ") SELECT r.x FROM r"
        )
        assert_scope_closed(sql)


# --------------------------------------------------------------------------- #
# BigQuery parse carve-out REMOVED. Finalised BigQuery
# naming/mangling collapses dotted aliases to ``___`` before validation, so
# sqlglot no longer raises ``TypeError`` on real BigQuery output — the
# ``_SQLGLOT_TYPEERROR_DIALECTS`` skip-set is gone and every dialect (BigQuery
# included) is now validated with no special case. These tests pin that closure:
# a parse ``TypeError`` propagates for EVERY dialect (no dialect is exempt).
# --------------------------------------------------------------------------- #
class TestBigQueryParseCarveOutRemoved:
    @pytest.mark.parametrize("dialect", ["bigquery", "tsql", "postgres"])
    def test_typeerror_propagates_for_every_dialect(
        self, monkeypatch: pytest.MonkeyPatch, dialect: str,
    ) -> None:
        def _boom(*_args, **_kwargs):
            raise TypeError("sqlglot quirk")

        monkeypatch.setattr(sc.sqlglot, "parse_one", _boom)
        # No dialect is carved out any more — a real parse TypeError surfaces.
        with pytest.raises(TypeError):
            check_scope_closed("SELECT 1", dialect=dialect)


# --------------------------------------------------------------------------- #
# maybe_validate_scopes: env-gated, evaluated at call time (Codex #9).
# --------------------------------------------------------------------------- #
class TestEnvGatedRuntimeHook:
    LEAKY = "WITH c AS (SELECT t1.x AS x FROM t1 AS t1) SELECT t1.y FROM c"

    def test_disabled_when_env_unset(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("SLAYER_VALIDATE_SCOPES", raising=False)
        maybe_validate_scopes(self.LEAKY)  # no-op, must not raise

    def test_enabled_when_env_truthy(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SLAYER_VALIDATE_SCOPES", "1")
        with pytest.raises(ScopeLeakError):
            maybe_validate_scopes(self.LEAKY)

    @pytest.mark.parametrize("falsy", ["0", "", "false", "no"])
    def test_disabled_for_falsy_values(self, monkeypatch: pytest.MonkeyPatch, falsy: str) -> None:
        monkeypatch.setenv("SLAYER_VALIDATE_SCOPES", falsy)
        maybe_validate_scopes(self.LEAKY)  # no-op

    def test_read_at_call_time_not_import_time(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Toggling after import must take effect immediately.
        monkeypatch.delenv("SLAYER_VALIDATE_SCOPES", raising=False)
        maybe_validate_scopes(self.LEAKY)  # off
        monkeypatch.setenv("SLAYER_VALIDATE_SCOPES", "1")
        with pytest.raises(ScopeLeakError):
            maybe_validate_scopes(self.LEAKY)  # on

    def test_closed_sql_passes_when_enabled(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SLAYER_VALIDATE_SCOPES", "1")
        maybe_validate_scopes(SQL_CROSS_DATASET_CM)  # closed ⇒ no raise


# --------------------------------------------------------------------------- #
# A derived table nested in an expression subquery correlates to the
# subquery's ancestors (the semi-join spine), never to its sibling FROM items.
# --------------------------------------------------------------------------- #
SQL_SPINE_CORRELATED = """
SELECT SUM(customers.spend) AS "customers.sp"
FROM customers AS customers
WHERE EXISTS(
  SELECT 1
  FROM (SELECT customers.id AS id) AS __slayer_spine
  LEFT JOIN orders AS orders ON __slayer_spine.id = orders.customer_id
  WHERE (customers.tier = 'gold' OR orders.status = 'ok')
)
""".strip()

SQL_DERIVED_SIBLING_REF = """
SELECT SUM(customers.spend) AS "customers.sp"
FROM customers AS customers
WHERE EXISTS(
  SELECT 1
  FROM orders AS orders
  CROSS JOIN (SELECT orders.customer_id AS id) AS d
  WHERE d.id = customers.id
)
""".strip()

SQL_DERIVED_IN_ROOT_UNBOUND = """
SELECT d.id
FROM customers AS customers
CROSS JOIN (SELECT other.id AS id) AS d
""".strip()


class TestDerivedTableCorrelation:
    def test_spine_derived_table_correlates_to_outer_root(self) -> None:
        assert_scope_closed(SQL_SPINE_CORRELATED)
        assert check_scope_closed(SQL_SPINE_CORRELATED).closed is True

    @pytest.mark.parametrize("dialect", ["postgres", "sqlite", "duckdb", "mysql", "tsql"])
    def test_spine_correlation_closes_across_dialects(self, dialect: str) -> None:
        assert check_scope_closed(SQL_SPINE_CORRELATED, dialect=dialect).closed is True

    def test_derived_table_sibling_reference_is_a_leak(self) -> None:
        result = check_scope_closed(SQL_DERIVED_SIBLING_REF)
        assert [(leak.kind, leak.reference) for leak in result.leaks] == [
            ("unbound_table", "orders.customer_id"),
        ]

    def test_derived_table_in_root_never_correlates(self) -> None:
        result = check_scope_closed(SQL_DERIVED_IN_ROOT_UNBOUND)
        assert [(leak.kind, leak.reference) for leak in result.leaks] == [
            ("unbound_table", "other.id"),
        ]


SQL_ARRAY_JOIN_IN_EXISTS = """
SELECT a.id FROM assignments AS a
WHERE EXISTS(
  SELECT 1 FROM contractors AS c ARRAY JOIN c.skills AS s
  WHERE a.contractor_id = c.id AND s.value = 'sql'
)
"""

SQL_ARRAY_JOIN_ALIAS_OUTSIDE = """
SELECT a.id FROM assignments AS a
WHERE EXISTS(SELECT 1 FROM contractors AS c ARRAY JOIN c.skills AS s WHERE a.contractor_id = c.id)
  AND s.value = 'sql'
"""


class TestClickHouseArrayJoin:
    def test_an_array_join_alias_read_inside_its_exists_is_closed(self) -> None:
        assert check_scope_closed(SQL_ARRAY_JOIN_IN_EXISTS, dialect="clickhouse").closed is True

    def test_an_array_join_alias_read_outside_its_select_is_a_leak(self) -> None:
        result = check_scope_closed(SQL_ARRAY_JOIN_ALIAS_OUTSIDE, dialect="clickhouse")
        assert [(leak.kind, leak.reference) for leak in result.leaks] == [("unbound_table", "s.value")]


class TestRedshiftSuperNavigation:
    def test_navigation_into_a_bound_sources_column_is_closed(self) -> None:
        sql = 'SELECT JSON_TYPEOF(docs.payload."s") AS t FROM docs AS docs'
        assert check_scope_closed(sql, dialect="redshift").closed is True

    def test_a_three_part_name_off_an_unbound_source_is_a_leak(self) -> None:
        result = check_scope_closed('SELECT other.payload."s" AS t FROM docs AS docs', dialect="redshift")
        assert [leak.kind for leak in result.leaks] == ["unbound_table"]

    def test_navigation_into_a_derived_tables_column_is_closed(self) -> None:
        sql = 'SELECT docs.payload."s" AS t FROM (SELECT payload FROM src) AS docs'
        assert check_scope_closed(sql, dialect="redshift").closed is True

    def test_navigation_into_a_column_the_derived_table_lacks_is_a_leak(self) -> None:
        result = check_scope_closed('SELECT docs.payload."s" AS t FROM (SELECT 1 AS id) AS docs', dialect="redshift")
        assert [leak.kind for leak in result.leaks] == ["unprojected_column"]

    def test_a_three_part_name_off_a_bound_source_is_a_leak_elsewhere(self) -> None:
        result = check_scope_closed("SELECT docs.other_table.col AS t FROM docs AS docs", dialect="postgres")
        assert [leak.kind for leak in result.leaks] == ["unbound_table"]


SQL_QUOTED_QUALIFIER = 'WITH _keys AS (SELECT 1 AS "k") SELECT "_keys"."k" FROM _keys'


class TestQualifierFolding:
    """A qualifier binds only to the relation the database resolves it to."""

    def test_a_quoted_qualifier_of_an_unquoted_cte_is_a_leak_on_snowflake(self) -> None:
        """Snowflake folds ``_keys`` to ``_KEYS``; ``"_keys"`` keeps its case."""
        result = check_scope_closed(SQL_QUOTED_QUALIFIER, dialect="snowflake")
        assert [(leak.kind, leak.reference) for leak in result.leaks] == [("unbound_table", "_keys.k")]

    @pytest.mark.parametrize("dialect", ["postgres", "duckdb", "tsql"])
    def test_the_same_qualifier_binds_where_it_folds_alike(self, dialect: str) -> None:
        assert check_scope_closed(SQL_QUOTED_QUALIFIER, dialect=dialect).closed is True

    @pytest.mark.parametrize("sql", ["SELECT Orders.id FROM analytics.Orders", "SELECT orders.id FROM `analytics.Orders`"])
    def test_a_bigquery_implicit_alias_folds_as_an_alias(self, sql: str) -> None:
        """BigQuery table names keep their case; the implicit alias a qualifier reads does not."""
        assert check_scope_closed(sql, dialect="bigquery").closed is True

    def test_a_qualifier_of_a_quoted_table_folds_apart_on_snowflake(self) -> None:
        result = check_scope_closed('SELECT Orders.id FROM "Orders"', dialect="snowflake")
        assert [leak.kind for leak in result.leaks] == ["unbound_table"]


# --------------------------------------------------------------------------- #
# A column read in another spelling than it is defined in (C2, as the database resolves names).
# --------------------------------------------------------------------------- #
SQL_WINDOW_LAYER = """
SELECT orders.id AS "id", orders.{read} AS "v0"
FROM (
  SELECT orders.*, LAG(orders.amount, 1, 0) OVER (ORDER BY orders.amount ASC NULLS LAST) AS "__slayer_w_0"
  FROM w_orders AS orders
) AS orders
""".strip()


class TestSpellingMismatch:
    def test_a_quoted_definition_read_unquoted_is_a_leak_on_snowflake(self) -> None:
        result = check_scope_closed(SQL_WINDOW_LAYER.format(read="__slayer_w_0"), dialect="snowflake",
                                    minted_columns=frozenset({"__slayer_w_0"}))
        assert [leak.kind for leak in result.leaks] == ["unprojected_column"]

    def test_a_quoted_definition_read_quoted_is_closed_on_snowflake(self) -> None:
        assert check_scope_closed(SQL_WINDOW_LAYER.format(read='"__slayer_w_0"'), dialect="snowflake").closed

    def test_a_lower_case_definition_read_unquoted_is_closed_on_postgres(self) -> None:
        assert check_scope_closed(SQL_WINDOW_LAYER.format(read="__slayer_w_0"), dialect="postgres").closed

    def test_a_mixed_case_definition_read_unquoted_is_a_leak_on_postgres(self) -> None:
        result = check_scope_closed('SELECT t.foo FROM (SELECT 1 AS "Foo") AS t', dialect="postgres")
        assert [(leak.kind, leak.reference) for leak in result.leaks] == [("unprojected_column", "t.foo")]


# --------------------------------------------------------------------------- #
# A star exports a name the statement minted only through a source that projects it.
# --------------------------------------------------------------------------- #
W = "__slayer_w_0"
MINTED = frozenset({W})


class TestReservedNameThroughStar:
    @pytest.mark.parametrize("sql", [
        f"SELECT o.{W} FROM (SELECT q.* FROM orders AS q) AS o",
        f"SELECT o.{W} FROM (SELECT * FROM orders AS q) AS o",
        f"SELECT o.{W} FROM (SELECT s.* FROM (SELECT q.* FROM orders AS q) AS s) AS o",
        f"SELECT o.{W} FROM (SELECT d.* FROM (SELECT 1 AS other) AS d) AS o",
        f"WITH c AS (SELECT 1 AS other) SELECT o.{W} FROM (SELECT c.* FROM c) AS o",
        f"SELECT o.{W} FROM (SELECT s.* FROM (SELECT 1 AS other UNION ALL SELECT 2) AS s) AS o",
        f"SELECT o.{W} FROM (SELECT * FROM orders AS a CROSS JOIN (SELECT 1 AS other) AS b) AS o",
        f"SELECT o.{W} FROM (SELECT l.* FROM orders AS a CROSS JOIN LATERAL (SELECT a.id AS other) AS l) AS o",
        f"SELECT o.{W} FROM (SELECT u.* FROM UNNEST(ARRAY[1]) AS u(other)) AS o",
        f"SELECT o.{W} FROM (SELECT d.* FROM (SELECT 1 AS x) AS d(other)) AS o",
    ], ids=["physical", "unqualified_physical", "derived_over_physical", "derived", "cte", "set_operation",
            "unqualified_several", "lateral", "unnest_list", "column_list"])
    def test_a_source_not_projecting_it_is_a_leak(self, sql: str) -> None:
        result = check_scope_closed(sql, minted_columns=MINTED)
        assert [(leak.kind, leak.reference) for leak in result.leaks] == [("unprojected_column", f"o.{W}")]

    @pytest.mark.parametrize("sql", [
        f"SELECT o.{W} FROM (SELECT d.* FROM (SELECT 1 AS {W}) AS d) AS o",
        f"WITH c AS (SELECT 1 AS {W}) SELECT o.{W} FROM (SELECT c.* FROM c) AS o",
        f"SELECT o.{W} FROM (SELECT s.* FROM (SELECT 1 AS {W} UNION ALL SELECT 2) AS s) AS o",
        f"SELECT o.{W} FROM (SELECT s.* FROM (SELECT d.* FROM (SELECT 1 AS {W}) AS d) AS s) AS o",
        f"SELECT o.{W} FROM (SELECT * FROM orders AS a CROSS JOIN (SELECT 1 AS {W}) AS b) AS o",
        f"SELECT o.{W} FROM (SELECT l.* FROM orders AS a CROSS JOIN LATERAL (SELECT a.id AS {W}) AS l) AS o",
        f"SELECT o.{W} FROM (SELECT u.* FROM UNNEST(ARRAY[1]) AS u({W})) AS o",
        f"SELECT o.{W} FROM (SELECT u.* FROM UNNEST(ARRAY[1]) AS u) AS o",
        f"SELECT o.{W} FROM (SELECT d.* FROM (SELECT 1 AS x) AS d({W})) AS o",
    ], ids=["derived", "cte", "set_operation", "nested_derived", "unqualified_several", "lateral", "unnest_list",
            "unnest_no_list", "column_list"])
    def test_a_source_projecting_it_is_closed(self, sql: str) -> None:
        assert check_scope_closed(sql, minted_columns=MINTED).closed is True

    def test_a_plain_name_through_a_physical_star_stays_unverifiable(self) -> None:
        assert check_scope_closed("SELECT o.amount FROM (SELECT q.* FROM orders AS q) AS o", minted_columns=MINTED).closed is True

    def test_a_name_the_statement_did_not_mint_is_read_by_no_spelling(self) -> None:
        """A declared ``__slayer_`` column through a physical star is a plain name: unverifiable, never a leak."""
        assert check_scope_closed(f"SELECT o.{W} FROM (SELECT q.* FROM orders AS q) AS o").closed is True

    # Snowflake ``RENAME``, probed live: the star exports the new name, not the old one.
    def test_a_star_renaming_a_column_to_it_is_closed(self) -> None:
        sql = f'SELECT o."{W}" FROM (SELECT d.* RENAME (x AS "{W}") FROM (SELECT 1 AS x) AS d) AS o'
        assert check_scope_closed(sql, dialect="snowflake", minted_columns=MINTED).closed is True

    def test_a_star_renaming_it_away_is_a_leak(self) -> None:
        sql = f'SELECT o."{W}" FROM (SELECT d.* RENAME ("{W}" AS y) FROM (SELECT 1 AS "{W}") AS d) AS o'
        result = check_scope_closed(sql, dialect="snowflake", minted_columns=MINTED)
        assert [leak.kind for leak in result.leaks] == ["unprojected_column"]

    def test_a_star_renaming_an_excluded_column_to_it_is_a_leak(self) -> None:
        sql = f'SELECT o."{W}" FROM (SELECT d.* EXCLUDE (x) RENAME (x AS "{W}") FROM (SELECT 1 AS x) AS d) AS o'
        result = check_scope_closed(sql, dialect="snowflake", minted_columns=MINTED)
        assert [leak.kind for leak in result.leaks] == ["unprojected_column"]


# --------------------------------------------------------------------------- #
# Each Tier-1 database's column resolution, probed live on every form and pair of spellings below
# (SQLite/DuckDB in-process, Postgres 17, MySQL 8.4, ClickHouse 25.8, SQL Server 2025, Trino 483, Oracle 23,
# Snowflake, BigQuery): each follows one rule on every form. Oracle rejects an unquoted name starting with ``_``.
# --------------------------------------------------------------------------- #
def _spelled(s: str) -> tuple[str, bool]:
    return s.strip('"'), s.startswith('"')


def _insensitive(name: str, _quoted: bool) -> str:
    return name.lower()


def _lower(name: str, quoted: bool) -> str:
    return name if quoted else name.lower()


def _upper(name: str, quoted: bool) -> str:
    return name if quoted else name.upper()


def _exact(name: str, _quoted: bool) -> str:
    return name


RESOLVES: dict[str, Callable[[str, bool], str]] = {
    "sqlite": _insensitive, "duckdb": _insensitive, "mysql": _insensitive, "tsql": _insensitive,
    "trino": _insensitive, "bigquery": _insensitive, "postgres": _lower, "snowflake": _upper, "oracle": _upper,
    "clickhouse": _exact,
}
FOO = ["Foo", '"Foo"', "foo", '"foo"', '"FOO"']
RESERVED = ["__slayer_w_0", '"__slayer_w_0"', "__SLAYER_W_0", '"__SLAYER_W_0"', '"__Slayer_W_0"']
ALL = list(RESOLVES)
#: form → (DuckDB-dialect template over definition ``d`` and reference ``r``, spellings, dialects running it).
FORMS: dict[str, tuple[str, list[str], list[str]]] = {
    "explicit": ("SELECT q.{r} FROM (SELECT 1 AS {d}) AS q", FOO, ALL),
    "explicit_reserved": ("SELECT q.{r} FROM (SELECT 1 AS {d}) AS q", RESERVED, ALL),
    "column_list": ("SELECT q.{r} FROM (SELECT 1 AS x) AS q({d})", FOO,
                    ["duckdb", "postgres", "mysql", "clickhouse", "tsql", "trino", "snowflake"]),
    "set_operation": ("SELECT q.{r} FROM (SELECT 1 AS {d} UNION ALL SELECT 2 AS {d}) AS q", FOO, ALL),
    "udtf_list": ("SELECT u.{r} FROM UNNEST([1]) AS u({d})", FOO, ["duckdb", "postgres", "trino", "snowflake"]),
    "star_reserved": ("SELECT q.{r} FROM (SELECT t.* FROM (SELECT 1 AS {d}) AS t) AS q", RESERVED, ALL),
}
#: ``{r}`` read through a star that excludes ``{d}``: excluded iff the database resolves them alike.
STAR_EXCEPT = "SELECT q.{r} FROM (SELECT t.* EXCLUDE ({d}) FROM (SELECT 1 AS {d}, 2 AS other) AS t) AS q"
STAR_EXCEPT_DIALECTS = ["duckdb", "clickhouse", "snowflake", "bigquery"]


def _pairs(spellings: list[str], dialect: str) -> list[tuple[str, str]]:
    legal = [s for s in spellings if dialect != "oracle" or s.startswith('"') or not s.startswith("_")]
    return list(itertools.product(legal, legal))


def _alike(dialect: str, d: str, r: str) -> bool:
    rule = RESOLVES[dialect]
    return rule(*_spelled(d)) == rule(*_spelled(r))


def _verdicts(template: str, spellings: list[str], dialect: str,
              minted: frozenset[str] = frozenset()) -> dict[tuple[str, str], bool]:
    return {(d, r): check_scope_closed(sqlglot.transpile(template.format(d=d, r=r), read="duckdb", write=dialect)[0],
                                       dialect=dialect, minted_columns=minted).closed
            for d, r in _pairs(spellings, dialect)}


class TestDialectResolution:
    @pytest.mark.parametrize(("form", "dialect"), [(f, d) for f, (_, _, ds) in FORMS.items() for d in ds])
    def test_a_reference_resolves_as_the_database_resolves_it(self, form: str, dialect: str) -> None:
        template, spellings, _ = FORMS[form]
        want = {(d, r): _alike(dialect, d, r) for d, r in _pairs(spellings, dialect)}
        minted = frozenset({"__slayer_w_0"}) if form == "star_reserved" else frozenset()
        assert _verdicts(template, spellings, dialect, minted) == want

    @pytest.mark.parametrize("dialect", STAR_EXCEPT_DIALECTS)
    def test_a_star_excludes_a_name_as_the_database_resolves_it(self, dialect: str) -> None:
        want = {(d, r): not _alike(dialect, d, r) for d, r in _pairs(FOO, dialect)}
        assert _verdicts(STAR_EXCEPT, FOO, dialect) == want
