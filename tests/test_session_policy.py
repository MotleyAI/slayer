"""Unit tests for the forced-filter SQL rewrite.

``apply_session_policy`` wraps every physical table reference per the policy's ruleset:
a column ruleset probes ``has_column`` and filters each table having it; a join ruleset
classifies structurally into anchor / join target / whitelisted / fail-closed.
"""

import sqlglot
import pytest
from sqlglot import exp

from slayer.core.errors import ForcedFilterError
from slayer.core.policy import (
    ColumnFilterRuleset,
    JoinFilterRule,
    JoinFilterRuleset,
    SessionPolicy,
)
from slayer.sql.scope_check import assert_scope_closed
from slayer.sql.session_policy import ScopedTable, _build_in, apply_session_policy
from slayer.sql.dialects import SqlDialect, get_dialect
from slayer.sql.dialects.clickhouse import ClickhouseDialect, _attach_ch_correlated_setting


def _apply(sql: str, *, dialect: str, policy: SessionPolicy, has_column) -> str:
    """Scope ``sql`` (a literal) through the statement-tree entry and render it."""
    tree = sqlglot.parse_one(sql, dialect=dialect)
    return apply_session_policy(
        tree, sql_dialect=get_dialect(dialect), policy=policy, has_column=has_column,
    ).sql(dialect=dialect)


def _norm(sql: str, dialect: str = "sqlite") -> str:
    return sqlglot.parse_one(sql, dialect=dialect).sql(dialect=dialect)


def has_column_factory(tables):
    def has_column(scoped: ScopedTable, column: str):
        entry = tables.get(scoped.name, "missing")
        if entry == "missing" or entry is None:
            return None
        return column in entry

    return has_column


ALWAYS = lambda scoped, column: True  # noqa: E731


def _boom_probe(scoped, column):
    raise AssertionError("has_column must not be probed on the join path")


def _col_policy(**kw):
    return SessionPolicy(ruleset=ColumnFilterRuleset(**kw))


# ===========================================================================
# ColumnFilterRuleset
# ===========================================================================


def test_scalar_value_emits_equality():
    out = _apply(
        "SELECT * FROM orders",
        dialect="sqlite",
        policy=_col_policy(column="org", value="7ef3"),
        has_column=ALWAYS,
    )
    assert out == _norm(
        "SELECT * FROM (SELECT * FROM orders WHERE org = '7ef3') AS orders"
    )


def test_list_value_emits_in():
    out = _apply(
        "SELECT * FROM orders",
        dialect="sqlite",
        policy=_col_policy(column="org", value=["a", "b"]),
        has_column=ALWAYS,
    )
    assert out == _norm(
        "SELECT * FROM (SELECT * FROM orders WHERE org IN ('a', 'b')) AS orders"
    )


def test_bool_value_emits_boolean_literal():
    out = _apply(
        "SELECT * FROM orders",
        dialect="sqlite",
        policy=_col_policy(column="is_active", value=True),
        has_column=ALWAYS,
    )
    assert out == _norm(
        "SELECT * FROM (SELECT * FROM orders WHERE is_active = TRUE) AS orders"
    )


def test_joined_table_wrapped_alias_preserved():
    out = _apply(
        "SELECT * FROM customers c LEFT JOIN orders o ON c.id = o.customer_id",
        dialect="sqlite",
        policy=_col_policy(column="org", value="x"),
        has_column=ALWAYS,
    )
    assert out == _norm(
        "SELECT * FROM (SELECT * FROM customers WHERE org = 'x') AS c "
        "LEFT JOIN (SELECT * FROM orders WHERE org = 'x') AS o "
        "ON c.id = o.customer_id"
    )


def test_self_join_each_occurrence_wrapped_once():
    out = _apply(
        "SELECT * FROM orders a JOIN orders b ON a.id = b.id",
        dialect="sqlite",
        policy=_col_policy(column="org", value="x"),
        has_column=ALWAYS,
    )
    assert out.count("WHERE org = 'x'") == 2


def test_schema_passed_to_has_column():
    seen = {}

    def has_column(scoped, column):
        seen["scoped"] = scoped
        return True

    _apply(
        "SELECT * FROM public.orders",
        dialect="postgres",
        policy=_col_policy(column="org", value="x"),
        has_column=has_column,
    )
    assert seen["scoped"].name == "orders"
    assert seen["scoped"].schema_name == "public"


def test_cte_reference_skipped_physical_wrapped():
    out = _apply(
        "WITH _cm_x AS (SELECT * FROM customers) "
        "SELECT * FROM orders LEFT JOIN _cm_x ON orders.id = _cm_x.id",
        dialect="sqlite",
        policy=_col_policy(column="org", value="x"),
        has_column=ALWAYS,
    )
    assert out.count("WHERE org = 'x'") == 2
    assert "_cm_x ON orders" in out


def test_collision_physical_inside_cte_is_wrapped():
    out = _apply(
        "WITH orders AS (SELECT * FROM orders) SELECT * FROM orders",
        dialect="sqlite",
        policy=_col_policy(column="org", value="x"),
        has_column=ALWAYS,
    )
    assert out.count("WHERE org = 'x'") == 1


@pytest.mark.parametrize("setop", ["UNION ALL", "UNION", "INTERSECT", "EXCEPT"])
def test_set_operation_both_branches_wrapped(setop):
    out = _apply(
        f"SELECT id FROM orders {setop} SELECT id FROM archived_orders",
        dialect="sqlite",
        policy=_col_policy(column="org", value="x"),
        has_column=ALWAYS,
    )
    assert out.count("WHERE org = 'x'") == 2


def test_block_raises_naming_table():
    policy = _col_policy(column="org", value="x")
    has_column = has_column_factory({"exchange_rates": {"rate", "day"}})
    with pytest.raises(ForcedFilterError) as exc:
        _apply(
            "SELECT * FROM exchange_rates",
            dialect="sqlite",
            policy=policy,
            has_column=has_column,
        )
    assert exc.value.table == "exchange_rates"
    assert exc.value.column == "org"
    assert "exchange_rates" in str(exc.value)


def test_pass_leaves_table_unfiltered():
    policy = _col_policy(column="org", value="x", on_unapplicable="pass")
    has_column = has_column_factory({"exchange_rates": {"rate", "day"}})
    out = _apply(
        "SELECT * FROM exchange_rates",
        dialect="sqlite",
        policy=policy,
        has_column=has_column,
    )
    assert out == _norm("SELECT * FROM exchange_rates")
    assert "WHERE" not in out.upper()


def test_none_presence_fails_closed_even_with_pass():
    policy = _col_policy(column="org", value="x", on_unapplicable="pass")
    has_column = has_column_factory({"orders": None})
    with pytest.raises(ForcedFilterError) as exc:
        _apply(
            "SELECT * FROM orders",
            dialect="sqlite",
            policy=policy,
            has_column=has_column,
        )
    assert exc.value.table == "orders"


def test_unknown_table_fails_closed():
    policy = _col_policy(column="org", value="x")
    has_column = has_column_factory({})  # nothing known -> None
    with pytest.raises(ForcedFilterError):
        _apply(
            "SELECT * FROM orders",
            dialect="sqlite",
            policy=policy,
            has_column=has_column,
        )


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO orders (id) VALUES (1)",
        "UPDATE orders SET amount = 0",
        "DELETE FROM orders WHERE id = 1",
    ],
)
def test_non_select_root_fails_closed(sql):
    policy = _col_policy(column="org", value="x")
    with pytest.raises(ForcedFilterError):
        _apply(sql, dialect="sqlite", policy=policy, has_column=ALWAYS)


def test_value_literal_is_injection_safe():
    policy = _col_policy(column="org", value="x' OR '1'='1")
    out = _apply(
        "SELECT * FROM orders", dialect="sqlite", policy=policy, has_column=ALWAYS
    )
    assert "WHERE org = 'x'' OR ''1''=''1'" in out
    reparsed = sqlglot.parse_one(out, dialect="sqlite")
    assert reparsed.find(exp.Or) is None


# ===========================================================================
# JoinFilterRuleset — structural classification + correlated EXISTS
# ===========================================================================


def _join_ruleset(**kw):
    base = dict(
        table="customers",
        column="organization_uuid",
        value="orgA",
        joins=[
            JoinFilterRule(
                target_table="orders",
                join_path=["orders.customer_id = customers.id"],
            )
        ],
    )
    base.update(kw)
    return JoinFilterRuleset(**base)


def _jpolicy(**kw):
    return SessionPolicy(ruleset=_join_ruleset(**kw))


def _exists_nodes(sql, dialect="sqlite"):
    return list(sqlglot.parse_one(sql, dialect=dialect).find_all(exp.Exists))


# -- anchor direct-wrap ------------------------------------------------------


def test_anchor_table_wrapped_directly():
    out = _apply(
        "SELECT * FROM customers",
        dialect="sqlite",
        policy=_jpolicy(),
        has_column=_boom_probe,  # never probed on the join path
    )
    assert out == _norm(
        "SELECT * FROM (SELECT * FROM customers "
        "WHERE organization_uuid = 'orgA') AS customers"
    )
    assert not _exists_nodes(out)


def test_anchor_list_value_emits_in():
    out = _apply(
        "SELECT * FROM customers",
        dialect="sqlite",
        policy=_jpolicy(value=["orgA", "orgB"]),
        has_column=_boom_probe,
    )
    assert "organization_uuid IN ('orgA', 'orgB')" in out


# -- target correlated EXISTS ------------------------------------------------


def test_target_emits_correlated_exists():
    out = _apply(
        "SELECT * FROM orders",
        dialect="sqlite",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    parsed = sqlglot.parse_one(out, dialect="sqlite")
    exists = list(parsed.find_all(exp.Exists))
    assert len(exists) == 1
    body = exists[0].this
    assert body.find(exp.Table).name == "customers"
    assert "organization_uuid = 'orgA'" in out
    assert "customer_id" in body.sql()
    assert parsed.find(exp.Join) is None  # semi-join, not an outer join
    assert out.rstrip().endswith("AS orders")


def test_both_path_orientations_emit_identical_sql():
    """A path written master-first produces the SAME SQL as target-first."""
    target_first = _jpolicy(
        joins=[
            JoinFilterRule(
                target_table="orders",
                join_path=["orders.customer_id = customers.id"],
            )
        ]
    )
    master_first = _jpolicy(
        joins=[
            JoinFilterRule(
                target_table="orders",
                join_path=["customers.id = orders.customer_id"],
            )
        ]
    )
    out_tf = _apply(
        "SELECT * FROM orders", dialect="sqlite", policy=target_first, has_column=_boom_probe
    )
    out_mf = _apply(
        "SELECT * FROM orders", dialect="sqlite", policy=master_first, has_column=_boom_probe
    )
    assert out_tf == out_mf


def test_multihop_terminal_on_anchor():
    rule = JoinFilterRule(
        target_table="line_items",
        join_path=[
            "line_items.order_id = orders.id",
            "orders.customer_id = customers.id",
        ],
    )
    out = _apply(
        "SELECT * FROM line_items",
        dialect="sqlite",
        policy=_jpolicy(joins=[rule]),
        has_column=_boom_probe,
    )
    body = _exists_nodes(out)[0].this
    assert body.find(exp.Join) is not None
    body_tables = {t.name for t in body.find_all(exp.Table)}
    assert body_tables == {"orders", "customers"}
    # terminal predicate lives on the anchor (customers), not the intermediate
    customers_tbl = next(t for t in body.find_all(exp.Table) if t.name == "customers")
    term = next(
        eq for eq in body.find_all(exp.EQ)
        if isinstance(eq.expression, exp.Literal) and eq.expression.this == "orgA"
    )
    assert term.this.table == customers_tbl.alias_or_name


# -- whitelist ---------------------------------------------------------------


def test_whitelisted_table_passed_through():
    out = _apply(
        "SELECT * FROM exchange_rates",
        dialect="sqlite",
        policy=_jpolicy(whitelist=["exchange_rates"]),
        has_column=_boom_probe,
    )
    assert out == _norm("SELECT * FROM exchange_rates")
    assert "WHERE" not in out.upper()
    assert not _exists_nodes(out)


def test_number_series_table_function_passed_through():
    sql = "SELECT i FROM RANGE(0, 5) AS _seq(i)"
    out = _apply(sql, dialect="duckdb", policy=_jpolicy(), has_column=_boom_probe)
    assert out == _norm(sql, dialect="duckdb")


def test_oracles_one_row_source_passed_through():
    sql = "SELECT LEVEL - 1 AS i FROM SYS.DUAL CONNECT BY LEVEL <= 5"
    out = _apply(sql, dialect="oracle", policy=_jpolicy(), has_column=_boom_probe)
    assert out == _norm(sql, dialect="oracle")


@pytest.mark.parametrize(("sql", "dialect"), [
    ('SELECT * FROM "SYS"."DUAL"', "oracle"),
    ("SELECT * FROM dual", "oracle"),
    ("SELECT * FROM other.sys.dual", "duckdb"),
    ("SELECT * FROM sys.dual", "duckdb"),
    ("SELECT * FROM SYS.DUAL", "postgres"),
])
def test_a_table_merely_named_like_the_one_row_source_fails_closed(sql, dialect):
    policy = _jpolicy()
    with pytest.raises(ForcedFilterError):
        _apply(sql, dialect=dialect, policy=policy, has_column=_boom_probe)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv('secret.csv')",
    "SELECT * FROM RANGE(0, (SELECT MAX(id) FROM secret_table)) AS _seq(i)",
])
def test_data_reading_table_function_fails_closed(sql):
    policy = _jpolicy()
    with pytest.raises(ForcedFilterError):
        _apply(sql, dialect="duckdb", policy=policy, has_column=_boom_probe)


# -- unlisted table fails closed ---------------------------------------------


def test_unlisted_table_fails_closed():
    policy = _jpolicy()
    with pytest.raises(ForcedFilterError) as exc:
        _apply(
            "SELECT * FROM secret_table",
            dialect="sqlite",
            policy=policy,
            has_column=_boom_probe,
        )
    assert exc.value.table == "secret_table"


def test_all_three_kinds_in_one_query():
    out = _apply(
        "SELECT * FROM orders o "
        "LEFT JOIN customers c ON c.id = o.customer_id "
        "LEFT JOIN exchange_rates r ON r.day = o.day",
        dialect="sqlite",
        policy=_jpolicy(whitelist=["exchange_rates"]),
        has_column=_boom_probe,
    )
    # orders -> EXISTS; customers -> direct wrap; exchange_rates -> passthrough
    assert len(_exists_nodes(out)) == 1
    assert "(SELECT * FROM customers WHERE organization_uuid = 'orgA') AS c" in out
    assert "exchange_rates" in out
    # exchange_rates is NOT wrapped (still a bare table ref on the right side)
    assert out.count("organization_uuid = 'orgA'") == 2  # anchor wrap + EXISTS


# -- diamond / self-join -----------------------------------------------------


def test_same_target_twice_each_gets_own_exists():
    out = _apply(
        "SELECT * FROM orders a JOIN orders b ON a.id = b.id",
        dialect="sqlite",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    parsed = sqlglot.parse_one(out, dialect="sqlite")
    assert len(list(parsed.find_all(exp.Exists))) == 2
    assert "AS a" in out
    assert "AS b" in out
    subqueries = [
        s for s in parsed.find_all(exp.Subquery) if s.this.find(exp.Exists) is not None
    ]
    assert len(subqueries) == 2
    for sub in subqueries:
        assert sub.this.find(exp.Table).name == "orders"
    assert parsed is not None  # re-parses cleanly


def test_user_sql_containing_rls_alias_still_isolated():
    """A user query referencing a table literally named _rls_src still gets its own
    fresh subquery scope, so the internal aliases never collide across wraps."""
    # _rls_src is unlisted -> fails closed (proves it is treated as a real,
    # user table, not confused with the internal wrapper alias).
    policy = _jpolicy()
    with pytest.raises(ForcedFilterError) as exc:
        _apply(
            "SELECT * FROM _rls_src",
            dialect="sqlite",
            policy=policy,
            has_column=_boom_probe,
        )
    assert exc.value.table == "_rls_src"


def test_target_named_like_internal_alias_no_collision():
    """A join target physically named ``_rls_src`` emits ``FROM _rls_src AS _rls_src``,
    which re-parses cleanly and still correlates the base row to the anchor."""
    ruleset = JoinFilterRuleset(
        table="customers",
        column="organization_uuid",
        value="orgA",
        joins=[
            JoinFilterRule(
                target_table="_rls_src",
                join_path=["_rls_src.customer_id = customers.id"],
            )
        ],
    )
    out = _apply(
        "SELECT * FROM _rls_src",
        dialect="sqlite",
        policy=SessionPolicy(ruleset=ruleset),
        has_column=_boom_probe,
    )
    parsed = sqlglot.parse_one(out, dialect="sqlite")  # re-parses cleanly
    assert len(list(parsed.find_all(exp.Exists))) == 1
    assert "organization_uuid = 'orgA'" in out
    assert out.rstrip().endswith("AS _rls_src")


def test_corrupted_ruleset_terminal_not_anchor_fails_closed():
    """A model_copy leaving a join's terminal short of the anchor fails closed at SQL
    generation rather than landing the tenant predicate on a non-anchor table."""
    good = SessionPolicy(ruleset=_join_ruleset())  # anchor=customers
    # Corrupting at the policy level skips both the SessionPolicy and the nested
    # ruleset validators that would otherwise reject this.
    corrupted_ruleset = good.ruleset.model_copy(update={"table": "different_anchor"})
    bad_policy = good.model_copy(update={"ruleset": corrupted_ruleset})
    with pytest.raises(ForcedFilterError) as exc:
        _apply(
            "SELECT * FROM orders",
            dialect="sqlite",
            policy=bad_policy,
            has_column=_boom_probe,
        )
    assert exc.value.table == "orders"
    assert exc.value.column == "organization_uuid"


def test_corrupted_join_path_valueerror_wrapped_as_forced_filter():
    """The ValueError from a target_table that is no longer a path endpoint surfaces
    as a fail-closed ForcedFilterError, not a raw ValueError."""
    good = SessionPolicy(ruleset=_join_ruleset())  # target orders -> customers
    # Break the path so orders is no longer an endpoint (target_table unchanged);
    # model_copy at each level skips validation.
    bad_rule = good.ruleset.joins[0].model_copy(
        update={"join_path": ("foo.a = customers.b",)}
    )
    bad_ruleset = good.ruleset.model_copy(update={"joins": (bad_rule,)})
    bad_policy = good.model_copy(update={"ruleset": bad_ruleset})
    with pytest.raises(ForcedFilterError) as exc:
        _apply(
            "SELECT * FROM orders",
            dialect="sqlite",
            policy=bad_policy,
            has_column=_boom_probe,
        )
    assert exc.value.table == "orders"


def test_corrupted_qualified_anchor_bare_terminal_fails_closed():
    """Dropping a qualified anchor's terminal to a bare name fails closed, since the
    boundary check is _reaches_anchor rather than plain name matching."""
    rule = JoinFilterRule(
        target_table="public.orders",
        join_path=["public.orders.customer_id = public.customers.id"],
    )
    good = SessionPolicy(
        ruleset=JoinFilterRuleset(
            table="public.customers", column="organization_uuid", value="orgA",
            joins=[rule],
        )
    )
    bad_rule = good.ruleset.joins[0].model_copy(
        update={"join_path": ("public.orders.customer_id = customers.id",)}
    )
    bad_ruleset = good.ruleset.model_copy(update={"joins": (bad_rule,)})
    bad_policy = good.model_copy(update={"ruleset": bad_ruleset})
    with pytest.raises(ForcedFilterError):
        _apply(
            "SELECT * FROM public.orders",
            dialect="postgres",
            policy=bad_policy,
            has_column=_boom_probe,
        )


def test_corrupted_anchor_as_intermediate_fails_closed():
    """An anchor smuggled in as an intermediate hop fails closed at the SQL boundary,
    because _build_exists re-runs the full per-rule validation, not just reachability."""
    good = SessionPolicy(ruleset=_join_ruleset())  # anchor customers, target orders
    # orders -> customers -> x -> customers: anchor 'customers' appears twice.
    bad_rule = good.ruleset.joins[0].model_copy(
        update={
            "join_path": (
                "orders.customer_id = customers.id",
                "customers.x = x.y",
                "x.z = customers.w",
            )
        }
    )
    bad_ruleset = good.ruleset.model_copy(update={"joins": (bad_rule,)})
    bad_policy = good.model_copy(update={"ruleset": bad_ruleset})
    with pytest.raises(ForcedFilterError):
        _apply(
            "SELECT * FROM orders",
            dialect="sqlite",
            policy=bad_policy,
            has_column=_boom_probe,
        )


def test_forced_filter_error_has_no_rule_name():
    """ForcedFilterError carries no rule_name param or attribute."""
    with pytest.raises(TypeError):
        ForcedFilterError("boom", rule_name="tenant")
    err = ForcedFilterError("boom", table="orders", column="org")
    assert not hasattr(err, "rule_name")


# -- joins=() anchor-only ----------------------------------------------------


def test_anchor_only_ruleset_anchor_passes():
    ruleset = JoinFilterRuleset(
        table="customers", column="organization_uuid", value="orgA",
        whitelist=["exchange_rates"],
    )
    policy = SessionPolicy(ruleset=ruleset)
    out = _apply(
        "SELECT * FROM customers", dialect="sqlite", policy=policy, has_column=_boom_probe
    )
    assert "organization_uuid = 'orgA'" in out
    assert not _exists_nodes(out)


def test_anchor_only_ruleset_whitelist_passes():
    ruleset = JoinFilterRuleset(
        table="customers", column="organization_uuid", value="orgA",
        whitelist=["exchange_rates"],
    )
    out = _apply(
        "SELECT * FROM exchange_rates",
        dialect="sqlite",
        policy=SessionPolicy(ruleset=ruleset),
        has_column=_boom_probe,
    )
    assert out == _norm("SELECT * FROM exchange_rates")


def test_anchor_only_ruleset_unlisted_fails():
    ruleset = JoinFilterRuleset(
        table="customers", column="organization_uuid", value="orgA",
    )
    policy = SessionPolicy(ruleset=ruleset)
    with pytest.raises(ForcedFilterError):
        _apply(
            "SELECT * FROM orders",
            dialect="sqlite",
            policy=policy,
            has_column=_boom_probe,
        )


# -- zero physical tables ----------------------------------------------------


def test_zero_physical_tables_passes():
    out = _apply(
        "SELECT 1", dialect="sqlite", policy=_jpolicy(), has_column=_boom_probe
    )
    assert _norm(out) == _norm("SELECT 1")


def test_cte_only_no_physical_table_passes():
    out = _apply(
        "WITH x AS (SELECT 1 AS n) SELECT * FROM x",
        dialect="sqlite",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    assert not _exists_nodes(out)


def test_cte_reading_physical_target_is_classified():
    """A physical target inside a CTE body is still wrapped with EXISTS."""
    out = _apply(
        "WITH x AS (SELECT * FROM orders) SELECT * FROM x",
        dialect="sqlite",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    assert len(_exists_nodes(out)) == 1


# -- table-identity matching -------------------------------------------------


def test_target_match_is_case_insensitive():
    out = _apply(
        "SELECT * FROM ORDERS",
        dialect="sqlite",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    assert len(_exists_nodes(out)) == 1


def test_bare_target_matches_any_schema():
    out = _apply(
        "SELECT * FROM public.orders",
        dialect="postgres",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    assert len(_exists_nodes(out, dialect="postgres")) == 1


# -- injection safety --------------------------------------------------------


def test_join_terminal_value_is_injection_safe():
    out = _apply(
        "SELECT * FROM orders",
        dialect="sqlite",
        policy=_jpolicy(value="x' OR '1'='1"),
        has_column=_boom_probe,
    )
    reparsed = sqlglot.parse_one(out, dialect="sqlite")
    body = next(iter(reparsed.find_all(exp.Exists))).this
    assert body.find(exp.Or) is None
    assert "'x'' OR ''1''=''1'" in out


# -- ClickHouse --------------------------------------------------------------


def test_clickhouse_join_emits_guarded_in_without_settings():
    out = _apply(
        "SELECT * FROM orders",
        dialect="clickhouse",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    parsed = sqlglot.parse_one(out, dialect="clickhouse")
    assert "allow_experimental_correlated_subqueries" not in out
    assert not parsed.args.get("settings")
    assert parsed.find(exp.Exists) is None
    assert any(node.args.get("query") is not None for node in parsed.find_all(exp.In))


_CH_SINGLE_HOP = (
    "SELECT * FROM (SELECT * FROM orders AS _rls_src WHERE _rls_src.customer_id GLOBAL IN "
    "(SELECT toNullable(_rls_j0.id) FROM customers AS _rls_j0 "
    "WHERE _rls_j0.id IS NOT NULL AND _rls_j0.organization_uuid = 'orgA')) AS orders"
)

_CH_MULTI_HOP = (
    "SELECT * FROM (SELECT * FROM line_items AS _rls_src WHERE _rls_src.order_id GLOBAL IN "
    "(SELECT toNullable(_rls_j0.id) FROM orders AS _rls_j0 "
    "GLOBAL INNER JOIN customers AS _rls_j1 ON _rls_j1.id = _rls_j0.customer_id "
    "WHERE _rls_j0.id IS NOT NULL AND _rls_j1.organization_uuid = 'orgA')) AS line_items"
)

_LINE_ITEMS_RULE = JoinFilterRule(
    target_table="line_items",
    join_path=("line_items.order_id = orders.id", "orders.customer_id = customers.id"),
)


def _ch(sql: str, policy: SessionPolicy) -> str:
    return _apply(
        sql, dialect="clickhouse", policy=policy, has_column=_boom_probe
    )


def test_clickhouse_single_hop_exact_shape():
    assert _ch("SELECT * FROM orders", _jpolicy()) == _norm(_CH_SINGLE_HOP, "clickhouse")


def test_clickhouse_multi_hop_exact_shape():
    out = _ch("SELECT * FROM line_items", _jpolicy(joins=[_LINE_ITEMS_RULE]))
    assert out == _norm(_CH_MULTI_HOP, "clickhouse")


class _GatedOnly(SqlDialect):
    correlated_subqueries_gated: bool = True


def test_in_takes_set_key_and_globalness_from_the_dialect():
    ruleset = _join_ruleset(joins=[_LINE_ITEMS_RULE])
    plain = _build_in(_LINE_ITEMS_RULE, ruleset=ruleset, sql_dialect=_GatedOnly())
    ch = _build_in(_LINE_ITEMS_RULE, ruleset=ruleset, sql_dialect=ClickhouseDialect())
    assert not plain.args.get("is_global")
    assert not any(j.args.get("global_") for j in plain.args["query"].this.args["joins"])
    assert isinstance(plain.args["query"].this.expressions[0], exp.Column)
    assert ch.args.get("is_global")
    assert all(j.args.get("global_") for j in ch.args["query"].this.args["joins"])
    assert ch.args["query"].this.expressions[0].sql(dialect="clickhouse") == "toNullable(_rls_j0.id)"


def test_clickhouse_multi_rule_each_target_gets_its_in():
    rules = [_join_ruleset().joins[0], _LINE_ITEMS_RULE]
    out = _ch(
        "SELECT * FROM orders o JOIN line_items li ON li.order_id = o.id",
        _jpolicy(joins=rules),
    )
    parsed = sqlglot.parse_one(out, dialect="clickhouse")
    semi = [node for node in parsed.find_all(exp.In) if node.args.get("query")]
    assert len(semi) == 2
    assert parsed.find(exp.Exists) is None
    assert out.count("organization_uuid = 'orgA'") == 2
    assert "AS o" in out
    assert "AS li" in out


def test_clickhouse_list_value_on_terminal_hop():
    out = _ch("SELECT * FROM orders", _jpolicy(value=["orgA", "orgB"]))
    assert "_rls_j0.organization_uuid IN ('orgA', 'orgB')" in out
    assert "allow_experimental_correlated_subqueries" not in out


def test_clickhouse_same_target_twice_each_gets_own_in():
    out = _ch("SELECT * FROM orders a JOIN orders b ON a.id = b.id", _jpolicy())
    parsed = sqlglot.parse_one(out, dialect="clickhouse")
    assert len([n for n in parsed.find_all(exp.In) if n.args.get("query")]) == 2
    assert parsed.find(exp.Exists) is None


def test_clickhouse_output_is_scope_closed_without_rls_correlation():
    for sql, policy in [
        ("SELECT * FROM orders", _jpolicy()),
        ("SELECT * FROM line_items", _jpolicy(joins=[_LINE_ITEMS_RULE])),
    ]:
        assert_scope_closed(_ch(sql, policy), dialect="clickhouse", allow_rls_correlation=False)


def test_clickhouse_anchor_whitelist_and_fail_closed_unchanged():
    policy = _jpolicy(whitelist=["exchange_rates"])
    assert _ch("SELECT * FROM customers", policy) == _norm(
        "SELECT * FROM (SELECT * FROM customers WHERE organization_uuid = 'orgA') AS customers",
        "clickhouse",
    )
    assert _ch("SELECT * FROM exchange_rates", policy) == _norm(
        "SELECT * FROM exchange_rates", "clickhouse"
    )
    with pytest.raises(ForcedFilterError) as exc:
        _ch("SELECT * FROM secret_table", policy)
    assert exc.value.table == "secret_table"


def test_clickhouse_join_terminal_value_is_injection_safe():
    out = _ch("SELECT * FROM orders", _jpolicy(value="x' OR '1'='1"))
    assert sqlglot.parse_one(out, dialect="clickhouse").find(exp.Or) is None
    assert "'x'' OR ''1''=''1'" in out


_EXISTS_SINGLE_HOP = (
    "SELECT * FROM (SELECT * FROM orders AS _rls_src WHERE EXISTS(SELECT 1 FROM customers "
    "AS _rls_j0 WHERE _rls_j0.id = _rls_src.customer_id AND _rls_j0.organization_uuid = "
    "'orgA')) AS orders"
)

_EXISTS_MULTI_HOP = (
    "SELECT * FROM (SELECT * FROM line_items AS _rls_src WHERE EXISTS(SELECT 1 FROM orders "
    "AS _rls_j0 INNER JOIN customers AS _rls_j1 ON _rls_j1.id = _rls_j0.customer_id WHERE "
    "_rls_j0.id = _rls_src.order_id AND _rls_j1.organization_uuid = 'orgA')) AS line_items"
)


@pytest.mark.parametrize("dialect", ["postgres", "duckdb"])
def test_other_dialects_keep_correlated_exists_byte_for_byte(dialect):
    policy = _jpolicy(joins=[_join_ruleset().joins[0], _LINE_ITEMS_RULE])
    for sql, expected in [
        ("SELECT * FROM orders", _EXISTS_SINGLE_HOP),
        ("SELECT * FROM line_items", _EXISTS_MULTI_HOP),
    ]:
        out = _apply(sql, dialect=dialect, policy=policy, has_column=_boom_probe)
        assert out == expected


def test_clickhouse_correlated_setting_forced_on_when_disabled():
    ast = sqlglot.parse_one(
        "SELECT * FROM t SETTINGS allow_experimental_correlated_subqueries = 0",
        dialect="clickhouse",
    )
    _attach_ch_correlated_setting(ast)
    out = ast.sql(dialect="clickhouse")
    assert "allow_experimental_correlated_subqueries = 1" in out
    assert out.count("SETTINGS") == 1


def test_non_clickhouse_join_no_settings():
    out = _apply(
        "SELECT * FROM orders",
        dialect="sqlite",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    assert "allow_experimental_correlated_subqueries" not in out


def test_clickhouse_column_only_does_not_append_settings():
    out = _apply(
        "SELECT * FROM orders",
        dialect="clickhouse",
        policy=_col_policy(column="organization_uuid", value="orgA"),
        has_column=ALWAYS,
    )
    assert "allow_experimental_correlated_subqueries" not in out


def test_clickhouse_anchor_only_no_settings():
    """An anchor-only join ruleset (no EXISTS emitted) attaches no CH setting."""
    out = _apply(
        "SELECT * FROM customers",
        dialect="clickhouse",
        policy=_jpolicy(),
        has_column=_boom_probe,
    )
    assert "allow_experimental_correlated_subqueries" not in out
