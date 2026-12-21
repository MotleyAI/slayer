"""MariaDB's own SQL for what its engine rejects or computes inexactly (spec: sql/statement-assembly › A MariaDB
server returns what a MySQL server returns; queries/regex; queries/scalar-functions)."""

from __future__ import annotations

import re
from decimal import Decimal
from typing import Any, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import UnsupportedServerFunctionError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.sql.dialects.base import NUMBER_TEXT_PATTERN
from slayer.sql.dialects.mysql import MariadbDialect, MysqlDialect
from slayer.sql.physical_tables import physical_tables
from slayer.storage.sqlite_conn import open_connection
from slayer.engine.cache import QueryCache
from tests._dev2015_fixtures import DS_GRANULARITIES, TWO_FACTS, spine_datasets, spine_td
from tests._dev2101_fixtures import emit
from tests._dev2120_fixtures import emit_lib, lib_dataset, lib_query, patch_profile
from tests._engine_helpers import _engine_generate
from tests._time_points_fixtures import PinnedClock

#: Words MariaDB 10.6 / 11.8 reserve that MySQL 8.0 does not (probed: an unquoted alias fails on the server).
MARIADB_RESERVED = (
    "delete_domain_id", "do_domain_ids", "ignore_domain_ids", "master_demote_to_replica", "master_demote_to_slave",
    "page_checksum", "parse_vcol_expr", "portion", "ref_system_id", "sql_after_gtids", "sql_before_gtids",
    "stats_auto_recalc", "stats_persistent", "stats_sample_pages", "vector",
)
_STATISTICS = {"STDDEV_POP", "STDDEV_SAMP", "VAR_POP", "VAR_SAMP", "STDDEV", "VARIANCE", "STD"}
_STAT_NODES = (exp.Stddev, exp.StddevPop, exp.StddevSamp, exp.Variance, exp.VariancePop)


async def _mariadb(*dims: Any, **kw: Any) -> str:
    return await emit_lib(lib_query(*dims, **kw), dialect="mariadb")


async def _emit(query: dict[str, Any], *, dialect: str = "mariadb") -> str:
    return await emit_lib(SlayerQuery.model_validate({"population": "lib", **query}), dialect=dialect)


def _tree(sql: str) -> exp.Expr:
    return sqlglot.parse_one(sql, read="mysql")


def _text(node: Optional[exp.Expr]) -> Optional[str]:
    return node.this if isinstance(node, exp.Literal) and node.is_string else None


def _is_match(node: exp.Expr) -> bool:
    """``REGEXP_INSTR(x, p) > 0``: MariaDB's match test."""
    return isinstance(node, exp.GT) and isinstance(node.this, exp.RegexpInstr) and node.expression.sql() == "0"


def _like_patterns(tree: exp.Expr) -> list[Optional[str]]:
    return [_text(node.this.expression) for node in tree.find_all(exp.GT) if _is_match(node)]


def _set_args(node: exp.Expr) -> set[str]:
    return {k for k, v in node.args.items() if v is not None and v != []}


# --------------------------------------------------------------------------- #
# Regex: PCRE through REGEXP_INSTR, REGEXP_SUBSTR and REGEXP_REPLACE
# --------------------------------------------------------------------------- #
class TestRegexMatch:
    @pytest.mark.parametrize(("expr", "pattern"), [
        ("regexp_like(lib.word, '^paid$')", "(?s-i)^paid\\z"),
        ("regexp_like(lib.word, '^paid$', 'i')", "(?si)^paid\\z"),
        ("lib.word ~ '^ad'", "(?s-i)^ad"),
        ("lib.word ~* '^ad'", "(?si)^ad"),
        ("regexp_like(lib.code, '^ab\\n?$')", "(?s-i)^ab\n?\\z"),
    ])
    async def test_a_match_is_regexp_with_inline_flags(self, expr: str, pattern: str) -> None:
        sql = await _mariadb(filters=[expr])
        assert "REGEXP_LIKE" not in sql.upper(), sql
        assert _like_patterns(_tree(sql)) == [pattern], sql

    @pytest.mark.parametrize("expr", ["lib.word !~ '^ad'", "lib.word !~* '^ad'"])
    async def test_a_negated_match_is_not_regexp(self, expr: str) -> None:
        tree = _tree(await _mariadb(filters=[expr]))
        [match] = [node for node in tree.find_all(exp.GT) if _is_match(node)]
        assert match.find_ancestor(exp.Not) is not None, tree.sql("mysql")

    async def test_case_insensitivity_is_the_inline_flag_never_a_folded_operand(self) -> None:
        sql = await _mariadb(filters=["regexp_like(lib.word, 'ä', 'i')"])
        assert not re.search(r"\b(LOWER|UPPER|LCASE|UCASE)\s*\(", sql, flags=re.I), sql
        assert _like_patterns(_tree(sql)) == ["(?si)ä"], sql

    async def test_the_end_anchor_never_matches_before_a_trailing_newline(self) -> None:
        [pattern] = _like_patterns(_tree(await _mariadb(filters=["regexp_like(lib.code, '^ab$|^a1$')"])))
        assert pattern is not None
        assert "$" not in pattern, pattern
        assert pattern.count("\\z") == 2, pattern


class TestRegexExtract:
    async def test_the_whole_match_is_null_on_no_match(self) -> None:
        tree = _tree(await _mariadb("regexp_extract(lib.code, '[a-z]+')"))
        [case] = [c for c in tree.find_all(exp.Case) if c.find(exp.RegexpSubstr)]
        [branch] = case.args["ifs"]
        assert _is_match(branch.this), case.sql("mysql")
        assert _text(branch.this.this.expression) == "(?s-i)[a-z]+", case.sql("mysql")
        assert isinstance(branch.args["true"], exp.RegexpSubstr), case.sql("mysql")
        assert _set_args(branch.args["true"]) == {"this", "expression"}, case.sql("mysql")
        assert _text(branch.args["true"].expression) == "(?s-i)[a-z]+"
        assert case.args.get("default") is None, case.sql("mysql")

    async def test_a_group_is_read_from_the_whole_value_by_a_spanning_replace(self) -> None:
        tree = _tree(await _mariadb("regexp_extract(lib.tag, '@(.+)$', 1)"))
        [case] = [c for c in tree.find_all(exp.Case) if c.find(exp.RegexpReplace)]
        group = case.args["ifs"][0].args["true"]
        assert isinstance(group, exp.RegexpReplace), case.sql("mysql")
        assert _set_args(group) == {"this", "expression", "replacement"}, case.sql("mysql")
        assert isinstance(group.this, exp.Column), case.sql("mysql")
        spanning = _text(group.expression)
        assert spanning is not None, spanning
        assert spanning.startswith("(?s-i)^.*?(?:"), spanning
        assert spanning.endswith(").*\\z"), spanning
        assert _text(group.args["replacement"]) == "\\1"

    async def test_mysql_reads_a_group_from_the_whole_value(self) -> None:
        tree = _tree(await emit_lib(lib_query("regexp_extract(lib.tag, '@(.+)$', 1)"), dialect="mysql"))
        [read] = list(tree.find_all(exp.RegexpReplace))
        assert isinstance(read.this, exp.Column), read.sql("mysql")
        spanning = _text(read.expression)
        assert spanning is not None, spanning
        assert spanning.startswith("(?s)^.*?(?:"), spanning
        assert spanning.endswith(").*\\z"), spanning
        case = read.find_ancestor(exp.Case)
        assert case is not None, tree.sql("mysql")
        guard = case.args["ifs"][0].this
        assert isinstance(guard, exp.Not), case.sql("mysql")
        assert isinstance(guard.this, exp.Is), case.sql("mysql")
        assert isinstance(guard.this.this, exp.RegexpSubstr), case.sql("mysql")

    @pytest.mark.parametrize("expr", [
        "regexp_extract(lib.code, '(x)?b', 1)", "regexp_extract(lib.code, 'x*')",
        "regexp_extract(lib.s, '(\\w+) (\\w+)', 2)",
    ], ids=["absent-group", "zero-length", "several-captures"])
    async def test_every_extract_shape_renders(self, expr: str) -> None:
        sql = await _mariadb(expr)
        assert "REGEXP_LIKE" not in sql.upper(), sql
        assert "REGEXP_INSTR" in sql.upper(), sql


class TestRegexReplace:
    @pytest.mark.parametrize(("expr", "pattern", "replacement"), [
        ("regexp_replace(lib.tag, '[^0-9]', '')", "(?s-i)[^0-9]", ""),
        ("regexp_replace(lib.s, '(\\w+) (\\w+)', '\\2, \\1')", "(?s-i)([A-Za-z0-9_]+) ([A-Za-z0-9_]+)", "\\2, \\1"),
        ("regexp_replace(lib.tag, 'USD', '$ & co')", "(?s-i)USD", "$ & co"),
        ("regexp_replace(lib.word, ':', '\\\\')", "(?s-i):", "\\\\"),
        ("regexp_replace(lib.word, 'a', 'X', 'i')", "(?si)a", "X"),
    ], ids=["every-match", "groups", "literal-dollar-amp", "backslash", "flag-i"])
    async def test_three_argument_replace(self, expr: str, pattern: str, replacement: str) -> None:
        tree = _tree(await _mariadb(expr))
        [node] = list(tree.find_all(exp.RegexpReplace))
        assert _set_args(node) == {"this", "expression", "replacement"}, node.sql("mysql")
        assert (_text(node.expression), _text(node.args["replacement"])) == (pattern, replacement)


@pytest.mark.parametrize("expr", ["regexp_count(lib.code, 'a')", "REGEXP_COUNT(lib.word, 'a', 'i')"])
async def test_regexp_count_is_refused_naming_mariadb(expr: str) -> None:
    with pytest.raises(UnsupportedServerFunctionError, match="(?s)regexp_count.*MariaDB|MariaDB.*regexp_count"):
        await _mariadb(expr)


# --------------------------------------------------------------------------- #
# Numeric TRY_CAST and text-to-number coercion
# --------------------------------------------------------------------------- #
def _python_regex(pattern: str) -> re.Pattern[str]:
    """A guard pattern as Python ``re`` (POSIX space class, ``\\z``, the cleared case flag)."""
    text = pattern.replace("[[:space:]]", "\\s").replace("(?s-i)", "(?s)").replace("\\z", "\\Z")
    return re.compile(text)


def _guards(tree: exp.Expr) -> list[re.Pattern[str]]:
    found = [p for p in _like_patterns(tree) if p is not None]
    assert found, tree.sql("mysql")
    return [_python_regex(p) for p in found]


def _accepted(guards: list[re.Pattern[str]], text: str) -> bool:
    return all(g.search(text) for g in guards)


class TestNumericTryCast:
    @pytest.mark.parametrize("expr", [
        "TRY_CAST(lib.num_txt AS INT)", "TRY_CAST(lib.num_txt AS BIGINT)", "TRY_CAST(lib.num_txt AS DOUBLE)",
        "TRY_CAST(lib.num_txt AS DECIMAL(5, 2))", "lib.num_txt * 2",
    ])
    async def test_the_grammar_guard_is_regexp(self, expr: str) -> None:
        sql = await _mariadb(expr)
        assert "REGEXP_LIKE" not in sql.upper(), sql
        assert "REGEXP_INSTR(" in sql.upper(), sql

    async def test_a_number_guard_is_the_number_grammar(self) -> None:
        tree = _tree(await _mariadb("TRY_CAST(lib.num_txt AS DOUBLE)"))
        assert NUMBER_TEXT_PATTERN in _like_patterns(tree), tree.sql("mysql")

    @pytest.mark.parametrize(("text", "number", "integer"), [
        (" 12 ", True, True), ("+1", True, True), ("-1", True, True), ("1.5", True, False), (".5", True, False),
        ("1e3", True, False), ("-2.5E-2", True, False), ("12abc", False, False), ("", False, False),
        (" ", False, False), ("1 2", False, False),
    ])
    async def test_the_guards_accept_exactly_the_number_texts(self, text: str, number: bool, integer: bool) -> None:
        doubles = _guards(_tree(await _mariadb("TRY_CAST(lib.num_txt AS DOUBLE)")))
        integers = _guards(_tree(await _mariadb("TRY_CAST(lib.num_txt AS BIGINT)")))
        assert (_accepted(doubles, text), _accepted(integers, text)) == (number, integer)

    @pytest.mark.parametrize(("target", "low", "high"), [
        ("SMALLINT", -2 ** 15, 2 ** 15 - 1), ("INT", -2 ** 31, 2 ** 31 - 1), ("BIGINT", -2 ** 63, 2 ** 63 - 1),
    ])
    async def test_an_integer_target_is_range_checked(self, target: str, low: int, high: int) -> None:
        tree = _tree(await _mariadb(f"TRY_CAST(lib.num_txt AS {target})"))
        bounds = {(int(b.args["low"].to_py()), int(b.args["high"].to_py())) for b in tree.find_all(exp.Between)}
        assert (low, high) in bounds, tree.sql("mysql")
        assert not low <= int(Decimal("99999999999999999999")) <= high
        assert not low <= int(Decimal("-99999999999999999999")) <= high

    async def test_a_decimal_target_is_precision_checked(self) -> None:
        sql = await _mariadb("TRY_CAST(lib.num_txt AS DECIMAL(5, 2))")
        assert re.search(r"ABS\(CAST\(.+ AS DECIMAL\(65, 2\)\)\) < 1000\b", sql, flags=re.S), sql

    @pytest.mark.parametrize("expr", ["lib.num_txt > 100", "lib.num_txt IN (1, 2)", "lib.num_txt BETWEEN 1 AND 10"])
    async def test_text_to_number_coercion_runs(self, expr: str) -> None:
        sql = await _mariadb(filters=[expr])
        assert NUMBER_TEXT_PATTERN in _like_patterns(_tree(sql)), sql


# --------------------------------------------------------------------------- #
# json_value
# --------------------------------------------------------------------------- #
def _json_type_literals(tree: exp.Expr) -> set[str]:
    """String literals compared with a ``JSON_TYPE`` call."""
    out: set[str] = set()
    for node in tree.find_all(exp.EQ, exp.In):
        if "JSON_TYPE" not in node.this.sql("mysql").upper():
            continue
        operands = [node.args.get("expression"), *(node.args.get("expressions") or [])]
        out |= {t for o in operands if (t := _text(o)) is not None}
    return out


class TestJsonValue:
    @pytest.mark.parametrize("expr", [
        "json_value(lib.payload, '$.ok')", "lib.payload ->> 'ok'", "json_extract(lib.payload, '$.ok')",
        "json_extract_scalar(lib.payload, '$.ok')", "json_value(lib.payload, '$.ok' RETURNING TEXT)",
    ])
    async def test_a_json_boolean_reads_as_true_or_false(self, expr: str) -> None:
        tree = _tree(await _mariadb(expr))
        literals = {_text(lit) for lit in tree.find_all(exp.Literal)}
        assert {"true", "false"} <= literals, tree.sql("mysql")
        assert "BOOLEAN" in _json_type_literals(tree), tree.sql("mysql")

    @pytest.mark.parametrize("target", ["INT", "DOUBLE", "BOOLEAN", "TEXT", "DATE", "TIMESTAMP"])
    async def test_returning_uses_mariadbs_type_names(self, target: str) -> None:
        tree = _tree(await _mariadb(f"json_value(lib.doc, '$.v' RETURNING {target})"))
        assert "DECIMAL" not in _json_type_literals(tree), tree.sql("mysql")

    @pytest.mark.parametrize("expr", [
        "json_value(lib.payload, '$.a.b')", "lib.payload -> 'a' -> 0 ->> 'b'",
        "json_value(lib.payload, '$.items[1].\"unit price\"')", "jsonb_extract_path_text(lib.payload, 'a', 'b')",
    ])
    async def test_every_spelling_renders_without_a_json_cast(self, expr: str) -> None:
        sql = await _mariadb(expr)
        assert not re.search(r"AS\s+JSON\b", sql, flags=re.I), sql
        assert "JSON_VALUE" in sql.upper(), sql


# --------------------------------------------------------------------------- #
# LAG / LEAD with a default
# --------------------------------------------------------------------------- #
_OFFSETS = (exp.Lag, exp.Lead)


def _window_frame(window: exp.Window) -> str:
    """A window's partition, order and frame, without its function."""
    bare = window.copy()
    bare.set("this", exp.Literal.number(0))
    return bare.sql("mysql")


class TestOffsetDefault:
    @pytest.mark.parametrize(("expr", "offset", "default"), [
        ("LAG(lib.x, 1, 0) OVER (ORDER BY lib.id)", 1, "0"),
        ("LEAD(lib.x, 2, -1) OVER (PARTITION BY lib.tag ORDER BY lib.id)", 2, "-1"),
        ("LAG(lib.word, 1, 'none') OVER (ORDER BY lib.id)", 1, "'none'"),
    ])
    async def test_a_default_is_a_case_over_the_same_window(self, expr: str, offset: int, default: str) -> None:
        tree = _tree(await _mariadb(expr))
        calls = [w for w in tree.find_all(exp.Window) if isinstance(w.this, _OFFSETS)]
        assert calls, tree.sql("mysql")
        assert not [w for w in calls if w.this.args.get("default") is not None], tree.sql("mysql")
        [case] = [c for c in tree.find_all(exp.Case) if c.find(exp.Window)]
        [branch] = case.args["ifs"]
        probe, read = branch.this, case.args["default"]
        assert isinstance(probe, exp.Is), case.sql("mysql")
        assert isinstance(probe.expression, exp.Null), case.sql("mysql")
        assert isinstance(probe.this, exp.Window), case.sql("mysql")
        assert isinstance(read, exp.Window), case.sql("mysql")
        assert probe.this.this.this.sql("mysql") == "1", case.sql("mysql")
        assert int(probe.this.this.args["offset"].to_py()) == int(read.this.args["offset"].to_py()) == offset
        assert branch.args["true"].sql("mysql") == default
        assert _window_frame(probe.this) == _window_frame(read), case.sql("mysql")

    async def test_an_offset_without_a_default_is_unchanged(self) -> None:
        expr = "LAG(lib.x, 1) OVER (ORDER BY lib.id)"
        assert await _mariadb(expr) == await emit_lib(lib_query(expr), dialect="mysql")

    async def test_mysql_keeps_the_three_argument_form(self) -> None:
        tree = _tree(await emit_lib(lib_query("LAG(lib.x, 1, 0) OVER (ORDER BY lib.id)"), dialect="mysql"))
        assert [w for w in tree.find_all(exp.Lag) if w.args.get("default") is not None], tree.sql("mysql")


# --------------------------------------------------------------------------- #
# The NULL key of an aggregate alias
# --------------------------------------------------------------------------- #
def _null_keys(sql: str) -> list[exp.Expr]:
    """The operands of the ``CASE WHEN … IS NULL`` ORDER BY keys."""
    keys = [o.this for order in _tree(sql).find_all(exp.Order) for o in order.expressions]
    return [k.args["ifs"][0].this.this for k in keys if isinstance(k, exp.Case) and isinstance(k.args["ifs"][0].this, exp.Is)]


def _ordered(field: str, direction: str, nulls: str) -> dict[str, Any]:
    return {"dimensions": ["lib.tag"], "metrics": [{"metric": "sum(lib.d)", "alias": "s"}],
            "order": [{"field": field, "direction": direction, "nulls": nulls}]}


class TestAggregateNullKey:
    @pytest.mark.parametrize(("direction", "nulls"), [("asc", "last"), ("desc", "first")])
    async def test_the_null_key_repeats_the_aggregate(self, direction: str, nulls: str) -> None:
        sql = await _emit(_ordered("sum(lib.d)", direction, nulls))
        [operand] = _null_keys(sql)
        assert isinstance(operand, exp.Sum), sql
        plain = [o.this for order in _tree(sql).find_all(exp.Order) for o in order.expressions
                 if not isinstance(o.this, exp.Case)]
        assert [p.name for p in plain] == ["s"], sql

    @pytest.mark.parametrize("metric", ["var_pop(lib.d)", "var_samp(lib.d)", "corr(lib.d, lib.e)"])
    async def test_the_null_key_repeats_a_statistic(self, metric: str) -> None:
        sql = await _emit({"dimensions": ["lib.tag"], "metrics": [{"metric": metric, "alias": "v"}],
                           "order": [{"field": metric, "direction": "asc", "nulls": "last"}]})
        [operand] = _null_keys(sql)
        assert not isinstance(operand, exp.Column), sql
        [projection] = [p for p in _tree(sql).expressions if p.alias_or_name == "v"]
        assert operand == projection.this, sql

    async def test_a_dimension_null_key_keeps_its_column(self) -> None:
        [operand] = _null_keys(await _emit(_ordered("lib.tag", "asc", "last")))
        assert isinstance(operand, exp.Column), operand.sql("mysql")

    async def test_mysql_keeps_the_alias(self) -> None:
        [operand] = _null_keys(await _emit(_ordered("sum(lib.d)", "asc", "last"), dialect="mysql"))
        assert isinstance(operand, exp.Column), operand.sql("mysql")
        assert operand.name == "s", operand.sql("mysql")


# --------------------------------------------------------------------------- #
# The variance family over DOUBLE
# --------------------------------------------------------------------------- #
def _statistics(tree: exp.Expr) -> list[exp.Expr]:
    found: list[exp.Expr] = list(tree.find_all(*_STAT_NODES))
    found += [n for n in tree.find_all(exp.Anonymous) if str(n.this).upper() in _STATISTICS]
    return found


def _argument(node: exp.Expr) -> exp.Expr:
    return node.expressions[0] if isinstance(node, exp.Anonymous) else node.this


def _is_double(node: exp.Expr) -> bool:
    return isinstance(node, exp.Cast) and node.to.is_type(exp.DataType.Type.DOUBLE)


_VARIANCE_METRICS = ["stddev_pop", "stddev_samp", "stddev", "var_pop", "var_samp", "variance"]


class TestVarianceOverDouble:
    @pytest.mark.parametrize("fn", _VARIANCE_METRICS)
    async def test_an_aggregate_reads_its_input_as_double(self, fn: str) -> None:
        tree = _tree(await _emit({"metrics": [{"metric": f"{fn}(lib.d)", "alias": "v"}]}))
        stats = _statistics(tree)
        assert stats, tree.sql("mysql")
        assert all(_is_double(_argument(s)) for s in stats), tree.sql("mysql")

    @pytest.mark.parametrize("fn", ["corr", "covar_pop", "covar_samp"])
    async def test_the_decomposition_reads_its_inputs_as_double(self, fn: str) -> None:
        tree = _tree(await _emit({"metrics": [{"metric": f"{fn}(lib.d, lib.e)", "alias": "v"}]}))
        stats = _statistics(tree)
        assert stats, tree.sql("mysql")
        assert all(_is_double(_argument(s)) for s in stats), tree.sql("mysql")

    @pytest.mark.parametrize("fn", ["VAR_POP", "STDDEV_SAMP", "VARIANCE"])
    async def test_a_window_reads_its_input_as_double(self, fn: str) -> None:
        tree = _tree(await _mariadb(f"{fn}(lib.d) OVER (PARTITION BY lib.tag)"))
        stats = _statistics(tree)
        assert stats, tree.sql("mysql")
        assert all(_is_double(_argument(s)) for s in stats), tree.sql("mysql")

    async def test_mysql_reads_an_exact_numeric_as_it_is(self) -> None:
        tree = _tree(await _emit({"metrics": [{"metric": "var_pop(lib.d)", "alias": "v"}]}, dialect="mysql"))
        assert not [s for s in _statistics(tree) if _is_double(_argument(s))], tree.sql("mysql")


# --------------------------------------------------------------------------- #
# A non-recursive integer sequence
# --------------------------------------------------------------------------- #
def _run_on_sqlite(select: exp.Select) -> list[int]:
    with open_connection(":memory:") as connection:
        return sorted(int(row[0]) for row in connection.execute(select.sql(dialect="sqlite")).fetchall())


class TestIntegerSequence:
    @pytest.mark.parametrize("size", [1, 10, 1000, 1001, 35_136])
    def test_the_sequence_is_every_integer_below_its_size(self, size: int) -> None:
        select = MariadbDialect().build_integer_sequence(size=size)
        assert "RECURSIVE" not in select.sql(dialect="mysql").upper()
        assert _run_on_sqlite(select) == list(range(size))

    def test_no_recursion_setting_is_attached(self) -> None:
        statement = exp.select("1")
        MariadbDialect().attach_sequence_setting(statement, size=35_136)
        assert statement.args.get("hint") is None

    @pytest.mark.parametrize("granularity", ["month", "quarter_hour"])
    async def test_a_spine_carries_no_recursion(self, granularity: str) -> None:
        models = spine_datasets()
        query = SlayerQuery.model_validate({"metrics": TWO_FACTS, "time_dimensions": [spine_td(granularity=granularity)]})
        sql = await _engine_generate(query=query, dataset=models[0], extra_datasets=models[1:], dialect="mariadb",
                                     validate=False, clock=PinnedClock(), datasource_fields=DS_GRANULARITIES)
        assert not re.search(r"RECURSIVE|SET_VAR|cte_max_recursion_depth", sql, flags=re.I), sql

    def test_the_sequence_is_no_table_for_cache_refresh(self) -> None:
        sequence = MariadbDialect().build_integer_sequence(size=4)
        statement = exp.select("*").from_(sequence.subquery("_seq")).join(exp.to_table("orders"), join_type="cross")
        tables = [
            QueryCache._normalize_table_expr(t, "mysql")
            for t in physical_tables(statement, sql_dialect=MariadbDialect())
        ]
        assert [t[2].casefold() for t in tables] == ["orders"]

    def test_mysql_keeps_its_recursive_sequence(self) -> None:
        statement = exp.select("1")
        MysqlDialect().attach_sequence_setting(statement, size=2000)
        assert "cte_max_recursion_depth" in statement.sql(dialect="mysql")


# --------------------------------------------------------------------------- #
# Version: set operations alone
# --------------------------------------------------------------------------- #
def _set_query(operation: str) -> list[SlayerQuery | dict]:
    stage = {"population": "lib", "dimensions": ["lib.id", "lib.word"], "distinct_dimension_values": False}
    return [{"name": "a", **stage}, {"name": "b", **stage, "filters": ["lib.id > 0"]},
            {"name": "u", "operation": operation, "all": True, "inputs": ["a", "b"]}]


class TestVersionGates:
    @pytest.mark.parametrize("operation", [("intersect", exp.Intersect), ("except", exp.Except)], ids=["intersect", "except"])
    @pytest.mark.parametrize(("version", "native"), [
        ((10, 4, 34), False), ((10, 5, 0), True), ((10, 11, 6), True), ((11, 8, 2), True), (None, False),
    ], ids=["10.4", "10.5", "10.11", "11.8", "unreadable"])
    async def test_all_set_operations_are_native_from_10_5(
        self, monkeypatch: pytest.MonkeyPatch, operation: tuple[str, type[exp.Expr]],
        version: Optional[tuple[int, int, int]], native: bool,
    ) -> None:
        name, node = operation
        calls = patch_profile(monkeypatch, version=version)
        sql = await emit(_set_query(name), dialect="mariadb", datasets=[lib_dataset()])
        tree = _tree(sql)
        assert any(n.args.get("distinct") is False for n in tree.find_all(node)) is native, sql
        assert calls == [1]

    @pytest.mark.parametrize("expr", [
        "regexp_like(lib.word, '^a')", "regexp_extract(lib.word, 'a(d)', 1)", "regexp_replace(lib.word, 'a', 'b')",
        "TRY_CAST(lib.num_txt AS INT)", "lib.num_txt > 100", "json_value(lib.payload, '$.ok')",
    ])
    @pytest.mark.parametrize("version", [None, (5, 5, 0), (10, 0, 0), (11, 8, 2)], ids=["unreadable", "5.5", "10.0", "11.8"])
    async def test_no_other_construct_reads_the_version(
        self, monkeypatch: pytest.MonkeyPatch, expr: str, version: Optional[tuple[int, int, int]],
    ) -> None:
        calls = patch_profile(monkeypatch, version=version)
        await _mariadb(expr)
        assert calls == []


# --------------------------------------------------------------------------- #
# Reserved words
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", ["mysql", "mariadb"])
@pytest.mark.parametrize("word", MARIADB_RESERVED)
async def test_a_mariadb_reserved_word_is_quoted(word: str, dialect: str) -> None:
    kw = SlayerDataset(name="kw", source="kw", data_source="test", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name=word, datatype=DataType.STRING)])
    query = SlayerQuery.model_validate({"population": "kw", "dimensions": [f"kw.{word}"]})
    sql = await emit(query, dialect=dialect, datasets=[kw])
    assert f"kw.`{word}`" in sql, sql
