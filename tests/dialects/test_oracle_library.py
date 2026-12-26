"""Oracle translates the whole portable library, its empty string read as NULL (spec: queries/scalar-functions › Every
dialect translates a library function or refuses it; Oracle has no empty string; queries/exact-decimals)."""

from __future__ import annotations

import re

import pytest
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.core.errors import ListTypeError, ScalarArgumentError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.regex_pattern import parse_regex
from slayer.sql.dialects import get_dialect
from slayer.sql.dialects.base import PORTABLE_LIBRARY
from slayer.sql.dialects.patterns import ORACLE, emit_regex
from tests._dev2101_fixtures import emit
from tests._dev2120_fixtures import emit_lib, lib_dataset, lib_query
from tests._dev2137_fixtures import all_datasets
from tests._exact_decimal_fixtures import emit as emit_big
from tests._exact_decimal_fixtures import m as big_metric
from tests._exact_decimal_fixtures import q as big_query
from tests._name_encoding import encoded_sql
from tests._oracle_emission import at_release, calls, oracle_tree, projection


@pytest.fixture(autouse=True)
def _unknown_server(monkeypatch: pytest.MonkeyPatch) -> None:
    at_release(monkeypatch, None)


async def _tree(expression: str) -> Expression:
    return oracle_tree(await emit_lib(lib_query(expression), dialect="oracle"))


def _is_column(node: Expression, name: str) -> bool:
    return isinstance(node, exp.Column) and node.name.lower() == name


def test_oracle_declares_the_whole_library() -> None:
    assert get_dialect("oracle").library_functions == PORTABLE_LIBRARY


# --------------------------------------------------------------------------- #
# Translations
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("expression", [
    "TRY_CAST(lib.code AS INT)", "TRY_CAST(lib.num_txt AS BIGINT)", "TRY_CAST(lib.num_txt AS SMALLINT)",
    "TRY_CAST(lib.x AS INT)", "TRY_CAST(lib.num_txt AS DOUBLE)", "TRY_CAST(lib.num_txt AS DECIMAL(10, 2))",
    "TRY_CAST(lib.code AS DATE)", "TRY_CAST(lib.code AS TIMESTAMP)",
])
async def test_try_cast_emits(expression: str) -> None:
    await _tree(expression)


@pytest.mark.parametrize("target", ["DOUBLE", "DECIMAL(10, 2)"])
async def test_a_non_integer_try_cast_reads_null_on_a_conversion_error(target: str) -> None:
    tree = await _tree(f"TRY_CAST(lib.num_txt AS {target})")
    assert [c for c in tree.find_all(exp.Cast) if isinstance(c.args.get("default"), exp.Null)], (
        tree.sql(dialect="oracle"))


_TEMPORAL = (exp.DataType.Type.DATE, exp.DataType.Type.TIMESTAMP, exp.DataType.Type.DATETIME)


@pytest.mark.parametrize("target", ["DATE", "TIMESTAMP"])
async def test_a_temporal_try_cast_validates_an_iso_format(target: str) -> None:
    # A format-less cast reads the session's NLS format; sqlglot drops DEFAULT … ON CONVERSION ERROR beside a format.
    tree = await _tree(f"TRY_CAST(lib.num_txt AS {target})")
    sql = tree.sql(dialect="oracle")
    reads = calls(tree, "TO_TIMESTAMP") + list(tree.find_all(exp.StrToTime))
    assert reads, sql
    assert all(any(lit.name in ("YYYY-MM-DD HH24:MI:SS.FF6", "%Y-%m-%d %H:%M:%S.%f")
                             for lit in r.find_all(exp.Literal)) for r in reads), sql
    assert calls(tree, "REGEXP_LIKE") or list(tree.find_all(exp.RegexpLike)), sql
    assert not [c for c in tree.find_all(exp.Cast) if c.to.this in _TEMPORAL and c.args.get("format") is None
                and not isinstance(c.this, exp.Literal)], sql


@pytest.mark.parametrize("target", ["INT", "BIGINT", "SMALLINT"])
async def test_an_integer_try_cast_of_text_is_not_oracles_own(target: str) -> None:
    # Oracle's own form reads '1.7' as 1.7 for a scale-0 NUMBER.
    tree = await _tree(f"TRY_CAST(lib.num_txt AS {target})")
    bare = [c for c in tree.find_all(exp.Cast) if isinstance(c.args.get("default"), exp.Null)
            and _is_column(c.this, "num_txt")]
    assert bare == [], tree.sql(dialect="oracle")


@pytest.mark.parametrize(("expression", "native"), [("ascii(lib.s)", "ASCII"), ("chr(lib.cp)", "CHR")])
async def test_code_points_are_not_oracles_bytes(expression: str, native: str) -> None:
    tree = await _tree(expression)
    value = projection(tree)
    while isinstance(value, exp.Cast):
        value = value.this
    assert not any(call is value for call in calls(value, native)), tree.sql(dialect="oracle")


async def test_cbrt_never_raises_a_negative_base_to_a_power() -> None:
    tree = await _tree("cbrt(lib.x)")
    powers = list(tree.find_all(exp.Pow)) + calls(tree, "POWER")
    assert powers, tree.sql(dialect="oracle")
    for power in powers:
        base = power.this if isinstance(power, exp.Pow) else power.expressions[0]
        assert isinstance(base, exp.Abs) or calls(base, "ABS"), tree.sql(dialect="oracle")


async def test_split_part_reads_a_regex_group() -> None:
    tree = await _tree("split_part(lib.s, '/', 2)")
    assert calls(tree, "REGEXP_SUBSTR"), tree.sql(dialect="oracle")


async def test_ilike_folds_case_on_both_sides() -> None:
    tree = oracle_tree(await emit_lib(lib_query(filters=["lib.code ILIKE 'AB%'"]), dialect="oracle"))
    likes = list(tree.find_all(exp.Like))
    assert likes, tree.sql(dialect="oracle")
    for like in likes:
        assert type(like.this) in (exp.Lower, exp.Upper), tree.sql(dialect="oracle")
        assert type(like.expression) is type(like.this) or isinstance(like.expression, exp.Literal), (
            tree.sql(dialect="oracle"))


async def test_json_value_is_native() -> None:
    tree = await _tree("json_value(lib.payload, '$.a.b')")
    assert "JSON_VALUE(" in tree.sql(dialect="oracle").upper(), tree.sql(dialect="oracle")


@pytest.mark.parametrize("expression", [
    "regexp_like(lib.notes, 'paid')", "regexp_extract(lib.notes, 'paid(.*)late', 1)",
    "regexp_replace(lib.notes, 'a', 'b')", "regexp_count(lib.code, 'a')",
])
async def test_the_regex_functions_emit(expression: str) -> None:
    await _tree(expression)


def _patterns(tree: Expression) -> list[str]:
    """The string literals passed to Oracle's regex functions."""
    found = calls(tree, "REGEXP_LIKE") + calls(tree, "REGEXP_SUBSTR") + calls(tree, "REGEXP_REPLACE") + calls(
        tree, "REGEXP_COUNT") + list(tree.find_all(exp.RegexpLike, exp.RegexpExtract, exp.RegexpReplace))
    return [lit.name for f in found for lit in f.find_all(exp.Literal) if lit.is_string]


@pytest.mark.parametrize(("pattern", "expansion"), [
    (r"\d+", "0-9"), (r"[\d.]+", "0-9"), (r"\w", "A-Za-z0-9_"), (r"[\w-]", "A-Za-z0-9_"), (r"\s", " "),
])
async def test_class_escapes_expand_to_ascii_ranges(pattern: str, expansion: str) -> None:
    tree = await _tree(f"regexp_like(lib.code, '{pattern}')")
    texts = _patterns(tree)
    assert texts, tree.sql(dialect="oracle")
    assert not any(re.search(r"\\[dwsDWS]", t) for t in texts), texts
    assert any(expansion in t for t in texts), texts


async def test_a_dot_matches_a_newline() -> None:
    tree = await _tree("regexp_like(lib.notes, 'paid.late')")
    assert any("n" in t for t in _patterns(tree) if t != "paid.late" and re.fullmatch(r"[cimnx]+", t)), (
        tree.sql(dialect="oracle"))


async def test_an_empty_matching_count_is_refused() -> None:
    with pytest.raises(ScalarArgumentError, match="Oracle"):
        await _tree("regexp_count(lib.code, 'a*')")


# --------------------------------------------------------------------------- #
# Empty string
# --------------------------------------------------------------------------- #
def _null_tested(tree: Expression, column: str) -> bool:
    return any(_is_column(i.this, column) and isinstance(i.expression, exp.Null) for i in tree.find_all(exp.Is))


async def test_pipe_concatenation_propagates_null() -> None:
    tree = await _tree("lib.s || lib.p")
    assert _null_tested(tree, "s"), tree.sql(dialect="oracle")
    assert _null_tested(tree, "p"), tree.sql(dialect="oracle")


@pytest.mark.parametrize("expression", ["concat(lib.s, lib.p, lib.code)", "concat_ws('-', lib.s, lib.p, lib.code)"])
async def test_concat_takes_oracles_two_arguments(expression: str) -> None:
    tree = await _tree(expression)
    for call in calls(tree, "CONCAT") + list(tree.find_all(exp.Concat)):
        assert len(call.expressions) <= 2, tree.sql(dialect="oracle")


# --------------------------------------------------------------------------- #
# Rounding, decimals, ISO weekday
# --------------------------------------------------------------------------- #
_DOUBLE_MAX = "1.7976931348623157E308"


def _number_typed_double_max(sql: str) -> bool:
    """A ``1.7976931348623157E308`` literal Oracle reads as a NUMBER (it overflows, ORA-01426)."""
    for found in re.finditer(re.escape(_DOUBLE_MAX), sql, flags=re.IGNORECASE):
        after, before = sql[found.end():found.end() + 20].upper(), sql[:found.start()].upper()
        # Only a BINARY_DOUBLE spelling holds it: a NUMBER literal overflows (ORA-01426), even under a conversion.
        if not (after.startswith("D") or before.endswith("TO_BINARY_DOUBLE('")):
            return True
    return False


@pytest.mark.parametrize("expression", ["round(lib.x)", "round(lib.x, 2)", "round(lib.x, lib.n)"])
async def test_a_floating_round_breaks_ties_away_from_zero(expression: str) -> None:
    sql = await emit_lib(lib_query(expression), dialect="oracle")
    tree = oracle_tree(sql)
    assert not [r for r in tree.find_all(exp.Round) if _is_column(r.this, "x")], sql
    assert not _number_typed_double_max(sql), sql


async def test_a_decimal_round_is_oracles_own() -> None:
    dataset = lib_dataset()
    dataset.fields = [f.model_copy(update={"datatype": DataType.DECIMAL}) if f.name == "d" else f
                      for f in dataset.fields]
    tree = oracle_tree(await emit_lib(lib_query("round(lib.d, 1)"), dialect="oracle", datasets=[dataset]))
    assert [r for r in tree.find_all(exp.Round) if _is_column(r.this, "d")], tree.sql(dialect="oracle")


async def test_a_declared_decimal_casts_to_number_38_9() -> None:
    sql = await emit_big(big_query(metrics=[big_metric("avg(big.small)", "a", datatype="Decimal")]), dialect="oracle")
    assert re.search(r"NUMBER\(38,\s*9\)", sql, flags=re.IGNORECASE), sql


@pytest.mark.parametrize("expression", ["date_part('day_of_week', lib.ts)", "EXTRACT(DAYOFWEEK FROM lib.ts)"])
async def test_the_iso_weekday_is_independent_of_the_territory(expression: str) -> None:
    tree = await _tree(expression)
    sql = tree.sql(dialect="oracle")
    masks = [lit.name.upper() for f in calls(tree, "TRUNC") + list(tree.find_all(exp.DateTrunc, exp.TimestampTrunc))
             for lit in f.find_all(exp.Literal) if lit.is_string]
    assert "IW" in masks, sql
    assert not [f for f in calls(tree, "TO_CHAR") if any(lit.name.upper() == "D" for lit in f.find_all(exp.Literal))], sql
    assert "ISODOW" not in sql.upper(), sql


# --------------------------------------------------------------------------- #
# Names holding a double quote
# --------------------------------------------------------------------------- #
def test_a_name_holding_a_double_quote_is_encoded() -> None:
    sql = encoded_sql(get_dialect("oracle"), 'SELECT a AS "x""y" FROM t', aliases=['x"y'])
    names = [i.name for i in oracle_tree(sql).find_all(exp.Identifier)]
    assert not [n for n in names if '"' in n], sql


def test_a_dotted_name_is_kept() -> None:
    sql = encoded_sql(get_dialect("oracle"), 'SELECT a AS "p.q" FROM t', aliases=["p.q"])
    assert "p.q" in [i.name for i in oracle_tree(sql).find_all(exp.Identifier)], sql


def test_an_encoded_name_decodes_to_the_name() -> None:
    dialect = get_dialect("oracle")
    sql = encoded_sql(dialect, 'SELECT a AS "x""y" FROM t', aliases=['x"y'])
    tree = oracle_tree(sql)
    assert isinstance(tree, exp.Select)
    (emitted,) = [s.alias for s in tree.selects]
    assert dialect.decode_result_keys([{emitted: 1}], aliases=['x"y']) == [{'x"y': 1}]


async def test_a_query_alias_holding_a_double_quote_emits() -> None:
    query = SlayerQuery.model_validate({"population": "lib", "dimensions": [{"field": "lib.s", "alias": 'a"b'}]})
    sql = await emit_lib(query, dialect="oracle")
    assert not [i for i in oracle_tree(sql).find_all(exp.Identifier) if '"' in i.name], sql


# --------------------------------------------------------------------------- #
# Lists stay refused
# --------------------------------------------------------------------------- #
def _contractors(**body: object) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "contractors", **body})


_LISTS = {
    "contains": (lambda: _contractors(dimensions=["contractors.id"], filters=["contains(contractors.skills, 'go')"]),
                 "contains"),
    "length": (lambda: _contractors(dimensions=["contractors.id", {"field": "length(contractors.skills)", "alias": "v"}]),
               "length"),
    "element": (lambda: _contractors(dimensions=["contractors.skills.value"]), "skills"),
    "collect": (lambda: _contractors(dimensions=["contractors.team"],
                                     metrics=[{"metric": "collect(contractors.city)", "alias": "c"}]), "collect"),
}


@pytest.mark.parametrize("name", sorted(_LISTS))
async def test_a_list_construct_is_refused_at_plan_time(name: str) -> None:
    build, mentions = _LISTS[name]
    query, datasets = build(), all_datasets()
    with pytest.raises(ListTypeError) as info:
        await emit(query, dialect="oracle", datasets=datasets)
    message = str(info.value)
    assert "Oracle" in message, message
    assert mentions in message, message



# --------------------------------------------------------------------------- #
# No SIGN of a double in SLayer's own SQL (18c returns garbage beside a JSON_VALUE)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("expression", ["round(lib.x)", "round(lib.x, 2)", "TRY_CAST(lib.x AS INT)", "cbrt(lib.x)",
                                        "sign(lib.x)"])
async def test_no_sign_of_a_double_is_emitted(expression: str) -> None:
    tree = await _tree(expression)
    assert not list(tree.find_all(exp.Sign)), tree.sql(dialect="oracle")
    assert not calls(tree, "SIGN"), tree.sql(dialect="oracle")


async def test_an_authors_sign_is_oracles_own() -> None:
    signs = SlayerDataset(
        name="signs", source="SELECT id, SIGN(x) AS sx FROM lib", data_source="test", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="sx", datatype=DataType.FLOAT)],
    )
    query = SlayerQuery.model_validate({"population": "signs", "dimensions": [
        "signs.id", {"field": "signs.sx", "alias": "v"}]})
    sql = await emit_lib(query, dialect="oracle", datasets=[signs])
    assert len(list(oracle_tree(sql).find_all(exp.Sign))) == 1, sql


# Each emitted form matched the portable pattern over printable ASCII live on 18c and 23ai.
@pytest.mark.parametrize(("pattern", "emitted"), [
    (r"[A-\]]", r"[]A-\]"), (r"[\]-a]", "[]_-a^]"), (r"[!-\-]", "[!-,-]"), (r"[\--/]", "[.-/-]"),
    (r"[\[-a]", r"[\-a[]"), (r"[Z-\[]", "[Z[]"), (r"[\[-\]]", r"[]\[]"), (r"[^A-\]]", r"[^]A-\]"),
])
def test_a_range_endpoint_special_in_a_posix_bracket_is_split_off(pattern: str, emitted: str) -> None:
    assert emit_regex(parse_regex(pattern), ORACLE) == emitted


def test_percentile_approx_is_oracles_own() -> None:
    node = get_dialect("oracle").build_percentile_approx(p=exp.Literal.number("0.5"), col_expr=exp.column("x"))
    assert node.sql(dialect="oracle") == "APPROX_PERCENTILE(0.5) WITHIN GROUP (ORDER BY x)"


async def test_a_fractional_json_number_reads_into_an_integer() -> None:
    tree = await _tree("TRY_CAST(json_value(lib.payload, '$.a') AS INT)")
    types = [lit.name for f in calls(tree, "JSON_VALUE") for lit in f.find_all(exp.Literal) if lit.is_string]
    assert "$.a.type()" in types, tree.sql(dialect="oracle")
