"""Spec: lang/compliance-cases › upstream's Layer 2 query cases run through SLayer SQL on SQLite and DuckDB."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
import yaml

import tests._ossie_gate_suite as suite
from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._ossie_case_scripts import QUERY
from tests._ossie_gate import VENDORED
from tests._ossie_gate_fixtures import Table
from tests._slayer_sql_fixtures import CONFORMANCES, MODULE_LOOP, Backend, assert_rows, run, scott_engine, scott_fixtures

backend, scott = scott_fixtures()

SCRIPTS = sorted(QUERY.glob("*.ost"))
CASES = suite.query_cases()
PREAMBLE = 'connect("scott");\nset("doubleDigits", 2);\nmodelFile("scott_model", "scott/scott_model.ossie.yaml");\n'
EXPANSION = "> {_|\nSELECT 1\n|_} : string\n"


def _table(header: list[str], *rows: list[str]) -> str:
    widths = [max(len(cell) for cell in column) for column in zip(header, *rows)]
    border = "+" + "+".join("-" * (w + 2) for w in widths) + "+\n"

    def line(cells: list[str]) -> str:
        return "|" + "|".join(f" {cell.ljust(w)} " for cell, w in zip(cells, widths)) + "|\n"

    return border + line(header) + border + "".join(line(r) for r in rows) + border


def _case(tmp_path: Path, query: str, header: list[str], *rows: list[str]) -> suite.QueryCase:
    script = tmp_path / "x01_case.ost"
    script.write_text(PREAMBLE + f"executeExpand(\n  {query});\n" + EXPANSION + _table(header, *rows), encoding="utf-8")
    (case,) = suite.read_query_cases(script)
    return case


# --------------------------------------------------------------------------- #
# The vendored scripts
# --------------------------------------------------------------------------- #
def test_the_corpus_holds_the_query_scripts_and_their_provenance() -> None:
    names = [p.stem for p in (VENDORED / "compliance" / "query").glob("*.ost")]
    assert sorted(n[:3] for n in names) == [f"a{n:02d}" for n in range(1, 16)] + [f"b{n:02d}" for n in range(1, 21)]
    listed = yaml.safe_load((VENDORED / "provenance.yaml").read_text(encoding="utf-8"))["files"]
    assert {f"compliance/query/{n}.ost" for n in names} | {"compliance/query/README.md"} <= set(listed)


def test_every_script_yields_its_cases() -> None:
    assert len(SCRIPTS) == 35
    assert {case.script for case in CASES} == {p.stem for p in SCRIPTS}
    assert all(case.query and case.header and case.model == "scott_model" and case.data == "scott" for case in CASES)


def test_a_script_with_several_cases_yields_each() -> None:
    cases = suite.read_query_cases(QUERY / "b08_many_to_many_chasm_trap.ost")
    assert [c.name for c in cases] == ["b08_many_to_many_chasm_trap", "b08_many_to_many_chasm_trap.2",
                                       "b08_many_to_many_chasm_trap.3"]
    assert [c.header[0] for c in cases] == ["deptno", "species", "ename"]
    assert ["AS colleagues" in c.query for c in cases] == [True, False, False]
    assert cases[2].rows == [["JONES", Decimal("2975.00"), Decimal("2"), Decimal("500.00"), Decimal("3")],
                             ["KING", Decimal("5000.00"), Decimal("1"), Decimal("1000.00"), Decimal("0")]]


def test_a_case_reads_its_query_table_and_order(tmp_path: Path) -> None:
    case = _case(tmp_path, "SELECT deptno, AGG(sum_sal) AS s -- per department\n  FROM scott_model.emp\n"
                           "  GROUP BY deptno\n  ORDER BY deptno", ["deptno", "s"], ["10", "8750.00"], ["20", ""])
    assert case.query.split() == "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno".split()
    assert case.header == ["deptno", "s"]
    assert case.rows == [[Decimal("10"), Decimal("8750.00")], [Decimal("20"), None]]
    assert case.ordered
    assert case.model_path == tmp_path / "scott" / "scott_model.ossie.yaml"


@pytest.mark.parametrize("query", [
    "SELECT AGG(emp_count) AS n FROM scott_model.emp",
    "SELECT RANK() OVER (ORDER BY sal) AS r FROM scott_model.emp",
    "SELECT n FROM (SELECT ename AS n FROM scott_model.emp ORDER BY sal LIMIT 2) t",
    "SELECT 'ORDER BY x' AS n FROM scott_model.emp",
], ids=["none", "in a window", "in a subquery", "in a string"])
def test_an_order_by_inside_the_query_does_not_order_the_case(tmp_path: Path, query: str) -> None:
    assert not _case(tmp_path, query, ["n"], ["1"]).ordered


@pytest.mark.parametrize(("body", "marker"), [
    ('plus(1, 2);\n> 3 : int\n', "plus"),
    ('executeLower("scott_model", {"metrics": ["emp.emp_count"]});\n' + EXPANSION + _table(["n"], ["1"]), "executeLower"),
    ("executeExpand(SELECT 1 AS n FROM scott_model.emp);\n" + _table(["n"], ["1"]), "executeExpand"),
    ("executeExpand(SELECT 1 AS n FROM scott_model.emp);\n" + EXPANSION, "executeExpand"),
    ("executeExpand(SELECT 1 AS n FROM scott_model.emp);\n> error: E_NO_PATH: m\n", "> error"),
    ("executeExpand();\n" + EXPANSION + _table(["n"], ["1"]), "executeExpand"),
    ("SELECT 1 AS n;\n", "SELECT 1"),
    ("DELETE FROM scott.emp;\n", "DELETE"),
], ids=["unknown command", "a wide-table command", "no expansion", "no table", "an error line", "no query",
        "plain SQL without its table", "another statement"])
def test_an_unreadable_query_script_fails_naming_its_line(tmp_path: Path, body: str, marker: str) -> None:
    text = PREAMBLE + body
    script = tmp_path / "x01_case.ost"
    script.write_text(text, encoding="utf-8")
    with pytest.raises(suite.CaseScriptError) as raised:
        suite.read_query_cases(script)
    line = text[:text.index(marker)].count("\n") + 1
    assert f"{script.name}:{line}:" in str(raised.value)


def test_a_query_script_without_a_case_fails(tmp_path: Path) -> None:
    script = tmp_path / "x01_case.ost"
    script.write_text(PREAMBLE, encoding="utf-8")
    with pytest.raises(suite.CaseScriptError, match="x01_case.ost"):
        suite.read_query_cases(script)


def test_upstream_plain_sql_over_the_source_tables_is_read_and_not_a_case() -> None:
    text = (QUERY / "b01_many_to_one_no_fan_out.ost").read_text(encoding="utf-8")
    assert "\nSELECT d.dname," in text
    assert [c.name for c in suite.read_query_cases(QUERY / "b01_many_to_one_no_fan_out.ost")] == [
        "b01_many_to_one_no_fan_out"]


def test_a_wide_table_script_still_refuses_execute_expand(tmp_path: Path) -> None:
    script = tmp_path / "a01_case.ost"
    script.write_text('connect("retail");\nmodelFile("retail_model", "retail/retail_model.ossie.yaml");\n'
                      "executeExpand(SELECT 1 AS n FROM retail_model.orders);\n" + EXPANSION + _table(["n"], ["1"]),
                      encoding="utf-8")
    with pytest.raises(suite.CaseScriptError, match="a01_case.ost:3:"):
        suite.read_case(script)


# --------------------------------------------------------------------------- #
# Declarations
# --------------------------------------------------------------------------- #
def test_the_pass_list_is_the_eleven_cases() -> None:
    passing = sorted(case.name for case in CASES if suite.query_case_gap(case) is None)
    assert [n[:3] for n in passing] == ["a01", "a02", "a03", "a04", "a05", "a06", "a07", "a08", "a10", "a13", "a15"]
    assert suite.QUERY_PASSES <= {p.stem for p in SCRIPTS}


def test_every_other_case_names_the_change_it_waits_for() -> None:
    gaps = {case.name: suite.query_case_gap(case) for case in CASES if case.script not in suite.QUERY_PASSES}
    assert {n[:3] for n, gap in gaps.items() if gap == suite.RELATIONAL_COMPLETENESS} == {"a09", "a11", "a12", "a14"}
    assert all(gap == suite.JOINED_RELATIONS for n, gap in gaps.items() if n.startswith("b"))
    assert len([n for n in gaps if n.startswith("b")]) == 28


def test_every_approximate_column_is_a_column_of_its_case() -> None:
    headers = {case.name: set(case.header) for case in CASES}
    assert all(columns <= headers[name] for name, columns in suite.APPROXIMATE_COLUMNS.items())


# --------------------------------------------------------------------------- #
# Comparison rules
# --------------------------------------------------------------------------- #
def _problem(case: suite.QueryCase, columns: list[str], rows: list[tuple], **kwargs: frozenset[str]) -> str | None:
    return suite.query_result_problem(columns, rows, case, **kwargs)


def test_scale_and_type_do_not_matter_and_value_does(tmp_path: Path) -> None:
    case = _case(tmp_path, "SELECT AGG(sum_sal) AS sum_sal FROM scott_model.emp", ["sum_sal"], ["29025.00"])
    for value in (29025.0, 29025, Decimal("29025.0000")):
        assert _problem(case, ["sum_sal"], [(value,)]) is None
    assert _problem(case, ["sum_sal"], [(29025.01,)]) is not None
    assert _problem(case, ["sum_sal"], [("29025.00",)]) is not None


def test_an_approximate_column_matches_after_rounding_half_away_from_zero(tmp_path: Path) -> None:
    case = _case(tmp_path, "SELECT AGG(avg_sal) AS a FROM scott_model.emp", ["a"], ["2073.21"])
    loose = frozenset({"a"})
    assert _problem(case, ["a"], [(2073.2142857142856,)], approximate=loose) is None
    assert _problem(case, ["a"], [(2073.2142857142856,)]) is not None
    assert _problem(case, ["a"], [(2073.22,)], approximate=loose) is not None
    half = _case(tmp_path, "SELECT 1 AS a FROM scott_model.emp", ["a"], ["0.13"], ["-0.13"])
    assert _problem(half, ["a"], [(Decimal("0.125"),), (Decimal("-0.125"),)], approximate=loose) is None


def test_rows_match_in_order_only_under_order_by(tmp_path: Path) -> None:
    ordered = _case(tmp_path, "SELECT deptno FROM scott_model.dept ORDER BY deptno", ["deptno"], ["10"], ["20"])
    assert _problem(ordered, ["deptno"], [(10,), (20,)]) is None
    assert _problem(ordered, ["deptno"], [(20,), (10,)]) is not None
    unordered = _case(tmp_path, "SELECT deptno FROM scott_model.dept", ["deptno"], ["10"], ["20"], ["20"])
    assert _problem(unordered, ["deptno"], [(20,), (10,), (20,)]) is None
    assert _problem(unordered, ["deptno"], [(20,), (10,)]) is not None
    assert _problem(unordered, ["deptno"], [(20,), (10,), (10,)]) is not None


def test_columns_match_by_position_and_case_insensitive_name(tmp_path: Path) -> None:
    case = _case(tmp_path, "SELECT deptno, dname FROM scott_model.dept", ["deptno", "dname"], ["10", "ACCOUNTING"])
    assert _problem(case, ["DEPTNO", "DName"], [(10, "ACCOUNTING")]) is None
    assert _problem(case, ["dname", "deptno"], [("ACCOUNTING", 10)]) is not None
    assert _problem(case, ["deptno"], [(10,)]) is not None


def test_null_matches_only_an_empty_cell(tmp_path: Path) -> None:
    case = _case(tmp_path, "SELECT comm, ename FROM scott_model.emp", ["comm", "ename"], ["", "KING"], ["0.00", '""'])
    assert _problem(case, ["comm", "ename"], [(None, "KING"), (0, "")]) is None
    assert _problem(case, ["comm", "ename"], [(0, "KING"), (0, "")]) is not None
    assert _problem(case, ["comm", "ename"], [(None, "KING"), (0, None)]) is not None


# --------------------------------------------------------------------------- #
# The run
# --------------------------------------------------------------------------- #
def _marks(case: suite.QueryCase) -> list[pytest.MarkDecorator]:
    gap = suite.query_case_gap(case)
    return [] if gap is None else [pytest.mark.xfail(strict=True, raises=SlayerError, reason=gap)]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("case", [pytest.param(c, marks=_marks(c), id=c.name) for c in CASES])
async def test_query_case(scott: SlayerQueryEngine, case: suite.QueryCase, conformance: str) -> None:
    await suite.check_query_case(scott, case, conformance=conformance)


# --------------------------------------------------------------------------- #
# Appendix A.1
# --------------------------------------------------------------------------- #
ORDERS = Table(name="orders", columns=(("id", "INT"), ("category", "TEXT"), ("quantity", "INT")),
               rows=((1, "toys", 2), (2, "toys", 3), (3, "books", 5)))
ORDERS_MODEL = document_text(name="a1_model", datasets=[dataset(
    "orders", primary_key=["id"],
    fields=[field("id", datatype="Integer"), field("category"), field("quantity", datatype="Integer")],
    metrics=[metric("total_quantity", "SUM(quantity)")])])


@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_appendix_a1_returns_its_rows(backend: Backend, tmp_path: Path, conformance: str) -> None:
    async with scott_engine(backend, tmp_path, tables=[ORDERS], documents=[ORDERS_MODEL]) as engine:
        response = await run(engine, "SELECT category, AGG(total_quantity) FROM orders GROUP BY category",
                             conformance=conformance)
        assert_rows(response, [("books", 5), ("toys", 5)], backend=backend, ordered=False)
