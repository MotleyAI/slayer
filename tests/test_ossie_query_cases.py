"""Spec: lang/compliance-cases › upstream's Layer 2 query cases: the reader, the comparison and the declarations.

The gate runs them on every Tier-1 database (``tests/test_ossie_gate.py``, the integration gate module).
"""

from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

import tests._ossie_gate_suite as suite
from slayer.core.errors import SlayerError
from tests._ossie_case_scripts import QUERY, WIDE_TABLE
from tests._ossie_gate import CORPUS_ENV, TIER1, corpus_root, declaration_problems
from tests._slayer_sql_fixtures import scott_fixtures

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


def _script_path(tmp_path: Path, name: str = "x01_case") -> Path:
    """``tmp_path / <name>.ost``, the corpus fixtures it may connect to linked beside it."""
    for fixture in (QUERY / "scott", WIDE_TABLE / "retail"):
        if not (tmp_path / fixture.name).exists():
            (tmp_path / fixture.name).symlink_to(fixture, target_is_directory=True)
    return tmp_path / f"{name}.ost"


def _case(tmp_path: Path, query: str, header: list[str], *rows: list[str]) -> suite.QueryCase:
    script = _script_path(tmp_path)
    script.write_text(PREAMBLE + f"executeExpand(\n  {query});\n" + EXPANSION + _table(header, *rows), encoding="utf-8")
    (case,) = suite.read_query_cases(script)
    return case


# --------------------------------------------------------------------------- #
# The vendored scripts
# --------------------------------------------------------------------------- #
@pytest.mark.skipif(bool(os.environ.get(CORPUS_ENV)),
                    reason="pins the vendored revision; another corpus root may have no provenance")
def test_the_corpus_holds_the_query_scripts_and_their_provenance() -> None:
    """The scripts are present and recorded."""
    names = [p.stem for p in (corpus_root() / "compliance" / "query").glob("*.ost")]
    assert sorted(n[:3] for n in names if n[0] in "ab") == ([f"a{n:02d}" for n in range(1, 16)]
                                                            + [f"b{n:02d}" for n in range(1, 21)])
    assert {"e01_semantic_model_not_a_relation", "join_without_measures", "dayofweek_iso", "greatest_least_null",
            "numeric_semantics"} <= set(names)
    assert len(names) == 40
    listed = yaml.safe_load((corpus_root() / "provenance.yaml").read_text(encoding="utf-8"))["files"]
    assert {f"compliance/query/{n}.ost" for n in names} | {"compliance/query/README.md"} <= set(listed)


def test_every_script_yields_its_cases() -> None:
    assert len(SCRIPTS) == 40
    assert {case.script for case in CASES} == {p.stem for p in SCRIPTS}
    assert all(case.query and (case.header or case.error) and case.model == "scott_model" and case.data == "scott"
               for case in CASES)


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
    ("executeExpand(SELECT 1 AS n FROM scott_model.emp);\n> error: boom\n" + _table(["n"], ["1"]), "+-"),
    ("executeExpand(SELECT 1 AS n FROM scott_model.emp);\n> error:\n", "> error"),
    ('modelInline("m2", "not raw");\n', "modelInline"),
    ("executeExpand();\n" + EXPANSION + _table(["n"], ["1"]), "executeExpand"),
    ("SELECT 1 AS n;\n", "SELECT 1"),
    ("DELETE FROM scott.emp;\n", "DELETE"),
    ("executeExpand(SELECT 1 AS n FROM scott_model.emp);\n> error: m\n" + EXPANSION, "> {_|"),
], ids=["unknown command", "a wide-table command", "no expansion", "no table", "an error line then output",
        "an empty error line", "an inline model that is not raw text", "no query",
        "plain SQL without its table", "another statement", "an expansion after an error"])
def test_an_unreadable_query_script_fails_naming_its_line(tmp_path: Path, body: str, marker: str) -> None:
    text = PREAMBLE + body
    script = _script_path(tmp_path)
    script.write_text(text, encoding="utf-8")
    with pytest.raises(suite.CaseScriptError) as raised:
        suite.read_query_cases(script)
    line = text[:text.index(marker)].count("\n") + 1
    assert f"{script.name}:{line}:" in str(raised.value)


def test_an_error_case_reads_its_error(tmp_path: Path) -> None:
    script = _script_path(tmp_path)
    script.write_text(PREAMBLE + "executeExpand(\n  SELECT AGG(sum_sal) AS s FROM scott_model);\n"
                      "> error: cannot evaluate AGG(sum_sal)\n", encoding="utf-8")
    (case,) = suite.read_query_cases(script)
    assert case.error == "cannot evaluate AGG(sum_sal)"
    assert (case.header, case.rows) == ([], [])


def test_an_inline_model_is_read_beside_the_model_file(tmp_path: Path) -> None:
    inline = "version: 0.3.0.dev0\nname: m2\ndatasets:\n  - name: a\n    source: SELECT 1 AS k\n"
    script = _script_path(tmp_path)
    script.write_text(PREAMBLE + "executeExpand(SELECT 1 AS n FROM scott_model.emp);\n" + EXPANSION
                      + _table(["n"], ["1"]) + "modelInline(\"m2\", {_|\n" + inline + "|_});\n"
                      + "executeExpand(SELECT a.k FROM m2.a a);\n" + EXPANSION + _table(["k"], ["1"]),
                      encoding="utf-8")
    first, second = suite.read_query_cases(script)
    assert (first.model, first.inline_models) == ("scott_model", {})
    assert second.model == "scott_model"
    assert second.inline_models == {"m2": "\n" + inline}


def test_the_corpus_inline_models_are_loaded_for_the_gate() -> None:
    (text,) = suite.inline_query_models()
    assert yaml.safe_load(text)["name"] == "natural_model"


class _Engine:
    """``execute_slayer_sql`` returning ``rows`` under ``columns``, or raising ``error``."""

    def __init__(self, *, columns: list[str] | None = None, rows: list[tuple] | None = None,
                 error: Exception | None = None) -> None:
        self.columns, self.rows, self.error = columns or [], rows or [], error

    async def execute_slayer_sql(self, _text: str, *, conformance: str) -> object:
        del conformance
        if self.error is not None:
            raise self.error
        return type("R", (), {"columns": self.columns, "sql": "",
                              "data": [dict(zip(self.columns, r)) for r in self.rows]})()


async def test_an_error_case_passes_on_a_typed_error_only() -> None:
    case = next(c for c in CASES if c.name == "e01_semantic_model_not_a_relation")
    await suite.check_query_case(_Engine(error=SlayerError("no")), case, conformance="ossie-l2")
    answering = _Engine(columns=["sum_sal"], rows=[(1,)])
    with pytest.raises(pytest.fail.Exception):
        await suite.check_query_case(answering, case, conformance="ossie-l2")
    crashing = _Engine(error=ZeroDivisionError())
    with pytest.raises(ZeroDivisionError):
        await suite.check_query_case(crashing, case, conformance="ossie-l2")


async def test_the_expander_limit_case_takes_slayers_reading_under_slayer_only() -> None:
    case = next(c for c in CASES if c.name == "join_without_measures.2")
    assert case.error is not None
    await suite.check_query_case(_Engine(columns=["sum_sal"], rows=[(29025,)]), case, conformance="slayer")
    await suite.check_query_case(_Engine(error=SlayerError("no")), case, conformance="ossie-l2")
    answering = _Engine(columns=["sum_sal"], rows=[(29025,)])
    with pytest.raises(pytest.fail.Exception):
        await suite.check_query_case(answering, case, conformance="ossie-l2")


def test_a_query_script_without_a_case_fails(tmp_path: Path) -> None:
    script = _script_path(tmp_path)
    script.write_text(PREAMBLE, encoding="utf-8")
    with pytest.raises(suite.CaseScriptError, match="x01_case.ost"):
        suite.read_query_cases(script)


def test_upstream_plain_sql_over_the_source_tables_is_read_and_not_a_case() -> None:
    text = (QUERY / "b01_many_to_one_no_fan_out.ost").read_text(encoding="utf-8")
    assert "\nSELECT d.dname," in text
    assert [c.name for c in suite.read_query_cases(QUERY / "b01_many_to_one_no_fan_out.ost")] == [
        "b01_many_to_one_no_fan_out"]


def test_a_wide_table_script_still_refuses_execute_expand(tmp_path: Path) -> None:
    script = _script_path(tmp_path, "a01_case")
    script.write_text('connect("retail");\nmodelFile("retail_model", "retail/retail_model.ossie.yaml");\n'
                      "executeExpand(SELECT 1 AS n FROM retail_model.orders);\n" + EXPANSION + _table(["n"], ["1"]),
                      encoding="utf-8")
    with pytest.raises(suite.CaseScriptError, match="a01_case.ost:3:"):
        suite.read_case(script)


# --------------------------------------------------------------------------- #
# Declarations
# --------------------------------------------------------------------------- #
def _states(name: str) -> set[tuple[str, str | None, type[BaseException] | None]]:
    return {(s.state, s.issue, s.error) for s in suite.QUERY_CASE_STATES[name]}


def test_every_case_passes() -> None:
    passing = {name for name in suite.QUERY_CASE_STATES if _states(name) == {("pass", None, None)}}
    assert passing == {case.name for case in CASES}
    assert set(suite.QUERY_CASE_STATES) <= {case.name for case in CASES}


def test_a_state_holds_on_every_database() -> None:
    """A join case, a10 and a09 pass on each database."""
    for engine in TIER1:
        assert suite.query_case_state("b01_many_to_one_no_fan_out", engine).state == "pass"
        assert suite.query_case_state("a10_cte_passes_measures_through", engine).state == "pass"
        assert suite.query_case_state("a09_rollup_not_average_of_averages", engine).state == "pass"


def test_a_new_upstream_case_fails_the_declarations() -> None:
    names = [case.name for case in CASES]
    assert declaration_problems(suite.QUERY_CASE_STATES, [*names, "a99_new_case"]) == ["undeclared: a99_new_case"]


def test_a_case_upstream_dropped_fails_the_declarations() -> None:
    names = [case.name for case in CASES if case.name != "b13_cross_join_no_inflation.2"]
    assert declaration_problems(suite.QUERY_CASE_STATES, names) == [
        "stale declaration: b13_cross_join_no_inflation.2"]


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
