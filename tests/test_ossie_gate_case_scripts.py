"""Spec: compatibility/ossie-compliance › the gate reads each wide-table case from its ``.ost`` script, failing closed."""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Generator
from decimal import Decimal
from pathlib import Path

import pytest

import tests._ossie_gate_suite as suite
from tests._ossie_case_scripts import WIDE_TABLE

PREAMBLE = ('# A synthetic case.\nconnect("retail");\nset("doubleDigits", 2);\n\n'
            'modelFile("retail_model", "retail/retail_model.ossie.yaml");\n\n')
QUERY = 'executeLower("retail_model", {\n  "metrics": ["orders.total_revenue"]\n});\n'
LOWERING = "> {_|\nSELECT\n  AGG(orders.total_revenue) AS total_revenue\n|_} : string\n"
SCRIPTS = sorted(WIDE_TABLE.glob("*.ost"))


def _table(header: list[str], *rows: list[str]) -> str:
    """A table as ost writes it."""
    widths = [max(len(cell) for cell in column) for column in zip(header, *rows)]
    border = "+" + "+".join("-" * (w + 2) for w in widths) + "+\n"

    def line(cells: list[str]) -> str:
        return "|" + "|".join(f" {cell.ljust(w)} " for cell, w in zip(cells, widths)) + "|\n"

    return border + line(header) + border + "".join(line(r) for r in rows) + border


TABLE = _table(["total_revenue"], ["650"])


def _script(tmp_path: Path, text: str, name: str = "a01_case") -> Path:
    """``text`` as ``tmp_path / <name>.ost``, the corpus fixtures it may connect to linked beside it."""
    for fixture in ("retail", "stores"):
        if not (tmp_path / fixture).exists():
            (tmp_path / fixture).symlink_to(WIDE_TABLE / fixture, target_is_directory=True)
    path = tmp_path / f"{name}.ost"
    path.write_text(text, encoding="utf-8")
    return path


def _line(text: str, marker: str, occurrence: int = 1) -> int:
    """The 1-based line of ``marker``'s ``occurrence``-th appearance."""
    at = -1
    for _ in range(occurrence):
        at = text.index(marker, at + 1)
    return text[:at].count("\n") + 1


@contextlib.contextmanager
def _refused(script: Path, line: int | None = None) -> Generator[None]:
    """The reader raises, naming ``script`` and, when given, ``line``."""
    with pytest.raises(suite.CaseScriptError) as raised:
        yield
    where = re.escape(script.name) + (rf":{line}(?!\d)" if line is not None else "")
    assert re.search(where, str(raised.value)), raised.value


# --------------------------------------------------------------------------- #
# Row and error cases
# --------------------------------------------------------------------------- #
def test_a_row_case(tmp_path: Path) -> None:
    table = _table(["name", "value"],
                   ["EAST", "350"], ["", "-0.50"], ['""', "162.50"], ['"a|b"', ""], ['" a"', "1e+16"],
                   ['"say \\"hi\\""', "2024-03-10"], ['"\\u0007x"', "true"])
    script = _script(tmp_path, PREAMBLE + QUERY + LOWERING + table)
    case = suite.read_case(script)
    assert case.name == "a01_case"
    assert case.query == {"metrics": ["orders.total_revenue"]}
    assert case.error is None
    assert case.header == ["name", "value"]
    assert case.rows == [["EAST", Decimal("350")], [None, Decimal("-0.50")], ["", Decimal("162.50")],
                         ["a|b", None], [" a", Decimal("1e+16")], ['say "hi"', "2024-03-10"], ["\x07x", "true"]]


def test_a_quoted_cell_keeps_its_text(tmp_path: Path) -> None:
    """A quoted cell keeps its text."""
    script = _script(tmp_path, PREAMBLE + QUERY + LOWERING + _table(["s"], ['"a|b"'], ['""'], [""]))
    assert suite.read_case(script).rows == [["a|b"], [""], [None]]


@pytest.mark.parametrize("line", [
    "> error: E_NO_PATH: metric tickets.ticket_count does not reach customers",
    "> error: E_NO_PATH",
], ids=["code before a colon", "code at the end of the line"])
def test_an_error_case(tmp_path: Path, line: str) -> None:
    case = suite.read_case(_script(tmp_path, PREAMBLE + QUERY + line + "\n", name="e01_case"))
    assert case.error == "E_NO_PATH"
    assert case.header == []
    assert case.rows == []


def test_data_and_model_come_from_the_script(tmp_path: Path) -> None:
    text = ('connect("stores");\nmodelFile("stores_ambiguous_model", "stores/stores_ambiguous_model.ossie.yaml");\n'
            'executeLower("stores_ambiguous_model", {"metrics": ["store_returns.total_returns"]});\n'
            + LOWERING + TABLE)
    script = _script(tmp_path, text)
    case = suite.read_case(script)
    assert case.data == "stores"
    assert case.data_path == script.parent / "stores" / "stores.sql"
    assert case.model == "stores_ambiguous_model"
    assert case.model_path == script.parent / "stores" / "stores_ambiguous_model.ossie.yaml"


def test_upstream_skip_is_ignored(tmp_path: Path) -> None:
    """A case upstream skips still runs."""
    text = PREAMBLE + '# Not expandable yet.\nskip("https://github.com/apache/ossie/issues/814");\n' + QUERY
    case = suite.read_case(_script(tmp_path, text + LOWERING + TABLE))
    assert case.rows == [[Decimal("650")]]


# --------------------------------------------------------------------------- #
# Lexical constructs: what ends a command, what a raw string holds
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("command", [
    'skip("first;\nsecond");',
    'skip("say ""x"";\n");',
    "skip('it''s;\nok');",
    'skip("x" /* a;\n b */);',
    'skip("x" -- a;\n);',
    'skip(\n"x";\n);',
    "skip({|a;\n|});",
    "skip({_|\na;\n|_});",
    "skip({t|a |} b;\n|t});",
], ids=["double quotes", "doubled double quote", "single quotes", "block comment", "line comment", "parentheses",
        "raw string", "underscore raw string", "tagged raw string"])
def test_a_semicolon_inside_a_construct_does_not_end_a_command(tmp_path: Path, command: str) -> None:
    case = suite.read_case(_script(tmp_path, PREAMBLE + command + "\n" + QUERY + LOWERING + TABLE))
    assert case.rows == [[Decimal("650")]]


@pytest.mark.parametrize(("opening", "closing", "content"), [
    ("{|", "|}", "-- orders.c1 is SUM(amount)\n+-----+\n| x |\nSELECT 1\n"),
    ("{_|", "|_}", "\n+-----+\n| x |\nSELECT 1\n"),
    ("{a|", "|a}", "x |} y\n| x |\nSELECT 1\n"),
    ("{_ab|", "|_ab}", "\nx |_} y\n+---+\nSELECT 1\n"),
], ids=["plain", "underscore", "tagged", "underscore tagged"])
def test_a_raw_string_lowering_is_skipped(tmp_path: Path, opening: str, closing: str, content: str) -> None:
    lowering = f"> {opening}{content}{closing} : string\n"
    case = suite.read_case(_script(tmp_path, PREAMBLE + QUERY + lowering + TABLE))
    assert case.header == ["total_revenue"]
    assert case.rows == [[Decimal("650")]]


def test_a_hash_line_inside_a_command_is_part_of_it(tmp_path: Path) -> None:
    """Kept in the query, the ``#`` line makes it unreadable."""
    query = 'executeLower("retail_model", {\n# not a comment\n  "metrics": ["orders.total_revenue"]\n});\n'
    text = PREAMBLE + query + LOWERING + TABLE
    script = _script(tmp_path, text)
    with _refused(script, _line(text, "executeLower")):
        suite.read_case(script)


def test_a_semicolon_followed_by_a_comment_does_not_end_a_command(tmp_path: Path) -> None:
    text = 'connect("retail"); -- the data\n' + PREAMBLE.split("\n", 2)[2] + QUERY + LOWERING + TABLE
    script = _script(tmp_path, text)
    with _refused(script, _line(text, "connect")):
        suite.read_case(script)


# --------------------------------------------------------------------------- #
# Failing closed
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("command", ["plus(1, 2);\n> 3 : int\n", "select 1;\n" + _table(["1"], ["1"])],
                         ids=["function", "sql"])
def test_an_unknown_command_is_refused(tmp_path: Path, command: str) -> None:
    text = PREAMBLE + command + QUERY + LOWERING + TABLE
    script = _script(tmp_path, text)
    with _refused(script, _line(text, command.split("\n")[0])):
        suite.read_case(script)


def test_a_script_without_execute_lower_is_refused(tmp_path: Path) -> None:
    script = _script(tmp_path, PREAMBLE)
    with _refused(script):
        suite.read_case(script)


def test_a_second_execute_lower_is_refused(tmp_path: Path) -> None:
    text = PREAMBLE + QUERY + LOWERING + TABLE + "\n" + QUERY + LOWERING + TABLE
    script = _script(tmp_path, text)
    with _refused(script, _line(text, "executeLower", occurrence=2)):
        suite.read_case(script)


def test_an_unknown_connect_name_is_refused(tmp_path: Path) -> None:
    text = PREAMBLE.replace('connect("retail")', 'connect("nosuch")') + QUERY + LOWERING + TABLE
    script = _script(tmp_path, text)
    with _refused(script, _line(text, "connect")):
        suite.read_case(script)


def test_a_script_without_connect_is_refused(tmp_path: Path) -> None:
    script = _script(tmp_path, PREAMBLE.replace('connect("retail");\n', "") + QUERY + LOWERING + TABLE)
    with _refused(script):
        suite.read_case(script)


def test_a_script_without_model_file_is_refused(tmp_path: Path) -> None:
    text = PREAMBLE.split("modelFile")[0] + QUERY + LOWERING + TABLE
    script = _script(tmp_path, text)
    with _refused(script, _line(text, "executeLower")):
        suite.read_case(script)


def test_a_query_on_another_model_is_refused(tmp_path: Path) -> None:
    text = PREAMBLE + QUERY.replace('"retail_model"', '"other_model"') + LOWERING + TABLE
    script = _script(tmp_path, text)
    with _refused(script, _line(text, "executeLower")):
        suite.read_case(script)


@pytest.mark.parametrize(("table", "marker"), [
    (TABLE.rstrip("\n").rsplit("\n", 1)[0] + "\n", None),
    (TABLE.replace("+---------------+\n", "+-------x-------+\n", 1), "-x-"),
    (_table(["a", "b"], ["1", "2"]).replace("| 1 | 2 |", "| 1 | 2 | 3 |"), "| 3 |"),
    (_table(["a", "b"], ["1", "2"]).replace("| 1 | 2 |", "| 1 |"), "| 1 |"),
], ids=["no closing border", "malformed border", "row wider than the header", "row narrower than the header"])
def test_a_malformed_table_is_refused(tmp_path: Path, table: str, marker: str | None) -> None:
    text = PREAMBLE + QUERY + LOWERING + table
    script = _script(tmp_path, text)
    with _refused(script, _line(text, marker) if marker else None):
        suite.read_case(script)


@pytest.mark.parametrize("line", [
    "> error: ost: plus: expected an integer",
    "> error: E_no_path: metric",
    "> error: E_NO_PATH metric tickets.ticket_count",
    "> error:E_NO_PATH",
], ids=["not a code", "lower case", "no colon after the code", "no space after the colon"])
def test_an_error_line_without_a_code_is_refused(tmp_path: Path, line: str) -> None:
    text = PREAMBLE + QUERY + line + "\n"
    script = _script(tmp_path, text, name="e01_case")
    with _refused(script, _line(text, line)):
        suite.read_case(script)


def test_an_error_case_with_a_table_is_refused(tmp_path: Path) -> None:
    text = PREAMBLE + QUERY + "> error: E_NO_PATH: m\n" + TABLE
    script = _script(tmp_path, text, name="e01_case")
    with _refused(script, _line(text, "+--")):
        suite.read_case(script)


@pytest.mark.parametrize(("output", "marker"), [
    ("", "executeLower"),
    (LOWERING, "executeLower"),
    (TABLE, "executeLower"),
    (LOWERING + "> error: E_NO_PATH: m\n", "> error"),
], ids=["no output", "a lowering without a table", "a table without a lowering", "a lowering then an error"])
def test_any_other_output_is_refused(tmp_path: Path, output: str, marker: str) -> None:
    text = PREAMBLE + QUERY + output
    script = _script(tmp_path, text)
    with _refused(script, _line(text, marker)):
        suite.read_case(script)


@pytest.mark.parametrize(("text", "marker"), [
    (PREAMBLE + "# a comment\n| stray |\n" + QUERY + LOWERING + TABLE, "| stray"),
    (PREAMBLE + 'skip("x"));\n' + QUERY + LOWERING + TABLE, "skip"),
    (PREAMBLE + QUERY + "> {_|\nSELECT 1\n", "> {_|"),
    (PREAMBLE + 'skip("x" /* open\n' + QUERY, "skip"),
], ids=["output after a comment", "unmatched parenthesis", "unterminated raw string", "unterminated comment"])
def test_a_malformed_script_is_refused(tmp_path: Path, text: str, marker: str) -> None:
    script = _script(tmp_path, text)
    with _refused(script, _line(text, marker)):
        suite.read_case(script)


# --------------------------------------------------------------------------- #
# executeJson: the JSON result binding
# --------------------------------------------------------------------------- #
JSON_QUERY = ('executeJson("retail_model", {\n  "dimensions": ["customers.region"],\n'
              '  "metrics": ["orders.total_amount", "returns.total_amount"]\n});\n')
COLUMNS = [{"name": "customers.region", "expression": "customers.region", "sql_name": "region"},
           {"name": "orders.total_amount", "expression": "orders.total_amount", "sql_name": "total_amount"},
           {"name": "returns.total_amount", "expression": "returns.total_amount", "sql_name": "total_amount"}]
ROWS = [{"customers.region": "EAST", "orders.total_amount": 350, "returns.total_amount": 25},
        {"customers.region": "NORTH", "orders.total_amount": None, "returns.total_amount": 10},
        {"customers.region": "WEST", "orders.total_amount": 300, "returns.total_amount": None}]


def _binding(columns: list[dict[str, str]], rows: list[dict[str, object]]) -> str:
    """An expected JSON result binding as upstream writes it."""
    lines = ",\n".join(f"    {json.dumps(c)}" for c in columns)
    body = ",\n".join(f"    {json.dumps(r)}" for r in rows)
    return f'> {{_|\n{{\n  "columns": [\n{lines}\n  ],\n  "rows": [\n{body}\n  ]\n}}\n|_}} : string\n'


def _json_case(tmp_path: Path, output: str, name: str = "a01_case") -> suite.WideCase:
    return suite.read_case(_script(tmp_path, PREAMBLE + JSON_QUERY + output, name=name))


def test_a_json_row_case(tmp_path: Path) -> None:
    case = _json_case(tmp_path, _binding(COLUMNS, ROWS))
    assert case.binding == "json"
    assert case.query == {"dimensions": ["customers.region"],
                          "metrics": ["orders.total_amount", "returns.total_amount"]}
    assert case.error is None
    assert case.header == ["customers.region", "orders.total_amount", "returns.total_amount"]
    assert case.rows == [["EAST", Decimal("350"), Decimal("25")], ["NORTH", None, Decimal("10")],
                         ["WEST", Decimal("300"), None]]
    assert [c.model_dump() for c in case.json_columns] == COLUMNS


def test_a_json_row_is_read_in_column_order(tmp_path: Path) -> None:
    columns = [{"name": "b", "expression": "b", "sql_name": "b"}, {"name": "a", "expression": "a", "sql_name": "a"}]
    case = _json_case(tmp_path, _binding(columns, [{"a": "x", "b": 1}]))
    assert case.header == ["b", "a"]
    assert case.rows == [[Decimal("1"), "x"]]


def test_json_numbers_keep_their_exact_value(tmp_path: Path) -> None:
    columns = [{"name": "v", "expression": "v", "sql_name": "v"}]
    raw = _binding(columns, [{"v": 0}]).replace('{"v": 0}', '{"v": 175.00}, {"v": -0.50}, {"v": 1e+16}, {"v": "350"}')
    case = _json_case(tmp_path, raw)
    assert [str(r[0]) for r in case.rows] == ["175.00", "-0.50", "1E+16", "350"]
    assert [type(r[0]) for r in case.rows] == [Decimal, Decimal, Decimal, str]


def test_json_aliases_name_their_columns(tmp_path: Path) -> None:
    """As in a28: an alias names its column; other columns take their reference."""
    columns = [{"name": "area", "expression": "customers.region", "sql_name": "area"},
               {"name": "orders.total_amount", "expression": "orders.total_amount", "sql_name": "total_amount"},
               {"name": "returned", "expression": "returns.total_amount", "sql_name": "returned"}]
    case = _json_case(tmp_path, _binding(columns, [{"area": "EAST", "orders.total_amount": 350, "returned": 25}]))
    assert case.header == ["area", "orders.total_amount", "returned"]
    assert case.rows == [["EAST", Decimal("350"), Decimal("25")]]
    assert [c.sql_name for c in case.json_columns] == ["area", "total_amount", "returned"]


def test_a_json_error_case(tmp_path: Path) -> None:
    """As in e30: a repeated entry raises its code."""
    line = "> error: E_NAME_COLLISION: columns 2 and 3 are both named orders.total_amount in the JSON result binding\n"
    case = _json_case(tmp_path, line, name="e30_case")
    assert case.binding == "json"
    assert case.error == "E_NAME_COLLISION"
    assert case.header == []
    assert case.rows == []
    assert case.json_columns == []


def test_an_execute_lower_case_is_the_sql_binding(tmp_path: Path) -> None:
    case = suite.read_case(_script(tmp_path, PREAMBLE + QUERY + LOWERING + TABLE))
    assert case.binding == "sql"
    assert case.json_columns == []


@pytest.mark.parametrize("raw", [
    "> {_|\n{\"columns\": [\n|_} : string\n",
    "> {_|\n[]\n|_} : string\n",
    _binding(COLUMNS, ROWS).replace('"rows"', '"data"'),
    _binding(COLUMNS, ROWS).replace(', "sql_name": "region"', ""),
    _binding(COLUMNS, [{"customers.region": "EAST", "orders.total_amount": 350}]),
    _binding(COLUMNS, [{**ROWS[0], "extra": 1}]),
], ids=["malformed JSON", "not an object", "no rows", "a column without sql_name", "a row missing a column",
        "a row with an extra key"])
def test_a_malformed_json_result_is_refused(tmp_path: Path, raw: str) -> None:
    text = PREAMBLE + JSON_QUERY + raw
    script = _script(tmp_path, text)
    with _refused(script, _line(text, "> {_|")):
        suite.read_case(script)


@pytest.mark.parametrize(("output", "marker"), [
    ("", "executeJson"),
    (_binding(COLUMNS, ROWS) + TABLE, "+--"),
    (TABLE, "executeJson"),
], ids=["no output", "a table after the result", "a table instead of the result"])
def test_any_other_json_output_is_refused(tmp_path: Path, output: str, marker: str) -> None:
    text = PREAMBLE + JSON_QUERY + output
    script = _script(tmp_path, text)
    with _refused(script, _line(text, marker)):
        suite.read_case(script)


def test_a_json_case_after_a_lower_case_is_refused(tmp_path: Path) -> None:
    text = PREAMBLE + QUERY + LOWERING + TABLE + "\n" + JSON_QUERY + _binding(COLUMNS, ROWS)
    script = _script(tmp_path, text)
    with _refused(script, _line(text, "executeJson")):
        suite.read_case(script)


# --------------------------------------------------------------------------- #
# The vendored (or $SLAYER_OSSIE_CORPUS) case scripts
# --------------------------------------------------------------------------- #
def test_the_cases_are_the_case_scripts() -> None:
    assert SCRIPTS
    assert [case.name for case in suite.cases()] == [p.stem for p in SCRIPTS]
    assert [case.name for case in suite.row_cases()] == [p.stem for p in SCRIPTS if p.stem.startswith("a")]


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda p: p.stem)
def test_every_case_script_reads(script: Path) -> None:
    case = suite.read_case(script)
    assert case.name == script.stem
    if script.stem.startswith("e"):
        assert case.error is not None
        assert not case.header
    else:
        assert case.error is None
        assert case.header


def test_a_case_upstream_skips_reads_its_expected_rows() -> None:
    """A case upstream skips still runs."""
    script = WIDE_TABLE / "a21_single_path_on_ambiguous_model.ost"
    assert "\nskip(" in script.read_text(encoding="utf-8")
    case = suite.read_case(script)
    assert case.model == "stores_ambiguous_model"
    assert case.header == ["year", "total_returns"]
    assert case.rows == [[Decimal("2023"), Decimal("10")], [Decimal("2024"), Decimal("25")]]


def test_the_json_binding_case_reads_its_expected_result() -> None:
    """A JSON result binding case."""
    case = suite.read_case(WIDE_TABLE / "a27_json_same_metric_name.ost")
    assert case.binding == "json"
    assert case.header == ["customers.region", "orders.total_amount", "returns.total_amount"]
    assert case.rows == [["EAST", Decimal("350"), Decimal("25")], ["NORTH", None, Decimal("10")],
                         ["WEST", Decimal("300"), None]]
    assert "a27_json_same_metric_name" in [c.name for c in suite.row_cases()]


def test_the_json_alias_case_reads_its_header() -> None:
    case = suite.read_case(WIDE_TABLE / "a28_json_aliases.ost")
    assert case.header == ["area", "orders.total_amount", "returned", "revenue_per_customer"]
    assert case.rows[0] == ["EAST", Decimal("350"), Decimal("25"), Decimal("175.00")]
