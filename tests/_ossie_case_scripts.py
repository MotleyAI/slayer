"""The one reader of upstream's case scripts, failing closed: ``compliance/wide_table/<id>.ost`` (``executeLower`` or
``executeJson``) and ``compliance/query/<id>.ost`` (``executeExpand``)."""

from __future__ import annotations

import functools
import json
import re
from collections.abc import Callable, Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, NoReturn

from pydantic import BaseModel, ConfigDict, ValidationError

from tests._ossie_gate import corpus_root

Cell = Decimal | str | None

WIDE_TABLE = corpus_root() / "compliance" / "wide_table"
QUERY = corpus_root() / "compliance" / "query"

_RAW_OPEN = re.compile(r"\{([A-Za-z0-9_]*)\|")
_RAW_LINE = re.compile(r">[ \t]*(?=\{[A-Za-z0-9_]*\|)")
_RAW_TYPE = re.compile(r"[ \t]*:[ \t]*\w+[ \t]*")
_COMMAND = re.compile(r"([A-Za-z_]\w*)[ \t]*\((.*)\)", re.DOTALL)
_ERROR = re.compile(r"> error: (E_[A-Z0-9_]+)(?::.*)?")
_BORDER = re.compile(r"\+(?:-+\+)+")
_NUMBER = re.compile(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?")
_OUTPUT = (">", "+", "|")
#: ``set`` and ``skip`` are read and ignored: upstream's ``skip`` marks a gap of its own runner.
_SETUP = frozenset({"connect", "set", "modelFile", "modelInline", "skip"})
_QUERY_ERROR = "> error:"
_ORDER_BY = re.compile(r"\bORDER\s+BY\b", re.IGNORECASE)
_PLAIN_SQL = re.compile(r"(?:SELECT|WITH)\b", re.IGNORECASE)


class CaseScriptError(ValueError):
    """A case script the reader cannot read."""


class JsonColumn(BaseModel):
    """A column of an expected JSON result binding."""

    model_config = ConfigDict(extra="forbid", strict=True)

    name: str
    expression: str
    sql_name: str


class WideCase(BaseModel):
    """A wide-table case: its data, model, query, and expected rows or error code; ``binding`` the result binding its
    script reads (``executeLower``: sql, ``executeJson``: json), ``json_columns`` a JSON case's expected columns."""

    name: str
    data: str
    data_path: Path
    model: str
    model_path: Path
    query: dict[str, Any]
    binding: Literal["sql", "json"] = "sql"
    header: list[str] = []
    rows: list[list[Cell]] = []
    error: str | None = None
    json_columns: list[JsonColumn] = []


class QueryCase(BaseModel):
    """A query case: its data, model, SQL text and expected table or error; ``ordered`` when the query has
    ``ORDER BY``; ``inline_models`` the models the script defines inline before it, by name."""

    name: str
    script: str
    data: str
    data_path: Path
    model: str
    model_path: Path
    query: str
    header: list[str] = []
    rows: list[list[Cell]] = []
    ordered: bool
    error: str | None = None
    inline_models: dict[str, str] = {}


class FixtureEntry(BaseModel):
    """A fixture a case script ``connect``s to and a model it loads with ``modelFile``."""

    model_config = ConfigDict(frozen=True)

    connect: str
    sql_path: Path
    model: str
    model_path: Path


class _Output(BaseModel):
    kind: str  # "raw", "error", "table" or "other"
    line: int
    lines: list[str] = []


class _Script:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.text = path.read_text(encoding="utf-8")

    def line(self, pos: int) -> int:
        return self.text.count("\n", 0, pos) + 1

    def fail(self, message: str, line: int | None = None) -> NoReturn:
        where = f"{self.path}:{line}" if line is not None else str(self.path)
        raise CaseScriptError(f"{where}: {message}")

    def line_end(self, pos: int) -> int:
        end = self.text.find("\n", pos)
        return len(self.text) if end == -1 else end


def _atom_end(text: str, i: int) -> int | None:
    """The end of the string, raw string or comment starting at ``i``: None when none starts there, -1 if open."""
    char = text[i]
    if char in "\"'":
        j = i + 1
        while True:
            k = text.find(char, j)
            if k == -1:
                return -1
            if text.startswith(char, k + 1):
                j = k + 2
                continue
            return k + 1
    if text.startswith("/*", i):
        k = text.find("*/", i + 2)
        return -1 if k == -1 else k + 2
    if text.startswith("--", i):
        k = text.find("\n", i)
        return len(text) if k == -1 else k
    raw = _RAW_OPEN.match(text, i)
    if raw:
        close = f"|{raw.group(1)}}}"
        k = text.find(close, raw.end())
        return -1 if k == -1 else k + len(close)
    return None


def _scan_command(script: _Script, start: int) -> tuple[int, str]:
    """The end of the command at ``start`` (its line's end) and its text without comments or the ``;``."""
    text, line = script.text, script.line(start)
    out: list[str] = []
    depth, i = 0, start
    while i < len(text):
        end = _atom_end(text, i)
        if end == -1:
            script.fail("unterminated string, raw string or comment", line)
        if end is not None:
            out.append(" " if text[i] in "-/" else text[i:end])
            i = end
            continue
        char = text[i]
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
            if depth < 0:
                script.fail(f"unmatched {char!r}", line)
        elif char == ";" and depth == 0:
            line_end = script.line_end(i)
            if not text[i + 1:line_end].strip():
                return line_end, "".join(out)
        out.append(char)
        i += 1
    script.fail("unterminated command", line)


def _split_args(script: _Script, args: str, line: int) -> list[str]:
    """Top-level comma-separated arguments; an unbalanced bracket fails."""
    out: list[str] = []
    depth, start, i = 0, 0, 0
    while i < len(args):
        end = _atom_end(args, i)
        if end == -1:
            script.fail("unterminated string", line)
        if end is not None:
            i = end
            continue
        char = args[i]
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
            if depth < 0:
                script.fail(f"unmatched {char!r}", line)
        elif char == "," and depth == 0:
            out.append(args[start:i].strip())
            start = i + 1
        i += 1
    if depth:
        script.fail("unbalanced brackets", line)
    last = args[start:].strip()
    return [*out, last] if out or last else out


def _string(script: _Script, arg: str, line: int) -> str:
    quote = arg[:1]
    if quote not in ("'", '"') or len(arg) < 2 or arg[-1] != quote or quote in arg[1:-1].replace(quote * 2, ""):
        script.fail(f"expected a string, got {arg!r}", line)
    return arg[1:-1].replace(quote * 2, quote)


def _raw(script: _Script, arg: str, line: int) -> str:
    """A raw string argument ``{tag| … |tag}``'s text."""
    opened = _RAW_OPEN.match(arg)
    if not opened or _atom_end(arg, 0) != len(arg):
        script.fail(f"expected a raw string, got {arg[:40]!r}", line)
    return arg[opened.end():len(arg) - len(opened.group(1)) - 2]


def _strings(script: _Script, args: list[str], count: int, name: str, line: int) -> list[str]:
    if len(args) != count:
        script.fail(f"{name} takes {count} argument(s), got {len(args)}", line)
    return [_string(script, a, line) for a in args]


def _read_outputs(script: _Script, pos: int) -> tuple[int, list[_Output]]:
    """The output lines directly after a command, from ``pos`` (a line start)."""
    text, outputs = script.text, []
    while pos < len(text) and text.startswith(_OUTPUT, pos):
        line, end = script.line(pos), script.line_end(pos)
        raw = _RAW_LINE.match(text, pos)
        if raw:
            close = _atom_end(text, raw.end())
            if close is None or close == -1:
                script.fail("unterminated raw string", line)
            end = script.line_end(close)
            if not _RAW_TYPE.fullmatch(text, close, end):
                script.fail("expected ': <type>' after the raw string", script.line(close))
            opened = _RAW_OPEN.match(text, raw.end())
            assert opened is not None
            outputs.append(_Output(kind="raw", line=line, lines=[text[opened.end():close - len(opened.group(1)) - 2]]))
        elif text.startswith(("+", "|"), pos):
            if outputs and outputs[-1].kind == "table":
                outputs[-1].lines.append(text[pos:end].rstrip())
            else:
                outputs.append(_Output(kind="table", line=line, lines=[text[pos:end].rstrip()]))
        else:
            kind = "error" if text.startswith("> error:", pos) else "other"
            outputs.append(_Output(kind=kind, line=line, lines=[text[pos:end].rstrip()]))
        pos = end + 1
    return pos, outputs


def _cells(script: _Script, text: str, line: int) -> list[str]:
    """A table line's cells, stripped; a quoted cell may hold ``|``."""
    if len(text) < 2 or not (text.startswith("|") and text.endswith("|")):
        script.fail("malformed table row", line)
    inner, cells, current, i = text[1:-1], [], "", 0
    while i < len(inner):
        char = inner[i]
        if char == '"' and not current.strip():
            j = i + 1
            while j < len(inner) and inner[j] != '"':
                j += 2 if inner[j] == "\\" else 1
            if j >= len(inner):
                script.fail("unterminated quoted cell", line)
            current += inner[i:j + 1]
            i = j + 1
            continue
        if char == "|":
            cells.append(current.strip())
            current = ""
        else:
            current += char
        i += 1
    return [*cells, current.strip()]


def _quoted(script: _Script, cell: str, line: int) -> str:
    try:
        value = json.loads(cell)
    except json.JSONDecodeError:
        value = None
    if not isinstance(value, str):
        script.fail(f"malformed quoted cell {cell}", line)
    return value


def _cell(script: _Script, cell: str, line: int) -> Cell:
    """Empty is NULL, a quoted cell its JSON text, a number its exact value, anything else the text."""
    if cell == "":
        return None
    if cell.startswith('"'):
        return _quoted(script, cell, line)
    return Decimal(cell) if _NUMBER.fullmatch(cell) else cell


def _table(script: _Script, table: _Output) -> tuple[list[str], list[list[Cell]]]:
    lines = [(table.line + k, text) for k, text in enumerate(table.lines)]
    if len(lines) < 4:
        script.fail("a table needs a border, a header, a border, rows and a border", lines[-1][0])
    for at in (0, 2, -1):
        line, text = lines[at]
        if not _BORDER.fullmatch(text) or text != lines[0][1]:
            script.fail(f"malformed table border {text!r}", line)
    line, text = lines[1]
    header = [_quoted(script, c, line) if c.startswith('"') else c for c in _cells(script, text, line)]
    if len(header) != lines[0][1].count("+") - 1:
        script.fail("the header does not match the border", line)
    rows: list[list[Cell]] = []
    for line, text in lines[3:-1]:
        cells = _cells(script, text, line)
        if len(cells) != len(header):
            script.fail(f"a row of {len(cells)} cells under a header of {len(header)}", line)
        rows.append([_cell(script, c, line) for c in cells])
    return header, rows


def _error_code(script: _Script, outputs: list[_Output]) -> dict[str, Any]:
    """An error line's ``E_`` code; nothing may follow it."""
    first = outputs[0]
    match = _ERROR.fullmatch(first.lines[0])
    if not match:
        script.fail(f"an error line must start with an E_ code: {first.lines[0]!r}", first.line)
    if len(outputs) > 1:
        script.fail("an error case has no further output", outputs[1].line)
    return {"error": match.group(1)}


def _expected(script: _Script, outputs: list[_Output], line: int) -> dict[str, Any]:
    """``executeLower``'s output: one error line, or a raw-string lowering then a table."""
    if not outputs:
        script.fail("executeLower has no expected output", line)
    if outputs[0].kind == "error":
        return _error_code(script, outputs)
    return _expected_table(script, outputs, line)


def _json_cell(script: _Script, value: Any, line: int) -> Cell:
    """JSON ``null`` is NULL, a number its exact value, a boolean its text, a string itself."""
    if value is None or isinstance(value, (str, Decimal)):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    script.fail(f"a result value must be a scalar, got {value!r}", line)


def _expected_json(script: _Script, outputs: list[_Output], line: int) -> dict[str, Any]:
    """``executeJson``'s output: one error line, or the expected JSON result binding as a raw string."""
    if not outputs:
        script.fail("executeJson has no expected output", line)
    first = outputs[0]
    if first.kind == "error":
        return {"binding": "json", **_error_code(script, outputs)}
    if first.kind != "raw":
        script.fail("expected the JSON result binding", line)
    if len(outputs) > 1:
        script.fail("unexpected output after the JSON result binding", outputs[1].line)
    try:
        result = json.loads(first.lines[0], parse_float=Decimal, parse_int=Decimal)
    except json.JSONDecodeError as error:
        script.fail(f"the result is not JSON: {error}", first.line)
    if not isinstance(result, dict) or set(result) != {"columns", "rows"} or not isinstance(result["columns"], list) \
            or not isinstance(result["rows"], list):
        script.fail("the result is an object of columns and rows", first.line)
    try:
        columns = [JsonColumn.model_validate(c) for c in result["columns"]]
    except ValidationError as error:
        script.fail(f"a malformed result column: {error}", first.line)
    names = [c.name for c in columns]
    rows: list[list[Cell]] = []
    for row in result["rows"]:
        if not isinstance(row, dict) or set(row) != set(names):
            script.fail(f"a result row must hold exactly the columns {names}: {row!r}", first.line)
        rows.append([_json_cell(script, row[n], first.line) for n in names])
    return {"binding": "json", "header": names, "rows": rows, "json_columns": columns}


def _expected_table(script: _Script, outputs: list[_Output], line: int) -> dict[str, Any]:
    """A raw-string lowering (skipped), then the expected table."""
    if not outputs:
        script.fail("the query has no expected output", line)
    first = outputs[0]
    if first.kind != "raw":
        if first.kind == "table":
            script.fail("expected a lowering before the table", line)
        script.fail(f"unexpected output {first.lines[0]!r}", first.line)
    if len(outputs) == 1:
        script.fail("expected a table after the lowering", line)
    if outputs[1].kind != "table":
        script.fail("expected a table after the lowering", outputs[1].line)
    if len(outputs) > 2:
        script.fail("unexpected output after the table", outputs[2].line)
    header, rows = _table(script, outputs[1])
    return {"header": header, "rows": rows}


#: An execute command's reader: (script, raw arguments, outputs, line, models loaded so far — a file's path or an inline
#: model's text — and cases so far) → a case.
_Execute = Callable[[_Script, str, list[_Output], int, dict[str, Path | str], list[dict[str, Any]]], dict[str, Any]]


def _skip_plain_sql(script: _Script, outputs: list[_Output], line: int) -> None:
    """A SQL statement over the source tables is upstream's own check: its one table is read, and it is not run."""
    if len(outputs) != 1 or outputs[0].kind != "table":
        script.fail("a SQL statement is followed by one table", outputs[0].line if outputs else line)
    _table(script, outputs[0])


def _read_script(path: Path, *, execute: Mapping[str, _Execute],
                 plain_sql: bool = False) -> tuple[str, Path, list[dict[str, Any]]]:
    """The script's ``connect`` name, that fixture's SQL beside it (``<name>/<name>.sql``) and the cases of its
    ``execute`` commands, each read by its reader; anything unrecognised or missing raises ``CaseScriptError``."""
    script = _Script(path)
    text, pos = script.text, 0
    data: str | None = None
    models: dict[str, Path | str] = {}
    found: list[dict[str, Any]] = []
    while pos < len(text):
        end = script.line_end(pos)
        stripped = text[pos:end].strip()
        if not stripped or stripped.startswith("#"):
            pos = end + 1
            continue
        line = script.line(pos)
        if stripped.startswith(_OUTPUT):
            script.fail("output does not follow a command", line)
        end, command = _scan_command(script, pos + len(text[pos:end]) - len(text[pos:end].lstrip()))
        if plain_sql and _PLAIN_SQL.match(command.strip()):
            pos, outputs = _read_outputs(script, end + 1)
            _skip_plain_sql(script, outputs, line)
            continue
        parsed = _COMMAND.fullmatch(command.strip())
        if not parsed:
            script.fail(f"not a command: {command.strip()!r}", line)
        name = parsed.group(1)
        if name not in execute and name not in _SETUP:
            script.fail(f"unknown command {name}", line)
        pos, outputs = _read_outputs(script, end + 1)
        if name in execute:
            found.append(execute[name](script, parsed.group(2), outputs, line, models, found))
            continue
        args = _split_args(script, parsed.group(2), line)
        if outputs:
            script.fail(f"{name} has no output", outputs[0].line)
        if name == "connect":
            (connected,) = _strings(script, args, 1, name, line)
            if data is not None:
                script.fail(f"repeated connect({connected!r})", line)
            data = connected
            if not (path.parent / data / f"{data}.sql").is_file():
                script.fail(f"connect({data!r}) names no fixture: {path.parent / data / f'{data}.sql'} is missing", line)
        elif name in ("modelFile", "modelInline"):
            if len(args) != 2:
                script.fail(f"{name} takes 2 argument(s), got {len(args)}", line)
            model = _string(script, args[0], line)
            if model in models:
                script.fail(f"model {model!r} loaded twice", line)
            if name == "modelInline":
                models[model] = _raw(script, args[1], line)
                continue
            model_path = path.parent / _string(script, args[1], line)
            if not model_path.is_file():
                script.fail(f"modelFile({model!r}) names a missing file {model_path}", line)
            models[model] = model_path
    if not found:
        script.fail(f"no {' or '.join(execute)}")
    if data is None:
        script.fail("no connect")
    return data, path.parent / data / f"{data}.sql", found


def _wide_query(script: _Script, raw: str, line: int, models: dict[str, Path | str], found: list[dict[str, Any]],
                *, command: str) -> dict[str, Any]:
    """A wide-table command's model and JSON query; a script runs one."""
    if found:
        script.fail(f"a second wide-table query ({command})", line)
    args = _split_args(script, raw, line)
    if len(args) != 2:
        script.fail(f"{command} takes a model and a query", line)
    model = _string(script, args[0], line)
    loaded = models.get(model)
    if not isinstance(loaded, Path):
        script.fail(f"{command} names model {model!r}, not one modelFile loads", line)
    try:
        query = json.loads(args[1])
    except json.JSONDecodeError as error:
        script.fail(f"the query is not JSON: {error}", line)
    if not isinstance(query, dict):
        script.fail("the query is not a JSON object", line)
    return {"model": model, "model_path": loaded, "query": query}


def _lower(script: _Script, raw: str, outputs: list[_Output], line: int, models: dict[str, Path | str],
           found: list[dict[str, Any]]) -> dict[str, Any]:
    return {**_wide_query(script, raw, line, models, found, command="executeLower"), **_expected(script, outputs, line)}


def _json(script: _Script, raw: str, outputs: list[_Output], line: int, models: dict[str, Path | str],
          found: list[dict[str, Any]]) -> dict[str, Any]:
    return {**_wide_query(script, raw, line, models, found, command="executeJson"),
            **_expected_json(script, outputs, line)}


def read_case(path: Path) -> WideCase:
    """The wide-table case ``path`` holds."""
    data, data_path, (case,) = _read_script(path, execute={"executeLower": _lower, "executeJson": _json})
    return WideCase(name=path.stem, data=data, data_path=data_path, **case)


def cases(root: Path | None = None) -> list[WideCase]:
    """The wide-table cases under ``root`` (default: the corpus root)."""
    wide = WIDE_TABLE if root is None else root / "compliance" / "wide_table"
    return [read_case(p) for p in sorted(wide.glob("*.ost"))]


def row_cases() -> list[WideCase]:
    return [c for c in cases() if c.name.startswith("a")]


def _has_top_level_order_by(script: _Script, query: str, line: int) -> bool:
    """Whether the outermost statement orders its rows: an ``ORDER BY`` outside every parenthesis and string."""
    depth, i = 0, 0
    while i < len(query):
        end = _atom_end(query, i)
        if end == -1:
            script.fail("unterminated string in the query", line)
        if end is not None:
            i = end
            continue
        if query[i] == "(":
            depth += 1
        elif query[i] == ")":
            depth -= 1
        elif depth == 0 and _ORDER_BY.match(query, i):
            return True
        i += 1
    return False


def _expected_query(script: _Script, outputs: list[_Output], line: int) -> dict[str, Any]:
    """``executeExpand``'s output: one error line (its text upstream's, never compared), or a lowering then a table."""
    if outputs and outputs[0].kind == "error":
        if len(outputs) > 1:
            script.fail("an error case has no further output", outputs[1].line)
        text = outputs[0].lines[0][len(_QUERY_ERROR):].strip()
        if not text:
            script.fail("an error line names its error", outputs[0].line)
        return {"error": text}
    return _expected_table(script, outputs, line)


def _expand(script: _Script, raw: str, outputs: list[_Output], line: int, models: dict[str, Path | str],
            _found: list[dict[str, Any]]) -> dict[str, Any]:
    query = raw.strip()
    if not query:
        script.fail("executeExpand takes a query", line)
    files = [(name, loaded) for name, loaded in models.items() if isinstance(loaded, Path)]
    if len(files) != 1:
        script.fail(f"executeExpand runs on the one model file a script loads, and {len(files)} are loaded", line)
    (model, model_path), = files
    inline = {name: text for name, text in models.items() if isinstance(text, str)}
    return {"model": model, "model_path": model_path, "query": query, "inline_models": inline,
            "ordered": _has_top_level_order_by(script, query, line), **_expected_query(script, outputs, line)}


def read_query_cases(path: Path) -> list[QueryCase]:
    """Every query case ``path`` holds, in order: the first named for the script, the next ``<script>.2``, …"""
    data, data_path, found = _read_script(path, execute={"executeExpand": _expand}, plain_sql=True)
    return [QueryCase(name=path.stem if n == 1 else f"{path.stem}.{n}", script=path.stem, data=data,
                      data_path=data_path, **case)
            for n, case in enumerate(found, start=1)]


def query_cases(root: Path | None = None) -> list[QueryCase]:
    """The query cases under ``root`` (default: the corpus root)."""
    query = QUERY if root is None else root / "compliance" / "query"
    return [case for p in sorted(query.glob("*.ost")) for case in read_query_cases(p)]


@functools.cache
def _inventory(root: Path) -> tuple[FixtureEntry, ...]:
    claimed: dict[tuple[str, str], tuple[Path, str]] = {}
    entries: dict[FixtureEntry, None] = {}
    scripts = [(f"{c.name}.ost", c.data, c.data_path, c.model, c.model_path) for c in cases(root)]
    scripts += [(f"{c.script}.ost", c.data, c.data_path, c.model, c.model_path) for c in query_cases(root)]
    for script, connect, sql_path, model, model_path in scripts:
        for kind, name, file in (("fixture", connect, sql_path), ("model", model, model_path)):
            first = claimed.setdefault((kind, name), (file, script))
            if first[0] != file:
                raise CaseScriptError(f"{kind} {name!r} is {first[0]} in {first[1]} but {file} in {script}")
        entries[FixtureEntry(connect=connect, sql_path=sql_path, model=model, model_path=model_path)] = None
    return tuple(entries)


def fixture_inventory(root: Path | None = None) -> list[FixtureEntry]:
    """Every (fixture, model) pair the case scripts under ``root`` (default: the corpus root) connect to and load."""
    return list(_inventory(corpus_root() if root is None else root))


def model_entry(model: str) -> FixtureEntry:
    """The corpus inventory's entry for ``model``."""
    found = [e for e in fixture_inventory() if e.model == model]
    if not found:
        raise KeyError(f"no case script loads model {model!r}")
    return found[0]


def fixture_sql(connect: str) -> Path:
    """The SQL of the fixture the corpus scripts ``connect`` to as ``connect``."""
    found = [e.sql_path for e in fixture_inventory() if e.connect == connect]
    if not found:
        raise KeyError(f"no case script connects to {connect!r}")
    return found[0]
