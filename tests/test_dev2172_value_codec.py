"""One encoding of each result value on every output path (spec: results/value-encoding; system principle 9)."""

from __future__ import annotations

import csv
import datetime as dt
import io
import json
import math
import uuid
from collections.abc import Callable, Iterator
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.format import JsonText, NumberFormat, NumberFormatType, encode_json, encode_text
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.engine.response_meta import FieldMetadata, ResponseAttributes
from slayer.mcp.server import create_mcp_server
from slayer.pg_facade import protocol as proto
from slayer.pg_facade.types import value_to_binary, value_to_text
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._dev2172_fixtures import strict_json
from tests._wire_fixtures import flight_run
from tests.facade._served_catalog import served

DS = "vals_ds"
COL = "vals.v"
QUERY = {"population": "vals", "dimensions": ["vals.v"], "limit": 5}
UID = uuid.UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
BIG = Decimal("12345678901234567890.12")
PLUS_TWO = dt.timezone(dt.timedelta(hours=2))


class Case(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)
    id: str
    value: Any
    #: The JSON form, parsed by ``strict_json``.
    json_form: Any
    #: The text form; ``None`` → compared through ``read_text``.
    text: str | None = None
    #: Raw text the JSON output must contain verbatim (exact number digits).
    raw: str | None = None
    #: The value lands in a text-typed column on the Postgres wire and Arrow Flight.
    wire: bool = False
    #: Reads a text form back for comparison when ``text`` is ``None``.
    read_text: Callable[[str], Any] | None = None
    #: The column's number format.
    format: NumberFormat | None = None


def _ts(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text)


def _offset(text: str) -> tuple[dt.datetime, dt.timedelta | None]:
    parsed = dt.datetime.fromisoformat(text)
    return parsed, parsed.utcoffset()


CASES: list[Case] = [
    Case(id="list", value=["Oslo", 'a "b" \\c', True, None, 1], json_form=["Oslo", 'a "b" \\c', True, None, 1],
         read_text=strict_json, wire=True),
    Case(id="dict", value={"a": [1, "x"], "b": None}, json_form={"a": [1, "x"], "b": None}, read_text=strict_json,
         wire=True),
    Case(id="dict-non-string-keys", value={1: "a", UID: "b"}, json_form={"1": "a", str(UID): "b"},
         read_text=strict_json, wire=True),
    Case(id="uuid", value=UID, json_form=str(UID), text=str(UID), wire=True),
    Case(id="bytes", value=b"\xde\xad\xbe\xef", json_form="\\xdeadbeef", text="\\xdeadbeef", wire=True),
    Case(id="interval", value=dt.timedelta(days=1, hours=2), json_form="P1DT2H", text="P1DT2H", wire=True),
    Case(id="interval-fraction", value=dt.timedelta(days=1, hours=2, minutes=3, seconds=4.5),
         json_form="P1DT2H3M4.5S", text="P1DT2H3M4.5S", wire=True),
    Case(id="interval-negative", value=-dt.timedelta(hours=1, minutes=30), json_form="-PT1H30M", text="-PT1H30M",
         wire=True),
    Case(id="decimal", value=BIG, json_form=BIG, text=str(BIG), raw=str(BIG)),
    Case(id="decimal-exponent", value=Decimal("1E+3"), json_form=Decimal("1E+3"), text="1E+3", raw="1E+3"),
    Case(id="decimal-nan", value=Decimal("NaN"), json_form=None, text="NaN"),
    Case(id="decimal-infinity", value=Decimal("-Infinity"), json_form=None, text="-Infinity"),
    Case(id="float-nan", value=math.nan, json_form=None, text="NaN"),
    Case(id="float-infinity", value=math.inf, json_form=None, text="Infinity"),
    Case(id="float-negative-infinity", value=-math.inf, json_form=None, text="-Infinity"),
    Case(id="list-non-finite", value=[1.5, math.nan, math.inf, Decimal("NaN")],
         json_form=[Decimal("1.5"), None, None, None], read_text=strict_json, wire=True),
    Case(id="list-decimal", value=[BIG, Decimal("1E+3")], json_form=[BIG, Decimal("1E+3")], read_text=strict_json,
         raw=str(BIG), wire=True),
    Case(id="date", value=dt.date(2024, 2, 29), json_form="2024-02-29", text="2024-02-29"),
    Case(id="time", value=dt.time(10, 30), json_form="10:30:00", text="10:30:00"),
    Case(id="time-fraction", value=dt.time(10, 30, 0, 123456), json_form="10:30:00.123456", text="10:30:00.123456"),
    Case(id="timestamp", value=dt.datetime(2024, 2, 29, 10, 30), json_form="2024-02-29T10:30:00", read_text=_ts),
    Case(id="timestamp-tz", value=dt.datetime(2024, 2, 29, 10, 30, tzinfo=PLUS_TWO),
         json_form="2024-02-29T10:30:00+02:00", read_text=_offset),
    Case(id="list-temporal", value=[dt.date(2024, 2, 29), dt.datetime(2024, 2, 29, 10, 30, tzinfo=PLUS_TWO)],
         json_form=["2024-02-29", "2024-02-29T10:30:00+02:00"], read_text=strict_json, wire=True),
    Case(id="nested", value=[{"id": UID, "raw": b"\x01", "span": dt.timedelta(hours=2),
                              "n": [Decimal("1.10"), math.nan], "on": dt.date(2024, 1, 5)}],
         json_form=[{"id": str(UID), "raw": "\\x01", "span": "PT2H", "n": [Decimal("1.10"), None],
                "on": "2024-01-05"}], read_text=strict_json, wire=True),
    Case(id="dict-nested", value={"k": [UID, {"d": dt.date(2024, 1, 5), "b": b"\xff"}]},
         json_form={"k": [str(UID), {"d": "2024-01-05", "b": "\\xff"}]}, read_text=strict_json, wire=True),
    Case(id="text", value="plain", json_form="plain", text="plain", wire=True),
    Case(id="integer", value=7, json_form=7, text="7"),
    Case(id="boolean", value=True, json_form=True),
    Case(id="json-object", value=JsonText('{"a":[1,"x"]}'), json_form={"a": [1, "x"]}, text='{"a":[1,"x"]}',
         raw='{"a":[1,"x"]}', wire=True),
    Case(id="json-object-spaced", value=JsonText('{ "a" : 1 }'), json_form={"a": 1}, text='{ "a" : 1 }',
         raw='{ "a" : 1 }', wire=True),
    Case(id="json-array", value=JsonText('[1, "x", null]'), json_form=[1, "x", None], text='[1, "x", null]',
         raw='[1, "x", null]', wire=True),
    Case(id="json-string", value=JsonText('"abc"'), json_form="abc", text='"abc"', wire=True),
    Case(id="json-number", value=JsonText(str(BIG)), json_form=BIG, text=str(BIG), raw=str(BIG), wire=True),
    Case(id="json-number-trailing-zero", value=JsonText("1.50"), json_form=Decimal("1.50"), text="1.50", raw="1.50",
         wire=True),
    Case(id="json-true", value=JsonText("true"), json_form=True, text="true", wire=True),
    Case(id="json-null", value=JsonText("null"), json_form=None, text="null", wire=True),
    Case(id="json-duplicate-keys", value=JsonText('{"a":1,"a":2}'), json_form={"a": 2}, text='{"a":1,"a":2}',
         raw='{"a":1,"a":2}', wire=True),
    Case(id="json-nan", value=JsonText("NaN"), json_form="NaN", text="NaN", wire=True),
    Case(id="json-infinity", value=JsonText("Infinity"), json_form="Infinity", text="Infinity", wire=True),
    Case(id="json-negative-infinity", value=JsonText("-Infinity"), json_form="-Infinity", text="-Infinity",
         wire=True),
    Case(id="json-nested-nan", value=JsonText("[1, NaN]"), json_form="[1, NaN]", text="[1, NaN]", wire=True),
    Case(id="json-invalid", value=JsonText("{a:1}"), json_form="{a:1}", text="{a:1}", wire=True),
    Case(id="json-trailing-comma", value=JsonText("[1,]"), json_form="[1,]", text="[1,]", wire=True),
    Case(id="list-of-json", value=[JsonText('{"b":2}'), JsonText("null"), None],
         json_form=[{"b": 2}, None, None], read_text=strict_json, raw='{"b":2}', wire=True),
    Case(id="list-of-invalid-json", value=[JsonText("NaN")], json_form=["NaN"], read_text=strict_json, wire=True),
    Case(id="dict-holding-json", value={"k": JsonText('[1,{"c":null}]')}, json_form={"k": [1, {"c": None}]},
         read_text=strict_json, raw='[1,{"c":null}]', wire=True),
]
WIRE_CASES = [c for c in CASES if c.wire]

_FORMATS = {
    "integer": NumberFormat(type=NumberFormatType.INTEGER),
    "float": NumberFormat(type=NumberFormatType.FLOAT),
    "currency": NumberFormat(type=NumberFormatType.CURRENCY, precision=2),
    "percent": NumberFormat(type=NumberFormatType.PERCENT),
}
_FORMATTED_VALUES = [
    Case(id="275165", value=275165, json_form=275165, text="275165"),
    Case(id="0.13912", value=0.13912, json_form=Decimal("0.13912"), text="0.13912", raw="0.13912"),
    Case(id="decimal", value=BIG, json_form=BIG, text=str(BIG), raw=str(BIG)),
    Case(id="2**70", value=2**70, json_form=2**70, text=str(2**70), raw=str(2**70)),
    Case(id="nan", value=math.nan, json_form=None, text="NaN"),
    Case(id="infinity", value=math.inf, json_form=None, text="Infinity"),
    Case(id="null", value=None, json_form=None, text=""),
]
#: Cells of a column with a number format, returned with no display-format opt-in.
FORMATTED_CASES = [v.model_copy(update={"id": f"{name}-{v.id}", "format": fmt})
                   for name, fmt in _FORMATS.items() for v in _FORMATTED_VALUES]


def _expected_text(case: Case) -> Any:
    """What ``_read_text`` must give back: the text, the parsed JSON, or the temporal JSON string read back."""
    if case.text is not None:
        return case.text
    assert case.read_text is not None, case.id
    return case.json_form if case.read_text is strict_json else case.read_text(case.json_form)


def _read_text(case: Case, text: str) -> Any:
    if case.text is not None:
        return text
    assert case.read_text is not None, case.id
    return case.read_text(text)


def _response(value: Any, fmt: NumberFormat | None = None) -> SlayerResponse:
    attributes = ResponseAttributes(dimensions={COL: FieldMetadata(format=fmt)} if fmt is not None else {})
    return SlayerResponse(data=[{COL: value}], columns=[COL], attributes=attributes)


@pytest.fixture
def serve(monkeypatch: pytest.MonkeyPatch) -> Callable[..., None]:
    """Make every engine execution return one row whose ``vals.v`` cell is the given value, in a column of the given
    number format."""
    def install(value: Any, fmt: NumberFormat | None = None) -> None:
        async def fake_execute(self: SlayerQueryEngine, *args: Any, **kwargs: Any) -> SlayerResponse:
            return _response(value, fmt)
        monkeypatch.setattr(SlayerQueryEngine, "execute", fake_execute)
    return install


@pytest.fixture(scope="module")
def store_dir(tmp_path_factory: pytest.TempPathFactory) -> str:
    return str(tmp_path_factory.mktemp("dev2172-codec-store"))


@pytest.fixture(scope="module")
def mcp_server(store_dir: str) -> Any:
    return create_mcp_server(storage=YAMLStorage(base_dir=store_dir))


@pytest.fixture(scope="module")
def rest_client(store_dir: str) -> Iterator[TestClient]:
    with TestClient(create_app(storage=YAMLStorage(base_dir=store_dir))) as client:
        yield client


# --------------------------------------------------------------------------- #
# Output paths
# --------------------------------------------------------------------------- #
async def _mcp(server: Any, fmt: str) -> str:
    blocks = (await server.call_tool(name="query", arguments={"query": QUERY, "format": fmt})).content
    return blocks[0].text


async def mcp_json(server: Any) -> tuple[str, Any]:
    text = await _mcp(server, "json")
    payload = strict_json(text)
    rows = payload["data"] if isinstance(payload, dict) else payload
    return text, rows[0][COL]


async def mcp_csv(server: Any) -> str:
    text = await _mcp(server, "csv")
    body = "\n".join(line for line in text.splitlines() if not line.startswith("#"))
    rows = list(csv.reader(io.StringIO(body)))
    assert rows[0] == [COL]
    if len(rows) == 1:  # csv.reader drops a lone empty cell's blank line
        assert await _mcp_csv_data_line(server) == ""
        return ""
    return rows[1][0]


async def _mcp_csv_data_line(server: Any) -> str:
    """The one data line of a one-column, one-row MCP csv output, unparsed."""
    body = [line for line in (await _mcp(server, "csv")).split("\n") if not line.startswith("#")]
    assert body[0] == COL
    return body[1]


async def mcp_markdown(server: Any) -> str:
    text = await _mcp(server, "markdown")
    row = text.splitlines()[2]
    assert row.startswith("| "), row
    assert row.endswith(" |"), row
    return row[2:-2]


def rest(client: TestClient) -> tuple[str, Any]:
    resp = client.post("/query", json=QUERY)
    assert resp.status_code == 200, resp.text
    return resp.text, strict_json(resp.text)["data"][0][COL]


def cli_json(store: str) -> tuple[str, Any]:
    result = run_cli_in_process(["query", json.dumps(QUERY), "--storage", store, "--format", "json"])
    assert result.returncode == 0, result.stderr
    return result.stdout, strict_json(result.stdout)[0][COL]


def cli_table(store: str) -> str:
    result = run_cli_in_process(["query", json.dumps(QUERY), "--storage", store])
    assert result.returncode == 0, result.stderr
    lines = result.stdout.splitlines()
    assert lines[0] == COL
    return lines[2]


def pg_text(value: Any) -> str:
    raw = value_to_text(value, proto.OID_TEXT)
    assert raw is not None
    return raw.decode("utf-8")


def pg_binary(value: Any) -> str:
    raw = value_to_binary(value, proto.OID_TEXT)
    assert raw is not None
    return raw.decode("utf-8")


#: The served table whose ``v`` has each type.
VALS_TABLES = {DataType.STRING: "vals", DataType.FLOAT: "vals_float", DataType.INTEGER: "vals_int"}


def _vals_dataset(name: str, field_type: DataType) -> SlayerDataset:
    return SlayerDataset(name=name, source=name, data_source=DS,
                       fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                DatasetField(name="v", datatype=field_type)], primary_key=['id'])


@pytest.fixture(scope="module")
def flight_port(tmp_path_factory: pytest.TempPathFactory) -> Iterator[int]:
    """A Flight server over one ``vals`` table per column type; its engine returns what ``serve`` installs."""
    datasets = [_vals_dataset(name, field_type) for field_type, name in VALS_TABLES.items()]
    with served(tmp_path_factory.mktemp("codec-wire"), {DS: datasets}) as catalog:
        yield catalog.flight_port


def flight_cell(port: int, value: Any, *, field_type: DataType = DataType.STRING) -> Any:
    """The cell a Flight client reads when the engine returns ``value`` for a column of ``field_type``."""
    name = VALS_TABLES[field_type]

    async def fake_execute(self: SlayerQueryEngine, *args: Any, **kwargs: Any) -> SlayerResponse:
        return SlayerResponse(data=[{f"{name}.v": value}], columns=[f"{name}.v"])

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(SlayerQueryEngine, "execute", fake_execute)
        table = flight_run(port, f"SELECT v FROM {name}")
    if field_type is DataType.STRING:
        assert table.schema.field("v").type == pa.utf8()
    return table.to_pylist()[0]["v"]


# --------------------------------------------------------------------------- #
# JSON form: MCP json, REST /query, CLI json
# --------------------------------------------------------------------------- #
JSON_PATHS = ("mcp-json", "rest", "cli-json")


async def _json_output(path: str, *, mcp_server: Any, rest_client: TestClient, store_dir: str) -> tuple[str, Any]:
    if path == "mcp-json":
        return await mcp_json(mcp_server)
    if path == "rest":
        return rest(rest_client)
    return cli_json(store_dir)


@pytest.mark.parametrize("path", JSON_PATHS)
@pytest.mark.parametrize("case", CASES + FORMATTED_CASES, ids=lambda c: c.id)
async def test_json_form(case: Case, path: str, serve: Callable[..., None], mcp_server: Any,
                         rest_client: TestClient, store_dir: str) -> None:
    serve(case.value, case.format)
    raw, cell = await _json_output(path, mcp_server=mcp_server, rest_client=rest_client, store_dir=store_dir)
    assert cell == case.json_form
    assert type(cell) is type(case.json_form) or case.json_form is None
    if case.raw is not None:
        assert case.raw in raw, raw
        assert f'"{case.raw}"' not in raw, raw


# --------------------------------------------------------------------------- #
# Text form: MCP csv / markdown, CLI table, Postgres wire, Arrow Flight
# --------------------------------------------------------------------------- #
TEXT_PATHS = ("mcp-csv", "mcp-markdown", "cli-table")
WIRE_PATHS = ("pg-text", "pg-binary", "flight")


async def _text_output(path: str, value: Any, *, mcp_server: Any, store_dir: str, flight_port: int) -> str:
    if path == "mcp-csv":
        return await mcp_csv(mcp_server)
    if path == "mcp-markdown":
        return await mcp_markdown(mcp_server)
    if path == "cli-table":
        return cli_table(store_dir)
    if path == "pg-text":
        return pg_text(value)
    if path == "pg-binary":
        return pg_binary(value)
    return flight_cell(flight_port, value)


TEXT_CASES = [c for c in CASES if c.id != "boolean"] + FORMATTED_CASES
TEXT_MATRIX = [(c, p) for c in TEXT_CASES for p in TEXT_PATHS] + [(c, p) for c in WIRE_CASES for p in WIRE_PATHS]


@pytest.mark.parametrize(("case", "path"), TEXT_MATRIX, ids=lambda x: x if isinstance(x, str) else x.id)
async def test_text_form(case: Case, path: str, serve: Callable[..., None], mcp_server: Any,
                         store_dir: str, flight_port: int) -> None:
    serve(case.value, case.format)
    text = await _text_output(path, case.value, mcp_server=mcp_server, store_dir=store_dir, flight_port=flight_port)
    assert _read_text(case, text) == _expected_text(case)


@pytest.mark.parametrize("case", TEXT_CASES, ids=lambda c: c.id)
async def test_same_text_on_every_text_path(case: Case, serve: Callable[..., None], mcp_server: Any,
                                            store_dir: str, flight_port: int) -> None:
    serve(case.value, case.format)
    paths = TEXT_PATHS + (WIRE_PATHS if case.wire else ())
    texts = {p: await _text_output(p, case.value, mcp_server=mcp_server, store_dir=store_dir,
                                   flight_port=flight_port) for p in paths}
    assert len(set(texts.values())) == 1, texts


@pytest.mark.parametrize("case", CASES + FORMATTED_CASES, ids=lambda c: c.id)
async def test_same_json_on_every_json_path(case: Case, serve: Callable[..., None], mcp_server: Any,
                                            rest_client: TestClient, store_dir: str) -> None:
    serve(case.value, case.format)
    cells = [(await _json_output(p, mcp_server=mcp_server, rest_client=rest_client, store_dir=store_dir))[1]
             for p in JSON_PATHS]
    assert all(c == cells[0] for c in cells), cells


@pytest.mark.parametrize("case", [c for c in CASES if isinstance(c.value, (list, dict))], ids=lambda c: c.id)
async def test_list_and_json_text_is_the_json_form(case: Case, serve: Callable[..., None],
                                                   mcp_server: Any) -> None:
    """Inside a list or JSON text a value takes its JSON form, the same as MCP json returns."""
    serve(case.value)
    _raw, cell = await mcp_json(mcp_server)
    assert strict_json(pg_text(case.value)) == cell


# --------------------------------------------------------------------------- #
# Scenario pins
# --------------------------------------------------------------------------- #
class TestScenarios:
    def test_non_finite_scalar_is_native_on_the_postgres_wire(self) -> None:
        assert value_to_text(math.nan, proto.OID_FLOAT8) == b"NaN"
        assert value_to_text(math.inf, proto.OID_FLOAT8) == b"Infinity"
        assert value_to_text(-math.inf, proto.OID_FLOAT8) == b"-Infinity"

    def test_exact_decimal_on_the_postgres_wire(self) -> None:
        assert value_to_text(BIG, proto.OID_FLOAT8) == str(BIG).encode()

    def test_timezone_aware_timestamp_keeps_its_utc_conversion_on_the_postgres_wire(self) -> None:
        value = dt.datetime(2024, 2, 29, 10, 30, tzinfo=PLUS_TWO)
        assert value_to_text(value, proto.OID_TIMESTAMP) == b"2024-02-29 08:30:00"

    def test_boolean_text_form_is_lowercase(self) -> None:
        assert encode_text(True) == "true"
        assert value_to_text(False, proto.OID_TEXT) == b"false"
        assert encode_json({True: 1}) == '{"true": 1}'

    def test_boolean_wire_column_keeps_the_bool_shape(self) -> None:
        assert value_to_text(True, proto.OID_BOOL) == b"t"

    def test_null_stays_null_on_the_wire(self, flight_port: int) -> None:
        assert value_to_text(None, proto.OID_TEXT) is None
        assert flight_cell(flight_port, None) is None

    def test_flight_double_column_reads_a_decimal_as_a_float(self, flight_port: int) -> None:
        assert flight_cell(flight_port, Decimal("2.5"), field_type=DataType.FLOAT) == pytest.approx(2.5)

    def test_flight_int_column_reads_a_decimal_as_an_int(self, flight_port: int) -> None:
        cell = flight_cell(flight_port, Decimal("3"), field_type=DataType.INTEGER)
        assert cell == 3
        assert isinstance(cell, int)

    def test_flight_double_column_keeps_a_native_nan(self, flight_port: int) -> None:
        assert math.isnan(flight_cell(flight_port, math.nan, field_type=DataType.FLOAT))

    async def test_rest_body_keeps_the_declared_response_shape(self, serve: Callable[..., None],
                                                               rest_client: TestClient) -> None:
        serve(BIG)
        body = strict_json(rest_client.post("/query", json=QUERY).text)
        assert {"data", "row_count", "columns"} <= set(body)
        assert body["row_count"] == 1
        assert body["columns"] == [COL]

    @pytest.mark.parametrize("path", TEXT_PATHS)
    async def test_json_null_and_sql_null_differ_in_text_outputs(
        self, path: str, serve: Callable[..., None], mcp_server: Any, store_dir: str, flight_port: int,
    ) -> None:
        texts = {}
        for value in (JsonText("null"), None):
            serve(value)
            if path == "mcp-csv":  # csv.reader drops a lone empty cell's blank line
                texts[value] = await _mcp_csv_data_line(mcp_server)
            else:
                texts[value] = await _text_output(path, value, mcp_server=mcp_server, store_dir=store_dir,
                                                  flight_port=flight_port)
        assert texts[JsonText("null")] == "null"
        assert texts[None].strip() == ""

    def test_json_null_and_sql_null_differ_on_the_wire(self, flight_port: int) -> None:
        assert value_to_text(JsonText("null"), proto.OID_TEXT) == b"null"
        assert value_to_binary(JsonText("null"), proto.OID_TEXT) == b"null"
        assert flight_cell(flight_port, JsonText("null")) == "null"
        assert value_to_text(None, proto.OID_TEXT) is None
        assert flight_cell(flight_port, None) is None

    def test_rest_openapi_still_declares_query_response(self, rest_client: TestClient) -> None:
        schema = rest_client.get("/openapi.json").json()
        ok = schema["paths"]["/query"]["post"]["responses"]["200"]["content"]["application/json"]["schema"]
        assert ok == {"$ref": "#/components/schemas/QueryResponse"}


# --------------------------------------------------------------------------- #
# JSON text (a JSON-typed cell)
# --------------------------------------------------------------------------- #
class TestJsonText:
    def test_is_a_str_holding_the_text(self) -> None:
        value = JsonText('{"a":1}')
        assert isinstance(value, str)
        assert value == '{"a":1}'

    @pytest.mark.parametrize("text", ['{"a":1}', "[1,2]", '"abc"', "1.50", "null", "true"])
    def test_json_form_is_the_text_verbatim(self, text: str) -> None:
        assert encode_json(JsonText(text)) == text
        assert encode_json(JsonText(text), indent=2) == text

    @pytest.mark.parametrize("text", ["NaN", "Infinity", "-Infinity", "", "  ", "\n", "{a:1}", "[1,]", "'x'",
                                      '"a\nb"', "[1, NaN]", '{"a":1} x'])
    def test_text_not_strictly_valid_json_is_a_json_string(self, text: str) -> None:
        written = encode_json(JsonText(text))
        assert strict_json(written) == text
        assert encode_text(JsonText(text)) == text

    def test_verbatim_at_any_depth(self) -> None:
        payload = {"x": [JsonText('{"b":2}'), {"y": JsonText("null")}], "z": JsonText("NaN")}
        assert encode_json(payload) == '{"x": [{"b":2}, {"y": null}], "z": "NaN"}'

    def test_deep_nesting_stays_verbatim(self) -> None:
        deep = "[" * 3000 + "]" * 3000
        assert encode_json(JsonText(deep)) == deep
        assert encode_json([JsonText(deep)]) == f"[{deep}]"

    def test_text_form_is_verbatim(self) -> None:
        assert encode_text(JsonText('{ "a" : 1 }')) == '{ "a" : 1 }'
        assert encode_text([JsonText('{"a":1}'), JsonText("null")]) == '[{"a":1}, null]'

    def test_a_plain_string_holding_json_stays_a_json_string(self) -> None:
        assert encode_json('{"a":1}') == '"{\\"a\\":1}"'
        assert encode_json(["null"]) == '["null"]'

    def test_a_plain_dict_keeps_its_encoding(self) -> None:
        assert encode_json({"a": [1, "x"]}) == '{"a": [1, "x"]}'
        assert encode_text({"a": None}) == '{"a": null}'
