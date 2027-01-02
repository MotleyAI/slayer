"""A statement saved as a memory or dataset query keeps its text beside the JSON query, and reads back as written.

Spec: lang/stored-statements; lang/statement-inputs › A statement is accepted where a query is saved or searched by;
mcp/flavours › Stored queries are printed in the flavour's language.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core.enums import McpFlavor
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import _renamed_alike, printed_statement, statement_warning
from slayer.inspect.service import InspectService
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._composite_shop import SHOP_DS, customer_def, shop_engine
from tests._mcp_flavours import call, flavoured_server, statement_fences
from tests._ossie_l3_binding_fixtures import routed
from tests._slayer_sql_fixtures import converted
from tests._slayer_sql_surfaces import SCOTT_DS, open_store, scott_store, store_dir
from tests._stored_format_fixtures import snapshot
from tests.test_statement_inputs import DATASET_DOORS, DOORS, LEARNING, Outcome, create_on, save_on

#: A comment, line breaks and two spaces between keywords: kept as written.
SPACED = "-- payroll by job\nSELECT  emp.job, SUM(emp.sal) AS total\nFROM emp\nGROUP BY 1"
OTHER = "SELECT emp.job, SUM(emp.sal) AS total FROM emp WHERE emp.deptno = 20 GROUP BY 1"
TWO_CTE = ("WITH per_job AS (SELECT emp.job AS job, SUM(emp.sal) AS total FROM emp GROUP BY 1),\n"
           "     tops AS (SELECT MAX(per_job.total) AS top FROM per_job)\n"
           "SELECT tops.top FROM tops")
UNION = "SELECT emp.job FROM emp WHERE emp.deptno = 10\nUNION\nSELECT emp.job FROM emp WHERE emp.deptno = 20"
DATASET = "payroll"
MEMORY = "kb.payroll"
CREATE_DOORS = ("mcp json", "mcp sql", *DATASET_DOORS)
READ_BACK_DOORS = ("rest", "cli", "client", "remote client")
#: The datasource's own granularity, for the custom-bucket statement.
HALF = {"name": "half", "base": "month", "multiple": 6}
#: Statements each load-time rewrite of a stored query meets, and ones that leave values unset.
KEPT_TRUE = [
    pytest.param("SELECT date_trunc('month', emp.hiredate) AS m, COUNT(*) AS n FROM emp GROUP BY 1", None,
                 id="granularity"),
    pytest.param("SELECT date_trunc('half', emp.hiredate) AS h, COUNT(*) AS n FROM emp GROUP BY 1", None,
                 id="custom-bucket"),
    pytest.param("SELECT COUNT(*) AS n FROM emp WHERE emp.hiredate > DATE '1981-06-01'", None, id="typed-literal"),
    pytest.param("SELECT job, SUM(sal) AS total FROM emp GROUP BY 1", None, id="unqualified"),
    pytest.param("WITH EXTEND emp (METRIC top_sal AS max(sal))\nSELECT emp.job, AGG(emp.top_sal) AS t FROM emp GROUP BY 1",
                 None, id="extension"),
    pytest.param("SELECT emp.job, SUM(emp.sal)\nFROM emp GROUP BY 1", None, id="no-alias"),
    pytest.param("SELECT emp.job, COUNT(*) AS n FROM emp GROUP BY 1 WITH (population_inferred = TRUE)", None,
                 id="inferred-population"),
    pytest.param("SELECT emp.job, SUM(emp.sal) AS total FROM emp WHERE emp.sal > {s} GROUP BY 1", {"s": 1000},
                 id="variable"),
]


@pytest.fixture
async def base(tmp_path: Path) -> Path:
    await scott_store(tmp_path)
    return tmp_path


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
async def _closed(server: Any) -> None:
    await getattr(server, "_slayer_engine").aclose()


async def on_mcp(base: Path, flavour: str, tool: str, **arguments: Any) -> str:
    server = flavoured_server(open_store(base), flavor=flavour)
    try:
        return await call(server, tool, **arguments)
    finally:
        await _closed(server)


async def make_dataset(door: str, base: Path, monkeypatch: pytest.MonkeyPatch, *, query: Any,
                       name: str = DATASET, variables: dict[str, Any] | None = None) -> Outcome:
    arguments = {} if variables is None else {"variables": variables}
    if door.startswith("mcp"):
        try:
            text = await on_mcp(base, door.split()[1], "create_dataset", name=name, query=query, **arguments)
        except Exception as exc:  # noqa: BLE001 — a raised refusal is an outcome
            return Outcome(ok=False, text=str(exc))
        return Outcome(ok=not text.startswith("Error"), text=text)
    return await create_on(door, base, monkeypatch, body={"name": name, "source_queries": query, **arguments})


async def json_query(base: Path, text: str) -> list[dict[str, Any]]:
    engine = SlayerQueryEngine(storage=open_store(base))
    try:
        return await converted(engine, text)
    finally:
        await engine.aclose()


async def stored(base: Path, name: str = DATASET) -> SlayerDataset:
    dataset = await open_store(base).get_dataset(name)
    assert dataset is not None, name
    return dataset


def stages(dataset: SlayerDataset) -> list[dict[str, Any]]:
    return [q.model_dump(mode="json", exclude_none=True) for q in dataset.source_queries or []]


async def memory_row(base: Path, memory_id: str = MEMORY) -> Any:
    row = await open_store(base).get_memory_row(memory_id)
    assert row is not None, memory_id
    return row


def statement_warnings(warnings: Any) -> list[str]:
    """The warnings saying a stored text does not convert to its stored query."""
    return [w for w in warnings or [] if "convert" in str(w).lower()]


def markdown_warnings(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.startswith("> Warning:")]


async def inspect_dataset(base: Path, *, flavour: str = "sql", name: str = DATASET) -> tuple[str, dict[str, Any]]:
    """A non-compact dataset inspect, as markdown and as JSON."""
    markdown = await on_mcp(base, flavour, "inspect", reference=name, entity_type="dataset", compact=False)
    payload = json.loads(await on_mcp(base, flavour, "inspect", reference=name, entity_type="dataset",
                                      compact=False, format="json"))
    return markdown, payload


async def inspect_memory(base: Path, *, flavour: str = "sql", memory_id: str = MEMORY) -> tuple[str, dict[str, Any]]:
    arguments = {"reference": f"memory:{memory_id}", "entity_type": "memory", "compact": False}
    markdown = await on_mcp(base, flavour, "inspect", **arguments)
    return markdown, json.loads(await on_mcp(base, flavour, "inspect", format="json", **arguments))


def holds(node: Any, value: Any) -> bool:
    """Whether ``value`` is ``node`` or nested anywhere in it."""
    if node == value:
        return True
    if isinstance(node, dict):
        return any(holds(v, value) for v in node.values())
    if isinstance(node, list):
        return any(holds(v, value) for v in node)
    return False


def _client(base: Path, door: str, monkeypatch: pytest.MonkeyPatch) -> SlayerClient:
    if door == "client":
        return SlayerClient(storage=open_store(base))
    routed(monkeypatch, create_app(storage=open_store(base)))
    return SlayerClient(url="http://testserver")


async def read_dataset(door: str, base: Path, monkeypatch: pytest.MonkeyPatch, name: str = DATASET) -> dict[str, Any]:
    """A dataset as ``door`` returns it, as a dict."""
    if door == "rest":
        def get() -> Any:
            with TestClient(create_app(storage=open_store(base))) as client:
                return client.get(f"/datasets/{name}")
        response = await asyncio.to_thread(get)
        assert response.status_code == 200, response.text
        return response.json()
    if door == "cli":
        result = await asyncio.to_thread(run_cli_in_process, [
            "datasets", "--storage", str(store_dir(base)), "show", name])
        assert result.returncode == 0, result.stderr
        return yaml.safe_load(result.stdout)
    got = await _client(base, door, monkeypatch).get_dataset(name)
    assert got is not None
    return got if isinstance(got, dict) else got.model_dump(mode="json", exclude_none=True)


async def save_back(door: str, base: Path, monkeypatch: pytest.MonkeyPatch, body: dict[str, Any]) -> Outcome:
    """``body`` saved through ``door``'s dataset write."""
    if door == "rest":
        def put() -> Any:
            with TestClient(create_app(storage=open_store(base))) as client:
                return client.put(f"/datasets/{body['name']}", json=body)
        response = await asyncio.to_thread(put)
        return Outcome(ok=response.status_code == 200, text=response.text)
    return await create_on(door, base, monkeypatch, body=body)


async def search_hits(door: str, base: Path, monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The memory hits for ``LEARNING`` through ``door``, as dicts."""
    if door == "rest":
        def post() -> Any:
            with TestClient(create_app(storage=open_store(base))) as client:
                return client.post("/search", json={"question": LEARNING, "kinds": ["memory"]})
        response = await asyncio.to_thread(post)
        assert response.status_code == 200, response.text
        return response.json()["results"]
    if door == "cli":
        result = await asyncio.to_thread(run_cli_in_process, [
            "search", "--question", LEARNING, "--kind", "memory", "--format", "json", "--storage", str(store_dir(base))])
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)["results"]
    response = await _client(base, door, monkeypatch).search(question=LEARNING, kinds=["memory"])
    return [hit if isinstance(hit, dict) else hit.model_dump(mode="json", exclude_none=True) for hit in response.results]


def hit(hits: list[dict[str, Any]], memory_id: str = MEMORY) -> dict[str, Any]:
    (found,) = [h for h in hits if h["id"] == memory_id]
    return found


async def statement_dataset(base: Path, text: str = SPACED, *, name: str = DATASET) -> None:
    outcome = await make_dataset("mcp sql", base, pytest.MonkeyPatch(), query=text, name=name)
    assert outcome.ok, outcome.text


async def statement_memory(base: Path, text: str = SPACED, *, memory_id: str = MEMORY) -> None:
    outcome = await save_on("mcp sql", base, pytest.MonkeyPatch(), linked=text, id=memory_id)
    assert outcome.ok, outcome.text


# --------------------------------------------------------------------------- #
# A saved statement's text is stored beside its JSON query
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("door", CREATE_DOORS)
async def test_a_dataset_keeps_its_statement(base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    outcome = await make_dataset(door, base, monkeypatch, query=SPACED)
    assert outcome.ok, outcome.text
    dataset = await stored(base)
    assert dataset.source_statement == SPACED
    kept = stages(dataset)
    twin = await make_dataset("client", base, monkeypatch, query=await json_query(base, SPACED))
    assert twin.ok, twin.text
    assert kept == stages(await stored(base))


@pytest.mark.parametrize("door", DATASET_DOORS)
async def test_a_two_stage_dataset_keeps_its_statement(base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    outcome = await make_dataset(door, base, monkeypatch, query=TWO_CTE)
    assert outcome.ok, outcome.text
    dataset = await stored(base)
    assert dataset.source_statement == TWO_CTE
    assert len(dataset.source_queries or []) == 3


@pytest.mark.parametrize("door", DOORS)
async def test_a_memory_keeps_its_statement(base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    by_statement = await save_on(door, base, monkeypatch, linked=SPACED, id=MEMORY)
    by_object = await save_on(door, base, monkeypatch, linked=(await json_query(base, SPACED))[0], id="kb.object")
    assert by_statement.ok, by_statement.text
    assert by_object.ok, by_object.text
    got, want = await memory_row(base), await memory_row(base, "kb.object")
    assert got.query_statement == SPACED
    assert want.query_statement is None
    assert got.query.model_dump(mode="json") == want.query.model_dump(mode="json")
    assert sorted(got.entities) == sorted(want.entities)


@pytest.mark.parametrize("linked", [
    {"population": "emp", "dimensions": ["emp.job"], "metrics": ["COUNT(emp.*)"]},
    "SELECT emp.job, COUNT(*) AS n FROM emp GROUP BY 1",
], ids=["json", "statement"])
async def test_a_memory_counting_rows_in_upper_case_is_tagged_with_its_dataset(base: Path,
                                                                             monkeypatch: pytest.MonkeyPatch,
                                                                             linked: Any) -> None:
    saved = await save_on("mcp json", base, monkeypatch, linked=linked, id=MEMORY)
    assert saved.ok, saved.text
    assert "query.emp" in (await memory_row(base)).entities


async def test_json_stages_replace_a_dataset_statement(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    other = await json_query(base, OTHER)
    await statement_dataset(base)
    edited = await on_mcp(base, "sql", "edit_dataset", dataset_name=DATASET, source_queries=other)
    assert not edited.startswith("Error"), edited
    assert (await stored(base)).source_statement is None
    await statement_dataset(base, name="by_rest")
    body = {"name": "by_rest", "source_queries": other}
    assert (await save_back("rest", base, monkeypatch, body)).ok
    assert (await stored(base, "by_rest")).source_statement is None


async def test_a_query_object_replaces_a_memory_statement(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    await statement_memory(base)
    again = await save_on("mcp json", base, monkeypatch, linked=(await json_query(base, OTHER))[0], id=MEMORY)
    assert again.ok, again.text
    row = await memory_row(base)
    assert row.query is not None
    assert row.query_statement is None


async def test_a_memory_saved_again_with_entities_stores_no_query_and_no_text(base: Path,
                                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    await statement_memory(base)
    again = await save_on("mcp json", base, monkeypatch, linked=["query.emp"], id=MEMORY)
    assert again.ok, again.text
    row = await memory_row(base)
    assert row.query is None
    assert row.query_statement is None


# --------------------------------------------------------------------------- #
# A save that gives a text and a JSON query is checked
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("door", READ_BACK_DOORS)
async def test_a_dataset_read_and_saved_back(base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    await statement_dataset(base)
    before = await stored(base)
    read = await read_dataset(door, base, monkeypatch)
    read.pop("fields", None)
    outcome = await save_back(door, base, monkeypatch, read)
    assert outcome.ok, outcome.text
    after = await stored(base)
    assert after.source_statement == SPACED
    assert stages(after) == stages(before)


@pytest.mark.xfail(strict=True, reason="DEV-2846 will let a query-backed dataset read with its fields save back")
@pytest.mark.parametrize("door", READ_BACK_DOORS)
async def test_a_dataset_read_with_its_fields_saves_back(base: Path, monkeypatch: pytest.MonkeyPatch,
                                                        door: str) -> None:
    await statement_dataset(base)
    outcome = await save_back(door, base, monkeypatch, await read_dataset(door, base, monkeypatch))
    assert outcome.ok, outcome.text


async def test_edited_stages_saved_back_with_their_text_are_refused(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    await statement_dataset(base)
    before = await stored(base)
    read = await read_dataset("rest", base, monkeypatch)
    read.pop("fields", None)
    read["source_queries"][0]["filters"] = ["emp.deptno = 10"]
    outcome = await save_back("rest", base, monkeypatch, read)
    assert not outcome.ok, outcome.text
    assert "source_statement" in outcome.text, outcome.text
    assert "statement" in outcome.text.replace("source_statement", ""), outcome.text
    after = await stored(base)
    assert after.source_statement == SPACED
    assert stages(after) == stages(before)


JOINED = ("SELECT d.dname, e.job, max(e.sal) AS x FROM dept d JOIN (SELECT deptno, job, sal FROM emp) e "
          "ON e.deptno = d.deptno GROUP BY 1, 2")


def _numbered(population: str, aliases: list[str], *, fields: list[str], **rest: Any) -> dict[str, Any]:
    """A stage of ``population``'s ``fields``, its columns named by the lowering's numbers."""
    return {"population": population, "distinct_dimension_values": False, **rest,
            "dimensions": [{"field": f"{population}.{f}", "alias": a} for f, a in zip(fields, aliases)]}


#: Each statement with the stages it was stored with before a stage named its columns as the statement does.
NUMBERED = {
    "a joined subquery": (JOINED, [
        {"name": "sql_stage_1", **_numbered("emp", ["_4", "_5", "_6"], fields=["deptno", "job", "sal"])},
        {"population": {"dataset": "dept", "alias": "d", "joins": [
            {"type": "inner", "dataset": "sql_stage_1", "alias": "e", "on": "e._4 = d.deptno"}]},
         "dimensions": ["d.dname", "e._5"], "metrics": [{"metric": "max(e._6)", "alias": "x"}]}]),
    "a union": (UNION, [
        {"name": "sql_stage_1", **_numbered("emp", ["_2"], fields=["job"], filters=["emp.deptno = 10"])},
        {"name": "sql_stage_2", **_numbered("emp", ["_4"], fields=["job"], filters=["emp.deptno = 20"])},
        {"operation": "union", "all": False, "inputs": ["sql_stage_1", "sql_stage_2"]}]),
}


async def numbered_dataset(base: Path, name: str) -> SlayerDataset:
    """``NUMBERED[name]`` stored as a dataset, as a release before this change stored it."""
    text, held = NUMBERED[name]
    await statement_dataset(base, text)
    dataset = await stored(base)
    fresh = dataset.model_dump(mode="json", exclude_none=True, exclude={"fields", "primary_key"})
    numbered = SlayerDataset.model_validate({**fresh, "source_queries": held})
    await open_store(base).save_dataset(numbered, _validate=False)
    return await stored(base)


@pytest.mark.parametrize("name", NUMBERED)
async def test_a_text_stored_before_a_generated_name_changed_is_saved_back(base: Path, monkeypatch: pytest.MonkeyPatch,
                                                                         name: str) -> None:
    before = await numbered_dataset(base, name)
    read = await read_dataset("rest", base, monkeypatch)
    read.pop("fields", None)
    outcome = await save_back("rest", base, monkeypatch, read)
    assert outcome.ok, outcome.text
    after = await stored(base)
    assert after.source_statement == NUMBERED[name][0]
    assert stages(after) == stages(before)


@pytest.mark.parametrize("name", NUMBERED)
async def test_a_text_stored_before_a_generated_name_changed_is_shown_with_no_warning(base: Path, name: str) -> None:
    await numbered_dataset(base, name)
    markdown, payload = await inspect_dataset(base)
    assert markdown_warnings(markdown) == []
    assert statement_warnings(payload["warnings"]) == []


@pytest.mark.parametrize("name", NUMBERED)
async def test_edited_numbered_stages_saved_back_with_their_text_are_refused(base: Path, monkeypatch: pytest.MonkeyPatch,
                                                                             name: str) -> None:
    before = await numbered_dataset(base, name)
    read = await read_dataset("rest", base, monkeypatch)
    read.pop("fields", None)
    read["source_queries"][0]["filters"] = ["emp.deptno = 30"]
    outcome = await save_back("rest", base, monkeypatch, read)
    assert not outcome.ok, outcome.text
    assert stages(await stored(base)) == stages(before)


def _joined_held(stage_dimensions: list[Any]) -> list[dict[str, Any]]:
    """``JOINED``'s stages, its stage's dimensions ``stage_dimensions``."""
    return [
        {"name": "sql_stage_1", "population": "emp", "distinct_dimension_values": False,
         "dimensions": stage_dimensions},
        {"population": {"dataset": "dept", "alias": "d", "joins": [
            {"type": "inner", "dataset": "sql_stage_1", "alias": "e", "on": "e.deptno = d.deptno"}]},
         "dimensions": ["d.dname", "e.job"], "metrics": [{"metric": "max(e.sal)", "alias": "x"}]}]


#: Stored stages that ``JOINED`` does not convert to.
MISMATCHED = {
    # ``e.job`` reads ``emp.sal`` here, ``emp.job`` in the text.
    "swapped column names": _joined_held([{"field": "emp.deptno", "alias": "deptno"},
                                          {"field": "emp.job", "alias": "sal"},
                                          {"field": "emp.sal", "alias": "job"}]),
    "an unaliased stage column": _joined_held([{"field": "emp.deptno", "alias": "deptno"}, "emp.job",
                                               {"field": "emp.sal", "alias": "sal"}]),
}


@pytest.mark.parametrize("name", MISMATCHED)
async def test_stages_the_text_does_not_convert_to_are_shown_with_a_warning(base: Path, name: str) -> None:
    await statement_dataset(base, JOINED)
    dataset = await stored(base)
    fresh = dataset.model_dump(mode="json", exclude_none=True, exclude={"fields", "primary_key"})
    held = SlayerDataset.model_validate({**fresh, "source_queries": MISMATCHED[name]})
    await open_store(base).save_dataset(held, _validate=False)
    _, payload = await inspect_dataset(base)
    assert statement_warnings(payload["warnings"]) != []


def test_a_variable_value_is_compared_as_written() -> None:
    def stages(column: str) -> list[dict[str, Any]]:
        return [{"name": "s", "population": "emp", "dimensions": [{"field": "emp.job", "alias": column}]},
                {"population": "s", "dimensions": [f"s.{column}"], "variables": {"v": column}}]
    assert not _renamed_alike(held=stages("_1"), fresh=stages("job"))


async def test_a_text_alone_is_saved_as_its_statement(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    outcome = await save_back("rest", base, monkeypatch, {"name": DATASET, "source_statement": SPACED})
    assert outcome.ok, outcome.text
    dataset = await stored(base)
    assert dataset.source_statement == SPACED
    kept = stages(dataset)
    await statement_dataset(base)
    assert stages(await stored(base)) == kept


@pytest.mark.parametrize("method,path", [("post", "/models"), ("put", f"/models/{DATASET}")])
async def test_the_pre_2_0_dataset_writes_take_a_statement(base: Path, method: str, path: str) -> None:
    def write() -> tuple[Any, dict[str, Any]]:
        with TestClient(create_app(storage=open_store(base))) as client:
            response = client.request(method, path, json={"name": DATASET, "source_queries": SPACED})
            return response, client.get("/openapi.json").json()
    response, schema = await asyncio.to_thread(write)
    assert response.status_code == 200, response.text
    assert (await stored(base)).source_statement == SPACED
    body = schema["paths"][path.replace(DATASET, "{name}")][method]["requestBody"]["content"]["application/json"]
    assert body["schema"] == {"$ref": "#/components/schemas/SlayerDatasetInput"}


async def test_a_statement_with_a_different_text_is_refused(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    outcome = await save_back("rest", base, monkeypatch,
                              {"name": DATASET, "source_queries": SPACED, "source_statement": OTHER})
    assert not outcome.ok, outcome.text
    assert "Unknown key" not in outcome.text, outcome.text
    assert await open_store(base).get_dataset(DATASET) is None


# --------------------------------------------------------------------------- #
# A stored statement is shown as written on a SQL-flavour server
# --------------------------------------------------------------------------- #
async def test_a_datasets_statement_is_read_back(base: Path) -> None:
    await statement_dataset(base, TWO_CTE)
    markdown, payload = await inspect_dataset(base)
    assert statement_fences(markdown) == [TWO_CTE]
    assert payload["backing_query"]["sql"] == TWO_CTE
    assert statement_warnings(payload["warnings"]) == []
    assert statement_warnings(markdown_warnings(markdown)) == []


async def test_a_dataset_saved_from_a_statement_is_not_reprinted(base: Path) -> None:
    await statement_dataset(base)
    printed = printed_statement((await stored(base)).source_queries)
    markdown, payload = await inspect_dataset(base)
    assert printed != SPACED
    assert statement_fences(markdown) == [SPACED]
    assert payload["backing_query"]["sql"] == SPACED


async def test_a_memorys_statement_is_read_back(base: Path) -> None:
    # The learning links emp: a memory's tags extracted from its query never list it in learnings.
    saved = await on_mcp(base, "sql", "save_memory", learning=f"{LEARNING}, from [emp](query.emp)",
                         linked_entities=SPACED, id=MEMORY)
    assert not saved.startswith("Error"), saved
    markdown, payload = await inspect_memory(base)
    assert statement_fences(markdown) == [SPACED]
    assert payload["query"] == SPACED
    assert statement_warnings(payload["warnings"]) == []
    learnings = await on_mcp(base, "sql", "inspect", reference="emp", entity_type="dataset", compact=False)
    assert SPACED in statement_fences(learnings)
    found = json.loads(await on_mcp(base, "sql", "search", question=LEARNING, kinds=["memory"]))
    assert hit(found["results"])["query"] == SPACED


async def test_a_set_statement_is_read_back(base: Path) -> None:
    await statement_dataset(base, UNION)
    markdown, payload = await inspect_dataset(base)
    assert statement_fences(markdown) == [UNION]
    assert payload["backing_query"]["sql"] == UNION


async def test_a_text_that_no_longer_converts_is_shown_with_a_warning(base: Path) -> None:
    await statement_dataset(base)
    kept = stages(await stored(base))
    assert await open_store(base).delete_dataset("emp")
    files = snapshot(store_dir(base))
    markdown, payload = await inspect_dataset(base)
    assert statement_fences(markdown) == [SPACED]
    assert payload["backing_query"]["sql"] == SPACED
    assert holds(payload, kept)
    for warnings in (payload["warnings"], markdown_warnings(markdown)):
        (warning,) = statement_warnings(warnings)
        assert DATASET in warning
        assert "no longer converts" in warning
        assert "emp" in warning
        assert "runs" in warning
        assert "again" in warning
    assert snapshot(store_dir(base)) == files


def test_a_multi_line_reason_is_one_warning_line() -> None:
    reason = "no longer converts: E: no relation 'emp'\n  scope: m.emq\n  suggestion: Did you mean 'emq'?"
    warning = statement_warning(entity="dataset 'payroll'", reason=reason)
    assert warning.splitlines() == [warning]
    assert "no relation 'emp'; scope: m.emq; suggestion: Did you mean 'emq'?. The stored query is what runs" in warning


async def test_a_text_that_converts_to_a_different_query_is_shown_with_a_warning(base: Path) -> None:
    await statement_dataset(base)
    dataset = await stored(base)
    await open_store(base).save_dataset(dataset.model_copy(update={"source_statement": OTHER}), _validate=False)
    await inspect_dataset(base)  # writes the sampled values
    files = snapshot(store_dir(base))
    markdown, payload = await inspect_dataset(base)
    assert payload["backing_query"]["sql"] == OTHER
    assert holds(payload, stages(dataset))
    (warning,) = statement_warnings(payload["warnings"])
    assert "converts to a different query" in warning
    assert DATASET in warning
    assert "runs" in warning
    assert "again" in warning
    assert statement_fences(markdown)[0] == OTHER
    assert len(statement_warnings(markdown_warnings(markdown))) == 1
    assert snapshot(store_dir(base)) == files


async def test_a_stale_memory_search_hit_is_shown_with_a_warning(base: Path) -> None:
    await statement_memory(base)
    row = await memory_row(base)
    await open_store(base).save_memory(id=MEMORY, learning=row.learning, entities=row.entities, query=row.query,
                                       query_statement=OTHER)
    files = snapshot(store_dir(base))
    found = json.loads(await on_mcp(base, "sql", "search", question=LEARNING, kinds=["memory"]))
    assert hit(found["results"])["query"] == OTHER
    (warning,) = statement_warnings(found["warnings"])
    assert MEMORY in warning
    assert "converts to a different query" in warning
    assert "runs" in warning
    assert "again" in warning
    assert snapshot(store_dir(base)) == files


async def test_a_composites_stale_linked_memory_is_shown_with_a_warning(tmp_path: Path) -> None:
    async with shop_engine(backend="sqlite", base=tmp_path, composites=[customer_def()]) as engine:
        storage = engine.storage
        saved = await call(flavoured_server(storage), "save_memory", id=MEMORY,
                           learning=f"{LEARNING}, from [customer]({SHOP_DS}.customer)",
                           linked_entities={"population": "customer", "dimensions": ["customer.plan"]})
        assert not saved.startswith("Error"), saved
        row = await storage.get_memory_row(MEMORY)
        assert row is not None
        await storage.save_memory(id=MEMORY, learning=row.learning, entities=row.entities, query=row.query,
                                  query_statement="SELECT customer.channel FROM customer GROUP BY 1")
        payload = json.loads(await call(flavoured_server(storage, flavor="sql"), "inspect", reference="customer",
                                        entity_type="dataset", compact=False, format="json"))
    (learning,) = payload["learnings"]
    (warning,) = statement_warnings(learning.get("warnings"))
    assert MEMORY in warning
    assert learning["stored_query"]["dimensions"] == ["customer.plan"]


def test_a_sql_flavour_inspect_needs_an_engine(base: Path) -> None:
    storage = open_store(base)
    with pytest.raises(ValueError, match="engine"):
        InspectService(storage=storage, flavor=McpFlavor.SQL)


async def test_a_dataset_saved_as_json_is_printed(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert (await make_dataset("mcp sql", base, monkeypatch, query=await json_query(base, SPACED))).ok
    printed = printed_statement((await stored(base)).source_queries)
    assert printed is not None
    markdown, payload = await inspect_dataset(base)
    assert statement_fences(markdown) == [printed]
    assert payload["backing_query"]["sql"] == printed


async def test_a_compact_view_shows_no_text(base: Path) -> None:
    await statement_dataset(base)
    await statement_memory(base)
    compact = await on_mcp(base, "sql", "inspect", reference=f"memory:{MEMORY}", entity_type="memory", compact=True)
    assert "-- payroll" not in compact
    assert statement_fences(compact) == []


# --------------------------------------------------------------------------- #
# Other surfaces return the text as a field
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("door", READ_BACK_DOORS)
async def test_a_dataset_read_on_the_data_surfaces(base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    await statement_dataset(base)
    assert (await make_dataset("mcp json", base, monkeypatch, query=await json_query(base, SPACED), name="twin")).ok
    read = await read_dataset(door, base, monkeypatch)
    assert read["source_statement"] == SPACED
    assert read["source_queries"] == stages(await stored(base))
    assert "source_statement" not in await read_dataset(door, base, monkeypatch, "twin")


@pytest.mark.parametrize("door", ("rest", "cli", "client", "remote client"))
async def test_a_search_hit_on_the_data_surfaces(base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    await statement_memory(base)
    assert (await save_on("mcp json", base, monkeypatch, linked=(await json_query(base, SPACED))[0],
                          id="kb.object")).ok
    hits = await search_hits(door, base, monkeypatch)
    found = hit(hits)
    assert found["query_statement"] == SPACED
    assert found["query"] == (await memory_row(base)).query.model_dump(mode="json", exclude_none=True)
    assert "query_statement" not in hit(hits, "kb.object")


async def _json_replies(base: Path) -> list[Any]:
    def rest_inspect() -> Any:
        with TestClient(create_app(storage=open_store(base), flavor="sql")) as client:
            return [client.post("/inspect", json={"reference": ref, "entity_type": kind, "compact": False,
                                                  "format": "json"}).json()
                    for ref, kind in ((f"memory:{MEMORY}", "memory"), (DATASET, "dataset"))]

    client = SlayerClient(storage=open_store(base))
    cli = [(await asyncio.to_thread(run_cli_in_process, [
        "inspect", ref, "--type", kind, "--no-compact", "--format", "json", "--storage", str(store_dir(base))])).stdout
        for ref, kind in ((f"memory:{MEMORY}", "memory"), (DATASET, "dataset"))]
    return [
        *(await inspect_memory(base, flavour="json")),
        *[await client.inspect(reference=ref, entity_type=kind, compact=False, format="json")
          for ref, kind in ((f"memory:{MEMORY}", "memory"), (DATASET, "dataset"))],
        *cli,
        *(await inspect_dataset(base, flavour="json")),
        json.loads(await on_mcp(base, "json", "search", question=LEARNING, kinds=["memory"])),
        await asyncio.to_thread(rest_inspect),
    ]


async def test_a_json_flavour_server_and_other_inspects_reply_as_for_a_json_query(base: Path) -> None:
    await statement_memory(base)
    await statement_dataset(base)
    by_statement = await _json_replies(base)
    (query,) = await json_query(base, SPACED)
    assert not (await on_mcp(base, "json", "save_memory", learning=LEARNING, linked_entities=query,
                             id=MEMORY)).startswith("Error")
    assert not (await on_mcp(base, "json", "edit_dataset", dataset_name=DATASET,
                             source_queries=stages(await stored(base)))).startswith("Error")
    assert (await memory_row(base)).query_statement is None
    assert (await stored(base)).source_statement is None
    assert by_statement == await _json_replies(base)


# --------------------------------------------------------------------------- #
# The text follows its query
# --------------------------------------------------------------------------- #
async def test_an_edit_of_another_attribute_keeps_the_text(base: Path) -> None:
    await statement_dataset(base)
    before = stages(await stored(base))
    edited = await on_mcp(base, "sql", "edit_dataset", dataset_name=DATASET, description="Payroll by job")
    assert not edited.startswith("Error"), edited
    after = await stored(base)
    assert after.description == "Payroll by job"
    assert after.source_statement == SPACED
    assert stages(after) == before


async def test_a_sampled_value_update_keeps_the_text(base: Path) -> None:
    await statement_dataset(base)
    before = stages(await stored(base))
    await inspect_dataset(base)
    assert "sampled:" in (store_dir(base) / "semantic_models" / SCOTT_DS / f"{DATASET}.dataset.yaml").read_text()
    after = await stored(base)
    assert after.source_statement == SPACED
    assert stages(after) == before


async def test_a_cascade_keeps_the_query_and_the_text(base: Path) -> None:
    await statement_memory(base)
    row = await memory_row(base)
    await open_store(base).save_memory(id=MEMORY, learning=row.learning, entities=[*row.entities, "query.dept"],
                                       query=row.query, query_statement=SPACED)
    deleted = await on_mcp(base, "sql", "delete_dataset", name="dept")
    assert not deleted.startswith("Error"), deleted
    after = await memory_row(base)
    assert "query.dept" not in after.entities
    assert after.query.model_dump(mode="json") == row.query.model_dump(mode="json")
    assert after.query_statement == SPACED


async def test_a_withheld_query_withholds_its_text(base: Path) -> None:
    await statement_memory(base)
    storage = open_store(base)
    row = await memory_row(base)
    await storage.save_memory(id=MEMORY, learning=row.learning, entities=[*row.entities, "query.dept"],
                              query=row.query, query_statement=SPACED)
    emp = await storage.get_dataset("emp")
    assert emp is not None
    await storage.save_dataset(emp.model_copy(update={"access_tags": ["secret"]}), _validate=False)
    view = AccessFilteredStorage(open_store(base), tags=frozenset(), bypass=False)
    seen = await view.get_memory(MEMORY)
    assert seen.query is None
    assert seen.query_statement is None
    await view.save_memory(learning=seen.learning, entities=seen.entities, query=seen.query, id=MEMORY)
    after = await memory_row(base)
    assert after.query.model_dump(mode="json") == row.query.model_dump(mode="json")
    assert after.query_statement == SPACED


async def test_an_export_and_an_import_keep_the_text(base: Path) -> None:
    await statement_dataset(base)
    engine = SlayerQueryEngine(storage=open_store(base))
    try:
        exported = await export_osi(engine=engine, datasource=SCOTT_DS)
    finally:
        await engine.aclose()
    path = base / "scott.osi.yaml"
    path.write_text(exported.text, encoding="utf-8")
    target = YAMLStorage(base_dir=str(base / "imported"))
    config = await open_store(base).get_datasource(SCOTT_DS)
    assert config is not None
    await target.save_datasource(config)
    engine = SlayerQueryEngine(storage=target)
    try:
        await import_osi(storage=target, path=path, data_source=SCOTT_DS, engine=engine)
    finally:
        await engine.aclose()
    imported = await target.get_dataset(DATASET)
    assert imported is not None
    assert imported.source_statement == SPACED
    assert stages(imported) == stages(await stored(base))


@pytest.mark.parametrize(("statement", "variables"), KEPT_TRUE)
async def test_a_reopened_store_shows_each_statement_with_no_warning(base: Path, monkeypatch: pytest.MonkeyPatch,
                                                                    statement: str,
                                                                    variables: dict[str, Any] | None) -> None:
    storage = open_store(base)
    config = await storage.get_datasource(SCOTT_DS)
    assert config is not None
    await storage.save_datasource(DatasourceConfig.model_validate({**config.model_dump(), "granularities": [HALF]}))
    created = await make_dataset("mcp sql", base, monkeypatch, query=statement, variables=variables)
    assert created.ok, created.text
    saved = await save_on("mcp sql", base, monkeypatch, linked=statement, id=MEMORY)
    assert saved.ok, saved.text
    markdown, payload = await inspect_dataset(base)
    assert payload["backing_query"]["sql"] == statement
    assert statement_warnings(payload["warnings"]) == []
    assert statement_warnings(markdown_warnings(markdown)) == []
    memory_markdown, memory = await inspect_memory(base)
    assert memory["query"] == statement
    assert statement_warnings(memory["warnings"]) == []
    assert statement_warnings(markdown_warnings(memory_markdown)) == []
