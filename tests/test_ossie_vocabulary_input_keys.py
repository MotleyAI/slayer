"""Pre-Ossie dataset keys (``sql_table``, a dataset's ``sql``, the field key flags, the ``osi_*`` entries of ``meta``)
convert to Ossie's keys on fresh input with one deprecation each, are refused beside their Ossie key, keep their
Python twins, and convert silently in a released store.

Spec: compatibility/ossie-vocabulary › Pre-Ossie dataset keys convert with a deprecation.

The pre-Ossie spellings below are deliberate: keep this file out of the vocabulary respelling pass.
"""

from __future__ import annotations

import contextlib
import copy
import json
import os
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from pytest_postgresql import factories

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.errors import SpellingConflictError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database import engine_factory
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests import _release_stores as rs
from tests import _upgrade_corpus as uc
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._deprecated_input_helpers import deprecated_in, deprecations, errors_in, payload_of, recorded
from tests._engine_helpers import owned_query_engine
from tests._pg_helpers import client_datasource
from tests._stored_upgrade_fixtures import DS, ossie_dataset, raw_store

postgresql_proc = factories.postgresql_proc(port=None)
postgresql = factories.postgresql("postgresql_proc")

TABLE = "public.orders"
ORDERS_ROWS = [(1, 1, 1, "x@a.io", "p", "q", 10.0), (2, 1, 2, "y@a.io", "p", "r", 20.0),
               (3, 2, 1, "z@a.io", "s", "q", -5.0)]
ID_FIELD = {"name": "id", "datatype": "Integer"}
FIELDS = [ID_FIELD, {"name": "amount", "datatype": "Float"}]
SNOWFLAKE = {"vendor_name": "SNOWFLAKE", "data": {"cluster_by": ["id"]}}
POSITIVE = "SELECT id FROM orders WHERE amount > 0"
SURFACES = ["python", "rest", "cli", "mcp"]


def seed(db: str) -> None:
    with transaction(db) as cur:
        cur.execute("CREATE TABLE orders (id INTEGER, order_id INTEGER, line_no INTEGER, email TEXT, a TEXT, b TEXT, "
                    "amount DOUBLE)")
        cur.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?,?)", ORDERS_ROWS)


async def store(base: Path) -> StorageBackend:
    """A YAML store at ``base`` with datasource ``shop`` over a seeded SQLite ``orders`` table."""
    os.makedirs(base, exist_ok=True)
    db = str(base / "shop.db")
    seed(db)
    return await raw_store(backend="yaml", base=str(base),
                           datasource=DatasourceConfig(name=DS, type="sqlite", database=db))


def doc(**keys: Any) -> dict[str, Any]:
    return {"name": "orders", "data_source": DS, "fields": copy.deepcopy(FIELDS), **copy.deepcopy(keys)}


def dump(dataset: SlayerDataset) -> dict[str, Any]:
    return dataset.model_dump(mode="json", exclude_none=True)


def olds(entries: Any) -> list[str]:
    return [e["old"] if isinstance(e, dict) else e.old for e in deprecated_in(list(entries))]


def news(entries: Any) -> list[str]:
    return [e["new"] if isinstance(e, dict) else e.new for e in deprecated_in(list(entries))]


def deprecated_lines(text: str, *, prefix: str) -> list[str]:
    return [line for line in text.splitlines() if line.startswith(prefix) and "deprecated" in line]


def assert_one(caught: list[Any], dataset: SlayerDataset, *, old: str, new: str) -> None:
    """One ``FutureWarning`` and one payload, each naming ``old``, ``new`` and SLayer 3.0."""
    [w] = deprecations(caught)
    [payload] = list(dataset.deprecated_inputs)
    for p in (payload_of(w), payload):
        assert old in p.old, p
        assert new in p.new, p
        assert p.removal == "3.0"


def converted(raw: dict[str, Any]) -> tuple[SlayerDataset, list[Any]]:
    with recorded() as caught:
        dataset = SlayerDataset.model_validate(copy.deepcopy(raw))
    return dataset, caught


def assert_as_new(dataset: SlayerDataset, new_raw: dict[str, Any]) -> None:
    """``dataset`` dumps exactly as one written with the Ossie keys, which converts nothing."""
    with recorded() as caught:
        canonical = SlayerDataset.model_validate(copy.deepcopy(new_raw))
    assert deprecations(caught) == []
    assert dump(dataset) == dump(canonical)


# --------------------------------------------------------------------------- #
# sql_table on every surface
# --------------------------------------------------------------------------- #
async def create_on(surface: str, storage: StorageBackend, raw: dict[str, Any], *, base: Path) -> list[str]:
    """Create ``raw`` through ``surface``; the ``old`` of each deprecation that surface reports, by its own channel."""
    if surface == "python":
        with recorded() as caught:
            dataset = SlayerDataset(**copy.deepcopy(raw))
        async with owned_query_engine(storage=storage) as engine:
            await engine.save_dataset(dataset)
        assert [payload_of(w).old for w in deprecations(caught)] == olds(dataset.deprecated_inputs)
        return [f"{o} -> {n}" for o, n in zip(olds(dataset.deprecated_inputs), news(dataset.deprecated_inputs))]
    if surface == "rest":
        with recorded():
            resp = TestClient(create_app(storage=storage)).post("/datasets", json=raw)
        assert resp.status_code == 200, resp.text
        warnings = resp.json()["warnings"]
        return [f"{o} -> {n}" for o, n in zip(olds(warnings), news(warnings))]
    if surface == "cli":
        path = base / "dataset.yaml"
        path.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
        with recorded():
            result: CliResult = run_cli_in_process(["datasets", "--storage", str(base), "create", str(path)])
        assert result.returncode == 0, result.stderr
        return deprecated_lines(result.stderr, prefix="Deprecated: ")
    with recorded():
        text = await mcp_text(storage, "create_dataset", **copy.deepcopy(raw))
    assert "created" in text, text
    return deprecated_lines(text, prefix="Warning: ")


@pytest.mark.parametrize("surface", SURFACES)
async def test_sql_table_converts_on_every_surface(surface: str, tmp_path: Path) -> None:
    """Spec scenario: sql_table converts on every surface."""
    storage = await store(tmp_path)
    reported = await create_on(surface, storage, doc(sql_table=TABLE), base=tmp_path)
    [line] = reported
    assert "sql_table" in line
    assert "source" in line.replace("sql_table", "")
    assert ossie_dataset(backend="yaml", base=str(tmp_path), name="orders")["source"] == TABLE
    stored = await storage.get_dataset("orders", data_source=DS)
    assert stored is not None
    assert dump(stored)["source"] == TABLE
    assert "sql_table" not in dump(stored)
    served = TestClient(create_app(storage=storage)).get(f"/datasets/orders?data_source={DS}")
    assert served.status_code == 200, served.text
    assert served.json()["source"] == TABLE
    assert "sql_table" not in served.json()


def test_sql_table_converts_in_the_python_model() -> None:
    dataset, caught = converted(doc(sql_table="orders"))
    assert_one(caught, dataset, old="sql_table", new="source")
    assert "sql_table" not in dataset.model_dump()


# --------------------------------------------------------------------------- #
# An exactly-read table name on Postgres
# --------------------------------------------------------------------------- #
PG_SEED = (
    'CREATE SCHEMA "Sales"', 'CREATE TABLE "Sales"."Orders" (v INTEGER)', 'INSERT INTO "Sales"."Orders" VALUES (5)',
    "CREATE SCHEMA sales", "CREATE TABLE sales.orders (v INTEGER)", "INSERT INTO sales.orders VALUES (99)",
)


async def test_an_exactly_read_table_name_is_quoted(postgresql: Any, tmp_path: Path) -> None:
    """Spec scenario: An exactly-read table name is quoted."""
    cur = postgresql.cursor()
    for statement in PG_SEED:
        cur.execute(statement)
    postgresql.commit()
    pg = client_datasource(postgresql.info, name=DS)
    storage = await raw_store(backend="yaml", base=str(tmp_path), datasource=None)
    raw = {"name": "t", "data_source": DS, "sql_table": "Sales.Orders", "fields": [{"name": "v", "datatype": "Integer"}]}
    async with owned_query_engine(storage=storage, datasources=[pg]) as engine:
        with recorded():
            await engine.save_dataset(SlayerDataset.model_validate(raw))
        stored = await engine.storage.get_dataset("t", data_source=DS)
        assert stored is not None
        assert dump(stored)["source"] == '"Sales"."Orders"'
        assert ossie_dataset(backend="yaml", base=str(tmp_path), name="t")["source"] == '"Sales"."Orders"'
        resp = await engine.execute({"population": "t", "metrics": [{"metric": "sum(t.v)", "alias": "v"}]})
    assert int(resp.data[0]["v"]) == 5


# --------------------------------------------------------------------------- #
# A dataset's sql
# --------------------------------------------------------------------------- #
SQL_CASES = [
    pytest.param(POSITIVE, POSITIVE, 2, id="query"),
    pytest.param("orders", "SELECT * FROM orders", 3, id="table-name"),
]


async def source_type(storage: StorageBackend, name: str) -> str:
    reply = json.loads(await mcp_text(storage, "inspect", entity_type="dataset", reference=f"{DS}.{name}",
                                      format="json", compact=False, show_sql=True))
    return reply["source_type"]


async def row_count(storage: StorageBackend, name: str) -> int:
    async with owned_query_engine(storage=storage) as engine:
        resp = await engine.execute({"population": name, "metrics": [{"metric": f"count({name}.*)", "alias": "n"}]})
    return int(resp.data[0]["n"])


@pytest.mark.parametrize(("sql", "source", "rows"), SQL_CASES)
def test_sql_converts_in_the_python_model(sql: str, source: str, rows: int) -> None:
    """Spec scenario: sql converts and stays a query."""
    dataset, caught = converted(doc(sql=sql, fields=[ID_FIELD]))
    assert_one(caught, dataset, old="sql", new="source")
    assert dump(dataset)["source"] == source
    assert "sql" not in dataset.model_dump()
    assert_as_new(dataset, doc(source=source, fields=[ID_FIELD]))


@pytest.mark.parametrize(("sql", "source", "rows"), SQL_CASES)
@pytest.mark.parametrize("surface", ["python", "mcp"])
async def test_sql_converts_and_stays_a_query(surface: str, sql: str, source: str, rows: int, tmp_path: Path) -> None:
    """Spec scenario: sql converts and stays a query."""
    storage = await store(tmp_path)
    [line] = await create_on(surface, storage, doc(sql=sql, fields=[ID_FIELD]), base=tmp_path)
    assert "sql" in line
    assert "sql_table" not in line
    stored = await storage.get_dataset("orders", data_source=DS)
    assert stored is not None
    assert dump(stored)["source"] == source
    assert await source_type(storage, "orders") == "sql"
    assert await row_count(storage, "orders") == rows


# --------------------------------------------------------------------------- #
# Field flags
# --------------------------------------------------------------------------- #
KEY_FIELDS = [{"name": "order_id", "datatype": "Integer", "primary_key": True},
              {"name": "line_no", "datatype": "Integer", "primary_key": True},
              {"name": "email", "datatype": "String", "unique": True},
              {"name": "amount", "datatype": "Float"}]


def flagless(fields: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{k: v for k, v in f.items() if k not in ("primary_key", "unique")} for f in fields]


def test_field_flags_convert_to_dataset_keys() -> None:
    """Spec scenario: Field flags convert to dataset keys."""
    dataset, caught = converted({"name": "lines", "data_source": DS, "source": "orders", "fields": KEY_FIELDS})
    out = dump(dataset)
    assert out["primary_key"] == ["order_id", "line_no"]
    assert out["unique_keys"] == [["email"]]
    for f in dataset.model_dump()["fields"]:
        assert "primary_key" not in f, f
        assert "unique" not in f, f
    payloads = list(dataset.deprecated_inputs)
    assert len(payloads) == len(deprecations(caught)) == 2
    assert len([p for p in payloads if "primary_key" in p.old]) == 1
    assert len([p for p in payloads if "unique" in p.old and "primary_key" not in p.old]) == 1
    assert_as_new(dataset, {"name": "lines", "data_source": DS, "source": "orders", "fields": flagless(KEY_FIELDS),
                            "primary_key": ["order_id", "line_no"], "unique_keys": [["email"]]})


def test_primary_key_members_follow_field_order() -> None:
    fields = [KEY_FIELDS[1], KEY_FIELDS[3], KEY_FIELDS[0]]
    dataset, _ = converted({"name": "lines", "data_source": DS, "source": "orders", "fields": fields})
    assert dump(dataset)["primary_key"] == ["line_no", "order_id"]


def prebuilt(name: str, datatype: DataType, flag: str | None = None) -> DatasetField:
    """A Python ``DatasetField``, carrying the field flag ``flag`` when given."""
    flags: dict[str, Any] = {flag: True} if flag else {}
    return DatasetField(name=name, datatype=datatype, **flags)


def per_spelling(caught: list[Any], token: str) -> list[Any]:
    """The recorded deprecations naming field flag ``token`` (``unique`` apart from ``unique_keys``)."""
    return [w for w in deprecations(caught) if token in payload_of(w).old.replace("unique_keys", "")]


@pytest.mark.parametrize(("order", "primary_key"), [
    pytest.param(("order_id", "line_no"), ["order_id", "line_no"], id="field-order"),
    pytest.param(("line_no", "order_id"), ["line_no", "order_id"], id="reversed"),
])
def test_prebuilt_fields_hand_their_flags_to_the_dataset(order: tuple[str, str], primary_key: list[str]) -> None:
    with recorded() as caught:
        fields = [*(prebuilt(n, DataType.INTEGER, "primary_key") for n in order),
                  prebuilt("email", DataType.STRING, "unique"), prebuilt("amount", DataType.FLOAT)]
        source: dict[str, Any] = {"source": "orders"}
        dataset = SlayerDataset(name="lines", data_source=DS, fields=fields, **source)
    out = dump(dataset)
    assert out["primary_key"] == primary_key
    assert out["unique_keys"] == [["email"]]
    for f in dataset.model_dump()["fields"]:
        assert "primary_key" not in f, f
        assert "unique" not in f, f
    assert len(per_spelling(caught, "primary_key")) == len(per_spelling(caught, "unique")) == 1
    payloads = list(dataset.deprecated_inputs)
    assert len(payloads) == 2
    assert len([p for p in payloads if "primary_key" in p.old]) == 1
    assert len([p for p in payloads if "unique" in p.old.replace("unique_keys", "")]) == 1


def test_a_flag_repeated_on_many_fields_warns_once() -> None:
    fields = [{"name": n, "datatype": "String", "unique": True} for n in ("a", "b", "email")]
    dataset, caught = converted({"name": "people", "data_source": DS, "source": "orders", "fields": fields})
    assert dump(dataset)["unique_keys"] == [["a"], ["b"], ["email"]]
    assert_one(caught, dataset, old="unique", new="unique_keys")


# --------------------------------------------------------------------------- #
# Stashed Ossie metadata
# --------------------------------------------------------------------------- #
AB_FIELDS = [{"name": "a", "datatype": "String"}, {"name": "b", "datatype": "String"}]


def test_stashed_ossie_metadata_converts() -> None:
    """Spec scenario: Stashed Ossie metadata converts."""
    raw = {"name": "pairs", "data_source": DS, "source": "orders", "fields": AB_FIELDS,
           "meta": {"owner": "finance", "osi_ai_context": {"synonyms": ["sales"]}, "osi_unique_keys": [["a", "b"]]}}
    dataset, caught = converted(raw)
    out = dump(dataset)
    assert out["ai_context"] == {"synonyms": ["sales"]}
    assert out["unique_keys"] == [["a", "b"]]
    assert out["meta"] == {"owner": "finance"}
    payloads = list(dataset.deprecated_inputs)
    assert len(payloads) == len(deprecations(caught)) == 2
    assert len([p for p in payloads if "osi_ai_context" in p.old]) == 1
    assert len([p for p in payloads if "osi_unique_keys" in p.old]) == 1
    assert_as_new(dataset, {"name": "pairs", "data_source": DS, "source": "orders", "fields": AB_FIELDS,
                            "meta": {"owner": "finance"}, "ai_context": {"synonyms": ["sales"]},
                            "unique_keys": [["a", "b"]]})


def test_dataset_extensions_convert() -> None:
    raw = doc(source="orders", meta={"osi_nonportable_extensions": [SNOWFLAKE]})
    dataset, caught = converted(raw)
    out = dump(dataset)
    assert out["nonportable_extensions"] == [SNOWFLAKE]
    assert "meta" not in out or not any(k.startswith("osi_") for k in out["meta"])
    assert_one(caught, dataset, old="osi_nonportable_extensions", new="nonportable_extensions")


REL = {"to": "customers", "from_columns": ["id"], "to_columns": ["id"]}
#: id -> (section, member, the meta key, the Ossie key, its value)
MEMBER_CASES = {
    "field_ai_context": ("fields", {"name": "amount", "datatype": "Float"}, "osi_ai_context", "ai_context",
                         "gross order value"),
    "field_extensions": ("fields", {"name": "amount", "datatype": "Float"}, "osi_nonportable_extensions",
                         "nonportable_extensions", [SNOWFLAKE]),
    "metric_ai_context": ("metrics", {"name": "revenue", "expression": "sum(amount)"}, "osi_ai_context",
                          "ai_context", {"synonyms": ["turnover"]}),
    "metric_extensions": ("metrics", {"name": "revenue", "expression": "sum(amount)"}, "osi_nonportable_extensions",
                          "nonportable_extensions", [SNOWFLAKE]),
    "relationship_ai_context": ("relationships", REL, "osi_ai_context", "ai_context", "the buyer"),
    "relationship_extensions": ("relationships", REL, "osi_nonportable_extensions", "nonportable_extensions",
                                [SNOWFLAKE]),
}


def with_member(section: str, member: dict[str, Any]) -> dict[str, Any]:
    raw = doc(source="orders")
    if section == "fields":
        raw["fields"] = [f for f in raw["fields"] if f["name"] != member["name"]] + [member]
    else:
        raw[section] = [member]
    return raw


@pytest.mark.parametrize("case", sorted(MEMBER_CASES))
def test_a_members_stashed_metadata_converts(case: str) -> None:
    section, member, meta_key, key, value = MEMBER_CASES[case]
    raw = with_member(section, {**member, "meta": {"owner": "finance", meta_key: value}})
    dataset, caught = converted(raw)
    members = dump(dataset)[section]
    [converted_member] = [m for m in members if m["name"] == member["name"]] if "name" in member else members
    assert converted_member[key] == value
    assert converted_member["meta"] == {"owner": "finance"}
    assert_one(caught, dataset, old=meta_key, new=key)
    assert_as_new(dataset, with_member(section, {**member, "meta": {"owner": "finance"}, key: value}))


def test_other_meta_entries_stay() -> None:
    dataset, caught = converted(doc(source="orders", meta={"owner": "finance", "osi_label": "x"}))
    assert dump(dataset)["meta"] == {"owner": "finance", "osi_label": "x"}
    assert deprecations(caught) == []


# --------------------------------------------------------------------------- #
# Both spellings
# --------------------------------------------------------------------------- #
#: id -> (input, the Ossie spelling, the old spelling)
CONFLICTS: dict[str, tuple[dict[str, Any], str, str]] = {
    "sql_table_source": (doc(sql_table="orders", source="orders"), "source", "sql_table"),
    "sql_source": (doc(sql=POSITIVE, source="orders", fields=[ID_FIELD]), "source", "sql"),
    "field_primary_key": ({"name": "lines", "data_source": DS, "source": "orders", "fields": KEY_FIELDS[:2],
                           "primary_key": ["order_id"]}, "primary_key", "primary_key"),
    "field_unique": ({"name": "lines", "data_source": DS, "source": "orders", "fields": KEY_FIELDS[2:],
                      "unique_keys": [["email"]]}, "unique_keys", "unique"),
    "meta_unique_keys": ({"name": "pairs", "data_source": DS, "source": "orders", "fields": AB_FIELDS,
                          "unique_keys": [["a"]], "meta": {"osi_unique_keys": [["a", "b"]]}},
                         "unique_keys", "osi_unique_keys"),
}


#: The converted metadata families: Ossie key -> (``meta`` key, the Ossie value, the ``meta`` value).
META_FAMILIES = {"ai_context": ("osi_ai_context", "x", "y"),
                 "nonportable_extensions": ("osi_nonportable_extensions", [SNOWFLAKE], [SNOWFLAKE])}
ENTITIES = ("dataset", "field", "metric", "relationship")


def meta_conflict(entity: str, key: str) -> dict[str, Any]:
    """A dataset whose ``entity`` carries Ossie's ``key`` beside the ``meta`` entry converting to it."""
    meta_key, value, stashed = META_FAMILIES[key]
    both = {key: value, "meta": {meta_key: stashed}}
    if entity == "dataset":
        return doc(source="orders", **both)
    if entity == "field":
        return doc(source="orders", fields=[{**ID_FIELD, **both}])
    if entity == "metric":
        return doc(source="orders", metrics=[{"name": "revenue", "expression": "sum(amount)", **both}])
    return doc(source="orders", relationships=[{**REL, **both}])


CONFLICTS.update({f"{entity}_meta_{key}": (meta_conflict(entity, key), key, META_FAMILIES[key][0])
                  for entity in ENTITIES for key in META_FAMILIES})


@pytest.mark.parametrize("case", sorted(CONFLICTS))
def test_both_spellings_are_refused(case: str) -> None:
    """Spec scenario: Both spellings are refused."""
    raw, new, old = CONFLICTS[case]
    given = copy.deepcopy(raw)
    with recorded(), pytest.raises(Exception) as ei:
        SlayerDataset.model_validate(given)
    typed = [e for e in errors_in(ei.value) if isinstance(e, SpellingConflictError)]
    assert typed, ei.value
    message = str(typed[0])
    assert new in message
    # ``old`` may be a substring of ``new`` (``unique`` / ``unique_keys``, the two ``primary_key``s): named apart.
    assert old in message.replace(new, "", 1), message


# --------------------------------------------------------------------------- #
# The Python attributes
# --------------------------------------------------------------------------- #
def keyed() -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "lines", "data_source": DS, "source": TABLE, "primary_key": ["order_id"], "unique_keys": [["email"]],
        "fields": flagless(KEY_FIELDS),
    })


def one_future_warning(caught: list[Any]) -> None:
    assert len([w for w in caught if issubclass(w.category, FutureWarning)]) == 1, [str(w.message) for w in caught]


def field_named(dataset: SlayerDataset, name: str) -> DatasetField:
    [f] = [f for f in dataset.fields if f.name == name]
    return f


def test_the_python_attributes_keep_working() -> None:
    """Spec scenario: The Python attributes keep working."""
    dataset = keyed()
    with recorded() as caught:
        assert dataset.sql_table == TABLE  # pyright: ignore[reportDeprecated]
    one_future_warning(caught)
    with recorded() as caught:
        assert field_named(dataset, "order_id").primary_key is True  # pyright: ignore[reportDeprecated]
    one_future_warning(caught)
    with recorded() as caught:
        dataset.assign(sql_table="public.items")
    one_future_warning(caught)
    assert dump(dataset)["source"] == "public.items"
    assert "sql_table" not in dataset.model_dump()
    assert "sql_table" not in dataset.model_dump(mode="json")
    assert "sql_table" not in json.loads(dataset.model_dump_json())


@pytest.mark.parametrize(("name", "attribute", "value"), [
    ("order_id", "primary_key", True), ("email", "primary_key", False),
    ("email", "unique", True), ("order_id", "unique", False),
])
def test_a_field_flag_reads_the_dataset_keys(name: str, attribute: str, value: bool) -> None:
    dataset = keyed()
    with recorded() as caught:
        field = field_named(dataset, name)
        read = field.primary_key if attribute == "primary_key" else field.unique  # pyright: ignore[reportDeprecated]
        assert read is value
    one_future_warning(caught)


def test_the_sql_attribute_reads_the_query() -> None:
    dataset = SlayerDataset.model_validate(doc(source=POSITIVE, fields=[ID_FIELD]))
    with recorded() as caught:
        assert dataset.sql == POSITIVE  # pyright: ignore[reportDeprecated]
    one_future_warning(caught)


def test_assigning_sql_table_changes_the_source() -> None:
    dataset = keyed()
    with recorded() as caught:
        dataset.sql_table = "public.items"  # pyright: ignore[reportDeprecated]
    one_future_warning(caught)
    assert dump(dataset)["source"] == "public.items"
    assert "sql_table" not in dataset.model_dump()


def test_assigning_sql_changes_the_source() -> None:
    dataset = keyed()
    with recorded() as caught:
        dataset.sql = POSITIVE  # pyright: ignore[reportDeprecated]
    one_future_warning(caught)
    assert dump(dataset)["source"] == POSITIVE
    assert "sql" not in dataset.model_dump()


@pytest.mark.parametrize(("name", "attribute", "key", "expected"), [
    ("line_no", "primary_key", "primary_key", ["order_id", "line_no"]),
    ("amount", "unique", "unique_keys", [["email"], ["amount"]]),
])
def test_assigning_a_field_flag_changes_the_dataset_key(name: str, attribute: str, key: str,
                                                        expected: list[Any]) -> None:
    dataset = keyed()
    with recorded() as caught:
        field = field_named(dataset, name)
        if attribute == "primary_key":
            field.primary_key = True  # pyright: ignore[reportDeprecated]
        else:
            field.unique = True  # pyright: ignore[reportDeprecated]
    one_future_warning(caught)
    assert dump(dataset)[key] == expected
    for f in dataset.model_dump()["fields"]:
        assert attribute not in f


# --------------------------------------------------------------------------- #
# A released store
# --------------------------------------------------------------------------- #
[V2_3] = [r for r in rs.RELEASES if r.name == "v2_3_0"]


@contextlib.asynccontextmanager
async def released_2_3(*, backend: str, tmp: Path) -> AsyncGenerator[StorageBackend]:
    storage = uc.open_store(V2_3.corpus(), backend=backend, tmp=tmp, online=True)
    try:
        yield storage
    finally:
        for name in await storage.list_datasources():
            if (ds := await storage.get_datasource(name)) is not None:
                engine_factory.invalidate_engine(ds)


def flags_in(fields: list[dict[str, Any]]) -> list[str]:
    return [f["name"] for f in fields if "primary_key" in f or "unique" in f]


@pytest.mark.parametrize("backend", ["yaml", "sqlite"])
async def test_a_released_store_converts_silently(backend: str, tmp_path: Path) -> None:
    """Spec scenario: A released store converts silently."""
    corpus = V2_3.corpus()
    async with released_2_3(backend=backend, tmp=tmp_path) as storage:
        with recorded() as caught:
            items = await storage.get_dataset("items", data_source="shop")
            loaded = [d for ds in await storage.list_datasources()
                      for d in (await storage.load_datasets(data_source=ds))[0]]
            responses = {key: await uc.execute(corpus, storage, key) for key in sorted(corpus.expected)}
        assert deprecations(caught) == []
        assert items is not None
        assert items.deprecated_inputs == ()
        out = dump(items)
        assert (out["source"], out["primary_key"], out.get("unique_keys", [])) == ("orders", ["order_id"], [])
        for dataset in loaded:
            assert dataset.deprecated_inputs == (), dataset.name
            assert "sql_table" not in dump(dataset), dataset.name
            assert flags_in(dump(dataset)["fields"]) == [], dataset.name
        for key, resp in responses.items():
            assert deprecated_in(resp.warnings) == [], key
            assert uc.rows(resp, ordered=corpus.expected[key]["ordered"]) == corpus.expected[key]["rows"], key
