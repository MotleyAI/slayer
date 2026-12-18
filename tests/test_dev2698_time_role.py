"""A field's time role (``dimension.is_time``) and the time axis it gates.

Spec: ``models/time-role``, the ``queries/time-spine`` delta and ``models/semantic-model-documents`` › dimension is read
as written.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import DataType
from slayer.core.errors import DefaultTimeDimensionTypeError, TimeDimensionFieldError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.time_spine import check_default_time_dimension
from slayer.graphql.names import time_fields
from slayer.inspect.service import InspectService
from slayer.search.service import SearchService
from tests._dev2015_fixtures import MONTHS, broadcast_warnings, by_bucket, m, spine_query, value
from tests._dev2243_fixtures import (
    DS, STORAGES, dataset, document_engine, document_text, field, make_storage, store_document,
)
from tests._dev2698_fixtures import (
    BACKENDS, OPTED_IN, OPTED_OUT, TABLES, as_json, dimension, named, orders_doc, reply, row, section,
    time_role,
)
from tests._osi_export_fixtures import customers, orders, orders_fields
from tests._osi_export_helpers import dataset as exported_dataset, export_datasets, field as exported_field, make_env

ORDERS_OPTED_OUT = orders_doc(created_at=OPTED_OUT)
AUDIT_DOC = document_text(name="audit", datasets=[dataset("audit", primary_key=["id"], fields=[
    field("id"), field("created_at", datatype="Date", dimension=OPTED_OUT)])])
BALANCES_DOC = document_text(name="ledger", datasets=[dataset("balances", primary_key=["id"], fields=[
    field("id"), field("year", datatype="Integer", dimension=OPTED_IN), field("amount", datatype="Float")])])
#: ``orders`` with ``created_at`` opted out, ``year`` (an Integer) opted in, ``order_date`` at Ossie's default.
ROLES_DOC = orders_doc(created_at=OPTED_OUT, extra_fields=[field("year", "LENGTH(status)", datatype="Integer",
                                                                 dimension=OPTED_IN)])
BROADCAST = {"to_many_handling": "broadcast"}


def _field(name: str, datatype: DataType | None, **extra: Any) -> DatasetField:
    return DatasetField.model_validate({"name": name, "datatype": datatype, **extra})


def _standalone(name: str, *fields: DatasetField, **extra: Any) -> SlayerDataset:
    return SlayerDataset(name=name, source=name, data_source=DS, fields=list(fields), **extra)


def _stored_field(text: str, dataset_name: str, name: str) -> dict[str, Any]:
    [entry] = [d for d in yaml.safe_load(text)["datasets"] if d["name"] == dataset_name]
    [found] = [f for f in entry["fields"] if f["name"] == name]
    return found


# --------------------------------------------------------------------------- #
# The derivation
# --------------------------------------------------------------------------- #
def test_the_default_follows_the_datatype() -> None:
    """Spec scenario: The default follows the datatype."""
    fields = {f.name: f for f in (_field("order_date", DataType.DATE), _field("opened_at", DataType.TIME),
                                  _field("customer_id", DataType.INTEGER), _field("note", None))}
    assert {n: time_role(f) for n, f in fields.items()} == {
        "order_date": True, "opened_at": True, "customer_id": False, "note": False}
    assert all(dimension(f) is None for f in fields.values())


def test_a_time_field_has_the_role_and_is_never_an_axis() -> None:
    sole = _standalone("shifts", _field("id", DataType.STRING), _field("opened_at", DataType.TIME),
                       primary_key=["id"])
    opened_at = sole.get_field("opened_at")
    assert opened_at is not None
    assert time_role(opened_at)
    assert sole.effective_default_time_dimension is None
    declared = sole.model_copy(update={"default_time_dimension": "opened_at"})
    with pytest.raises(DefaultTimeDimensionTypeError):
        check_default_time_dimension(declared)


def test_the_explicit_flag_wins() -> None:
    """Spec scenario: The explicit flag wins."""
    created_at = _field("created_at", DataType.DATETIME, dimension=OPTED_OUT)
    year = _field("year", DataType.INTEGER, dimension=OPTED_IN)
    assert (time_role(created_at), time_role(year)) == (False, True)
    assert (dimension(created_at), dimension(year)) == (OPTED_OUT, OPTED_IN)


async def test_a_stashed_1x_flag_is_read(tmp_path: Path) -> None:
    """Spec scenario: A stashed 1.x flag is read."""
    stashed = _field("created_at", DataType.DATE, meta={"osi_is_time": False})
    assert dimension(stashed) == OPTED_OUT
    assert "osi_is_time" not in (stashed.meta or {})
    assert not time_role(stashed)
    storage = make_storage("yaml", tmp_path)
    await storage.save_dataset(_standalone("events", _field("id", DataType.STRING), stashed, primary_key=["id"]))
    loaded = await storage.get_dataset("events", data_source=DS)
    assert loaded is not None
    reread = loaded.get_field("created_at")
    assert reread is not None
    assert (dimension(reread), time_role(reread)) == (OPTED_OUT, False)
    assert "osi_is_time" not in (reread.meta or {})


@pytest.mark.parametrize("kind", STORAGES)
async def test_dimension_is_read_as_written(tmp_path: Path, kind: str) -> None:
    """Spec scenario: dimension is read as written."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, ORDERS_OPTED_OUT)
    orders_ds = await storage.get_dataset("orders", data_source=DS)
    assert orders_ds is not None
    created_at, order_date = orders_ds.get_field("created_at"), orders_ds.get_field("order_date")
    assert created_at is not None
    assert order_date is not None
    assert (dimension(created_at), dimension(order_date)) == (OPTED_OUT, None)
    await storage.save_dataset(orders_ds)
    assert await storage.get_semantic_model_text("sales", data_source=DS) == ORDERS_OPTED_OUT


# --------------------------------------------------------------------------- #
# The role classifies and never changes the datatype
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_opted_out_date_is_still_bucketed(backend: str) -> None:
    """Spec scenario: An opted-out date is still bucketed."""
    count = {"metric": "count(orders.*)", "alias": "n"}
    async with document_engine(backend=backend, documents=(ORDERS_OPTED_OUT,), tables=TABLES) as engine:
        bucketed = await engine.execute({"time_dimensions": [{"field": "orders.created_at", "granularity": "month",
                                                              "alias": "m"}], "metrics": [count]})
        truncated = await engine.execute({"dimensions": [{"field": "date_trunc('month', orders.created_at)",
                                                          "alias": "m"}], "metrics": [count]})
    for resp in (bucketed, truncated):
        assert [(str(r["m"])[:7], int(r["n"])) for r in resp.data] == [("2025-03", 3)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_integer_year_with_the_role_is_refused_as_a_time_dimension(backend: str) -> None:
    """Spec scenario: An integer year with the role is refused as a time dimension."""
    async with document_engine(backend=backend, documents=(BALANCES_DOC,), tables=TABLES) as engine:
        with pytest.raises(TimeDimensionFieldError) as raised:
            await engine.execute({"time_dimensions": [{"field": "balances.year", "granularity": "year"}],
                                  "metrics": ["sum(balances.amount)"]})
        plain_dim = await engine.execute({"dimensions": ["balances.year"], "metrics": ["sum(balances.amount)"]})
    message = str(raised.value)
    assert "year" in message
    assert "time role" in message
    assert "Date" in message
    assert sorted(int(value(r, "year")) for r in plain_dim.data) == [2025, 2026]


# --------------------------------------------------------------------------- #
# Listings show a non-default role
# --------------------------------------------------------------------------- #
async def test_inspect_states_a_non_default_role() -> None:
    """Spec scenario: Inspect states a non-default role."""
    async with document_engine(documents=(ROLES_DOC,), tables=TABLES) as engine:
        service = InspectService(storage=engine.storage, engine=engine)
        shown = await service.inspect(reference="orders", entity_type="dataset", compact=False, sections=["fields"])
        payload = as_json(await service.inspect(reference="orders", entity_type="dataset", compact=False,
                                                format="json", sections=["fields"]))
        leaves = {name: await service.inspect(reference=f"orders.{name}", entity_type="field", compact=False)
                  for name in ("created_at", "year", "order_date")}
        leaf_json = {name: as_json(await service.inspect(reference=f"orders.{name}", entity_type="field",
                                                         compact=False, format="json"))
                     for name in ("created_at", "year", "order_date")}
    fields = section(shown, "Fields")
    assert "not a time dimension" in row(fields, "created_at")
    assert "time dimension" in row(fields, "year")
    assert "not a time dimension" not in row(fields, "year")
    assert "time dimension" not in row(fields, "order_date")
    by_name = {f["name"]: f for f in payload["fields"]}
    assert by_name["created_at"]["dimension"] == OPTED_OUT
    assert by_name["year"]["dimension"] == OPTED_IN
    assert "dimension" not in by_name["order_date"]
    assert "not a time dimension" in leaves["created_at"]
    assert "time dimension" in leaves["year"]
    assert "not a time dimension" not in leaves["year"]
    assert "time dimension" not in leaves["order_date"]
    assert [d["dimension"] for d in named(leaf_json["created_at"], "created_at") if "dimension" in d] == [OPTED_OUT]
    assert [d["dimension"] for d in named(leaf_json["year"], "year") if "dimension" in d] == [OPTED_IN]
    assert not [d for d in named(leaf_json["order_date"], "order_date") if "dimension" in d]


async def test_search_text_states_a_non_default_role() -> None:
    async with document_engine(documents=(ROLES_DOC,), tables=TABLES) as engine:
        hits = await SearchService(storage=engine.storage).search(question="orders created_at year order_date",
                                                                  max_results=50, compact=False)
    texts = {h.id: h.text for h in hits.results}
    assert "not a time dimension" in texts[f"{DS}.orders.created_at"]
    assert "time dimension" in texts[f"{DS}.orders.year"]
    assert "not a time dimension" not in texts[f"{DS}.orders.year"]
    assert "time dimension" not in texts[f"{DS}.orders.order_date"]


def test_graphql_leaves_an_opted_out_date_out_of_the_time_dimensions() -> None:
    """Spec scenario: GraphQL leaves an opted-out date out of the time dimensions."""
    orders_ds = _standalone("orders", _field("order_date", DataType.DATE),
                            _field("created_at", DataType.DATE, dimension=OPTED_OUT),
                            _field("year", DataType.INTEGER, dimension=OPTED_IN))
    assert time_fields(orders_ds, left_out=set()) == ["order_date"]


async def test_the_export_writes_the_dimension_a_field_carries(tmp_path: Path) -> None:
    env = await make_env(tmp_path)
    opted_out = _field("ordered_late", DataType.DATETIME, expression="ordered_at", dimension=OPTED_OUT)
    result = await export_datasets(env, customers(), orders(fields=[*orders_fields(), opted_out]))
    exported = exported_field(exported_dataset(result.document, "orders"), "ordered_late")
    assert exported is not None
    assert exported["dimension"] == OPTED_OUT


# --------------------------------------------------------------------------- #
# The role follows a field through stages
# --------------------------------------------------------------------------- #
_STAGE_COLUMNS = {
    "pass-through": {"dimensions": ["orders.created_at"]},
    "renamed": {"dimensions": [{"field": "orders.created_at", "alias": "c"}]},
    "bucketed": {"time_dimensions": [{"field": "orders.created_at", "granularity": "month"}]},
}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("shape", list(_STAGE_COLUMNS))
async def test_an_opted_out_date_stays_opted_out_one_stage_later(backend: str, shape: str) -> None:
    """Spec scenario: An opted-out date stays opted out one stage later."""
    stage = {"name": "s", "population": "orders", **_STAGE_COLUMNS[shape],
             "metrics": [m("sum(orders.amount)", "revenue")]}
    async with document_engine(backend=backend, documents=(ORDERS_OPTED_OUT,), tables=TABLES) as engine:
        resp = await engine.execute([stage, spine_query(metrics=[m("sum(s.revenue)", "r")], **BROADCAST)])
    assert by_bucket(resp, ["r"]) == {k: (220.0,) for k in MONTHS}
    assert broadcast_warnings(resp)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_computed_column_takes_its_types_default(backend: str) -> None:
    """Spec scenario: A computed column takes its type's default."""
    stage = {"name": "s", "population": "orders", "dimensions": ["orders.customer_id"],
             "metrics": [m("min(orders.created_at)", "first_seen")]}
    async with document_engine(backend=backend, documents=(ORDERS_OPTED_OUT,), tables=TABLES) as engine:
        resp = await engine.execute([stage, spine_query(metrics=[m("count(s.customer_id)", "c")])])
    assert by_bucket(resp, ["c"]) == {k: (2.0 if k == "2025-03" else 0.0,) for k in MONTHS}


# --------------------------------------------------------------------------- #
# The dataset tools set and clear the flag
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_setting_and_clearing_the_flag(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Setting and clearing the flag."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, orders_doc())
    for given, stored, role in ((OPTED_OUT, OPTED_OUT, False), (None, None, True)):
        out = await reply(storage, "edit_dataset", dataset_name="orders", data_source=DS,
                          fields=[{"name": "created_at", "dimension": given}])
        assert "Error" not in out, out
        text = await storage.get_semantic_model_text("sales", data_source=DS)
        assert text is not None
        assert _stored_field(text, "orders", "created_at").get("dimension") == stored
        loaded = await storage.get_dataset("orders", data_source=DS)
        assert loaded is not None
        created_at = loaded.get_field("created_at")
        assert created_at is not None
        assert (dimension(created_at), time_role(created_at)) == (stored, role)


async def test_an_absent_dimension_key_keeps_the_flag(tmp_path: Path) -> None:
    storage = make_storage("yaml", tmp_path)
    await store_document(storage, ORDERS_OPTED_OUT)
    out = await reply(storage, "edit_dataset", dataset_name="orders", data_source=DS,
                      fields=[{"name": "created_at", "description": "When the row was written."}])
    assert "Error" not in out, out
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    created_at = loaded.get_field("created_at")
    assert created_at is not None
    assert dimension(created_at) == OPTED_OUT


@pytest.mark.parametrize("kind", STORAGES)
async def test_opting_out_the_declared_default_is_refused(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Opting out the declared default is refused."""
    storage = make_storage(kind, tmp_path)
    await store_document(storage, orders_doc())
    out = await reply(storage, "edit_dataset", dataset_name="orders", data_source=DS,
                      default_time_dimension="order_date")
    assert "Error" not in out, out
    before = await storage.get_semantic_model_text("sales", data_source=DS)
    refused = await reply(storage, "edit_dataset", dataset_name="orders", data_source=DS,
                          fields=[{"name": "order_date", "dimension": OPTED_OUT}])
    assert "DefaultTimeDimensionTypeError" in refused or "default_time_dimension" in refused, refused
    for name in ("orders", "order_date", "default_time_dimension", "is_time"):
        assert name in refused, (name, refused)
    assert await storage.get_semantic_model_text("sales", data_source=DS) == before


# --------------------------------------------------------------------------- #
# queries/time-spine: the axis needs the role and a calendar type
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_opted_out_date_leaves_the_other_date_as_the_axis(backend: str) -> None:
    """Spec scenario: An opted-out date leaves the other date as the axis."""
    async with document_engine(backend=backend, documents=(ORDERS_OPTED_OUT,), tables=TABLES) as engine:
        spine = await engine.execute(spine_query(metrics=[m("sum(orders.amount)", "o")]))
        last = await engine.execute({"population": "orders", "metrics": [m("last(orders.amount)", "l")]})
    assert by_bucket(spine, ["o"]) == {"2025-01": (150.0,), "2025-02": (70.0,), **{k: (None,) for k in MONTHS[2:]}}
    assert not [w for w in spine.warnings or [] if w.kind == "associated"]
    assert float(value(last.data[0], "l")) == 70.0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_sole_opted_out_date_is_no_axis(backend: str) -> None:
    """Spec scenario: A sole opted-out date is no axis."""
    async with document_engine(backend=backend, documents=(AUDIT_DOC,), tables=TABLES) as engine:
        resp = await engine.execute(spine_query(metrics=[m("count(audit.*)", "c")], **BROADCAST))
    assert by_bucket(resp, ["c"]) == {k: (2.0,) for k in MONTHS}
    assert broadcast_warnings(resp)


async def test_a_declared_default_naming_an_opted_out_date_is_refused() -> None:
    """Spec scenario: A declared default naming an opted-out date is refused."""
    declared = _standalone("orders", _field("order_id", DataType.STRING),
                           _field("order_date", DataType.DATE), _field("created_at", DataType.DATE, dimension=OPTED_OUT),
                           default_time_dimension="created_at", primary_key=["order_id"])
    async with document_engine(documents=(), tables=TABLES) as engine:
        with pytest.raises(DefaultTimeDimensionTypeError) as raised:
            await engine.save_dataset(declared)
        assert await engine.storage.get_dataset("orders", data_source=DS) is None
    message = str(raised.value)
    for name in ("orders", "created_at", "default_time_dimension", "is_time"):
        assert name in message, (name, message)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_stored_opted_out_default_fails_when_its_axis_is_needed(backend: str) -> None:
    """Spec scenario: A stored opted-out default fails when its axis is needed."""
    async with document_engine(backend=backend, documents=(ORDERS_OPTED_OUT,), tables=TABLES) as engine:
        stored = await engine.storage.get_dataset("orders", data_source=DS)
        assert stored is not None
        await engine.storage.save_dataset(stored.model_copy(update={"default_time_dimension": "created_at"}),
                                          _validate=False)
        text = await engine.storage.get_semantic_model_text("sales", data_source=DS)
        assert text is not None
        assert _stored_field(text, "orders", "created_at")["dimension"] == OPTED_OUT
        query = spine_query(metrics=[m("sum(orders.amount)", "o")])
        with pytest.raises(DefaultTimeDimensionTypeError) as raised:
            await engine.execute(query)
        by_status = await engine.execute({"dimensions": ["orders.status"], "metrics": [m("sum(orders.amount)", "o")]})
    assert "created_at" in str(raised.value)
    assert sorted((value(r, "status"), float(value(r, "o"))) for r in by_status.data) == [("hold", 70.0), ("ok", 150.0)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_integer_year_with_the_time_role_is_no_axis(backend: str) -> None:
    """Spec scenario: An integer year with the time role is no axis."""
    declared = _standalone("balances", _field("id", DataType.STRING),
                           _field("year", DataType.INTEGER, dimension=OPTED_IN), _field("amount", DataType.FLOAT),
                           default_time_dimension="year", primary_key=["id"])
    async with document_engine(backend=backend, documents=(BALANCES_DOC,), tables=TABLES) as engine:
        renamed = declared.model_copy(update={"name": "balances_declared"})
        with pytest.raises(DefaultTimeDimensionTypeError) as raised:
            await engine.save_dataset(renamed)
        resp = await engine.execute(spine_query(metrics=[m("sum(balances.amount)", "a")], **BROADCAST))
    message = str(raised.value)
    assert "year" in message
    assert "time role" in message
    assert "Date" in message
    assert by_bucket(resp, ["a"]) == {k: (30.0,) for k in MONTHS}
    assert broadcast_warnings(resp)
