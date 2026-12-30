"""Spec: models/field-expressions › A query-backed dataset declares derived fields; models/join-keys › A query-backed
dataset's key is judged as any dataset's."""

from __future__ import annotations

import contextlib
import copy
from collections.abc import AsyncGenerator, Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from tests._composite_shop import (
    QB_ROWS, QB_STAGE, SHOP_DS, Backend, asc, customers_to_qb, declared, plain_definitions, qb_def, save_all,
    shop_engine, shop_fixtures, shop_provider, to_customers,
)
from tests._dev2501_fixtures import raise_inside
from tests._osi_export_helpers import dataset, export_text
from tests._slayer_sql_fixtures import assert_rows, run

backend, _shop = shop_fixtures()

QB_QUERY = {"population": "qb", "dimensions": ["qb.customer_id", "qb.amount_sum"], "order": asc("qb.customer_id")}
# Typed as a table's derived field is: one with no datatype is a String.
DOUBLE = declared("double", "amount_sum * 2", datatype="Decimal")
QUAD = declared("quad", "qb.double * 2", datatype="Decimal")
CID = declared("cid", "customer_id + 0", datatype="Integer")
TIER = declared("tier", "customers.tier")
DOUBLED = [(1, 300), (2, 140), (None, 10)]
BY_CUSTOMER = {"population": "qb", "dimensions": ["qb.customer_id", "qb.double"]}
#: ``qb``'s stage with one more dimension, and with its metric dropped.
WIDER = {**QB_STAGE, "dimensions": ["orders.customer_id", "orders.payer_id"]}
NARROWER = {"population": "orders", "dimensions": ["orders.customer_id"]}


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
@contextlib.asynccontextmanager
async def _saved(backend: Backend, base: Path, *definitions: dict[str, Any]) -> AsyncGenerator[SlayerQueryEngine]:
    """The plain shop with ``definitions`` saved through the engine, in order."""
    async with shop_engine(backend, base, composites=[]) as engine:
        await save_all(engine, *definitions)
        yield engine


async def _stored(engine: SlayerQueryEngine, name: str = "qb") -> SlayerDataset | None:
    return await engine.storage.get_dataset(name, data_source=SHOP_DS)


async def _refused(engine: SlayerQueryEngine, save: Callable[[], Awaitable[Any]], *, error: str,
                   name: str = "qb") -> BaseException:
    """The typed ``error`` a save raises; what is stored under ``name`` stays as it was."""
    before = await _stored(engine, name)
    with pytest.raises(Exception) as raised:  # noqa: PT011 — the typed refusal is found below
        await save()
    assert await _stored(engine, name) == before, f"{name} changed after a refusal"
    return raise_inside(raised.value, error)


async def _edited(engine: SlayerQueryEngine, **changes: Any) -> SlayerDataset:
    """Stored ``qb`` saved again as an edit saves it: its declarations kept, ``changes`` applied."""
    loaded = await _stored(engine)
    assert loaded is not None
    document = loaded.model_dump(mode="json")
    document["fields"] = [f for f in document["fields"] if f.get("expression") is not None]
    await engine.save_dataset(SlayerDataset.model_validate({**document, **copy.deepcopy(changes)}))
    stored = await _stored(engine)
    assert stored is not None
    return stored


def _parts(dataset: SlayerDataset | None) -> tuple[set[str], list[tuple[str, Any, str]]]:
    """``(output column names, declarations)`` of a stored dataset."""
    assert dataset is not None
    return ({f.name for f in dataset.fields if f.expression is None},
            [(f.name, f.expression, str(f.datatype and f.datatype.value)) for f in dataset.fields
             if f.expression is not None])


def _relates(to: str, from_column: str, to_column: str, cardinality: str = "many_to_one") -> dict[str, Any]:
    return {"to": to, "from_columns": [from_column], "to_columns": [to_column], "cardinality": cardinality}


def _orders(*fields: dict[str, Any], relationships: tuple[dict[str, Any], ...] = ()) -> dict[str, Any]:
    """Table dataset ``orders`` declaring ``fields`` and further ``relationships``."""
    out = plain_definitions()["orders"]
    out["fields"] = [*out["fields"], *fields]
    out["relationships"] = [*out["relationships"], *relationships]
    return out


def _summary(refusal: BaseException, *, dataset: str) -> str:
    """The refusal's first line, ``dataset`` spelled ``qb``."""
    return str(refusal).splitlines()[0].replace(dataset, "qb")


# --------------------------------------------------------------------------- #
# Reading a declared field
# --------------------------------------------------------------------------- #
async def test_qb_alone_holds_orders_amount_per_customer(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await save_all(engine, qb_def())
        assert_rows(await engine.execute(QB_QUERY), QB_ROWS, backend=backend, ordered=False)


async def test_a_declared_field_is_an_expression_over_an_output_column(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(DOUBLE)) as engine:
        assert_rows(await engine.execute(BY_CUSTOMER), DOUBLED, backend=backend, ordered=False)


async def test_a_declared_field_filters_and_orders_a_query(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(DOUBLE)) as engine:
        filtered = await engine.execute({**BY_CUSTOMER, "filters": ["qb.double > 200"]})
        ordered = await engine.execute({**BY_CUSTOMER, "order": [{"field": "qb.double", "direction": "desc"}]})
    assert_rows(filtered, [(1, 300)], backend=backend)
    assert_rows(ordered, DOUBLED, backend=backend)


async def test_a_declared_field_reads_across_a_relationship(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(TIER, relationships=[to_customers()])) as engine:
        response = await engine.execute({"population": "qb", "dimensions": ["qb.customer_id", "qb.tier"]})
    assert_rows(response, [(1, "gold"), (2, "silver"), (None, None)], backend=backend, ordered=False)


async def test_a_declared_field_is_read_through_a_relationship(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(DOUBLE), customers_to_qb()) as engine:
        response = await engine.execute({"population": "customers", "dimensions": ["customers.id", "qb.double"]})
    assert_rows(response, [(1, 300), (2, 140), (3, None)], backend=backend, ordered=False)


async def test_a_declared_field_reads_its_datasets_own_field_by_path(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(DOUBLE, QUAD)) as engine:
        response = await engine.execute({"population": "qb", "dimensions": ["qb.quad"]})
    assert_rows(response, [(600,), (280,), (20,)], backend=backend, ordered=False)


async def test_a_declared_field_takes_an_output_columns_name(backend: Backend, tmp_path: Path) -> None:
    twice = declared("amount_sum", "amount_sum * 2", datatype="Decimal")
    async with _saved(backend, tmp_path, qb_def(twice)) as engine:
        response = await engine.execute({"population": "qb", "dimensions": ["qb.amount_sum"]})
    assert_rows(response, [(300,), (140,), (10,)], backend=backend, ordered=False)


async def test_a_saved_metric_aggregates_a_declared_field(backend: Backend, tmp_path: Path) -> None:
    doubled = {"name": "doubled", "expression": "sum(double)"}
    async with _saved(backend, tmp_path, qb_def(DOUBLE, metrics=[doubled])) as engine:
        response = await engine.execute({"population": "qb", "metrics": ["qb.doubled"]})
    assert_rows(response, [(450,)], backend=backend)


async def test_a_declared_field_is_a_metrics_argument(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(DOUBLE)) as engine:
        response = await engine.execute({"population": "qb", "metrics": ["sum(qb.double)"]})
    assert_rows(response, [(450,)], backend=backend)


async def test_a_declared_field_is_a_column_in_slayer_sql(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(DOUBLE)) as engine:
        response = await run(engine, "SELECT customer_id, double FROM qb ORDER BY customer_id")
    assert_rows(response, DOUBLED, backend=backend, ordered=False)


async def test_a_dataset_filter_reads_a_declared_field(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(CID, filters=["qb.cid = 1"])) as engine:
        assert_rows(await engine.execute(QB_QUERY), [(1, 150)], backend=backend)


async def test_a_declared_fields_filter_reads_an_output_column(backend: Backend, tmp_path: Path) -> None:
    big = declared("big", "amount_sum", datatype="Decimal", filter="customer_id = 1")
    async with _saved(backend, tmp_path, qb_def(big)) as engine:
        response = await engine.execute({"population": "qb", "dimensions": ["qb.customer_id", "qb.big"]})
    assert_rows(response, [(1, 150), (2, None), (None, None)], backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# Checked when saved
# --------------------------------------------------------------------------- #
async def test_a_bare_name_that_is_no_output_column_is_refused(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path) as engine:
        refusal = await _refused(engine, lambda: save_all(engine, qb_def(declared("x", "missing * 2"))),
                                 error="SlayerError")
    assert "'x'" in str(refusal)
    assert "missing" in str(refusal)


@pytest.mark.parametrize("fields", [({"name": "x"},), (DOUBLE, {"name": "x"})], ids=["alone", "beside-a-declaration"])
async def test_a_field_with_no_expression_is_refused(backend: Backend, tmp_path: Path,
                                                     fields: tuple[dict[str, Any], ...]) -> None:
    async with _saved(backend, tmp_path) as engine:
        definition = qb_def(*fields)
        with pytest.raises(ValueError, match="generated"):
            await save_all(engine, definition)
        assert await _stored(engine) is None


async def test_a_declared_field_that_aggregates_is_refused_as_a_tables_is(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path) as engine:
        table = await _refused(engine, lambda: save_all(engine, _orders(declared("total", "sum(amount)"))),
                               error="FieldExpressionError", name="orders")
        refusal = await _refused(engine, lambda: save_all(engine, qb_def(declared("total", "sum(amount_sum)"))),
                                 error="FieldExpressionError")
    assert type(refusal) is type(table)
    assert getattr(refusal, "owner") == getattr(table, "owner") == "Field 'total'"


async def test_a_declared_field_over_a_fanning_path_is_refused(backend: Backend, tmp_path: Path) -> None:
    fanning = qb_def(declared("last", "orders.amount"),
                     relationships=[_relates("orders", "customer_id", "customer_id", "one_to_many")])
    async with _saved(backend, tmp_path) as engine:
        refusal = await _refused(engine, lambda: save_all(engine, fanning), error="DerivedFieldFanningError")
    assert (getattr(refusal, "field"), getattr(refusal, "dataset"), getattr(refusal, "hop")) == ("last", "qb", "orders")


async def test_declared_fields_that_read_each_other_in_a_cycle_are_refused(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path) as engine:
        refusal = await _refused(engine, lambda: save_all(engine, qb_def(declared("a", "qb.b"), declared("b", "qb.a"))),
                                 error="DatasetFieldCycleError")
    assert {("qb", "a"), ("qb", "b")} <= set(getattr(refusal, "cycle"))


async def test_dropping_an_output_column_a_declared_field_reads_is_refused(backend: Backend, tmp_path: Path) -> None:
    async with _saved(backend, tmp_path, qb_def(DOUBLE)) as engine:
        refusal = await _refused(engine, lambda: _edited(engine, source_queries=[NARROWER]), error="SlayerError")
    assert "double" in str(refusal)
    assert "amount_sum" in str(refusal)


async def test_a_declaration_is_stored_as_written_and_output_columns_follow_the_query(backend: Backend,
                                                                                      tmp_path: Path) -> None:
    written = [("double", "amount_sum * 2", "Decimal")]
    async with _saved(backend, tmp_path, qb_def(DOUBLE)) as engine:
        first = _parts(await _stored(engine))
        again = _parts(await _edited(engine))
        wider = _parts(await _edited(engine, source_queries=[WIDER], primary_key=[], unique_keys=[]))
        response = await engine.execute({"population": "qb", "dimensions": ["qb.payer_id"], "metrics": ["sum(qb.double)"],
                                         "order": asc("qb.payer_id")})
    assert first == again == ({"customer_id", "amount_sum"}, written)
    assert wider == ({"customer_id", "payer_id", "amount_sum"}, written)
    assert_rows(response, [(1, 100), (2, 340), (3, 10)], backend=backend)


# --------------------------------------------------------------------------- #
# Keys
# --------------------------------------------------------------------------- #
async def test_a_computed_field_of_a_query_backed_dataset_keys_its_relationship(backend: Backend,
                                                                                tmp_path: Path) -> None:
    buyer = {**to_customers("cid"), "name": "buyer"}
    async with _saved(backend, tmp_path, qb_def(CID, relationships=[buyer])) as engine:
        response = await engine.execute({"population": "qb", "dimensions": ["qb.cid", "qb.buyer.tier"]})
    assert_rows(response, [(1, "gold"), (2, "silver"), (None, None)], backend=backend, ordered=False)


async def test_a_computed_field_of_a_query_backed_dataset_is_a_target_key(backend: Backend, tmp_path: Path) -> None:
    customers = customers_to_qb(to_column="cid")
    customers["relationships"][-1]["name"] = "spend"
    query = {"population": "customers", "dimensions": ["customers.id", "customers.spend.amount_sum"]}
    async with _saved(backend, tmp_path, qb_def(CID), customers) as engine:
        response = await engine.execute(query)
    assert_rows(response, [(1, 150), (2, 70), (3, None)], backend=backend, ordered=False)


async def test_a_key_reading_another_dataset_is_refused_as_a_tables_is(backend: Backend, tmp_path: Path) -> None:
    by_tier = _relates("regions", "tier", "name")
    async with _saved(backend, tmp_path) as engine:
        table = await _refused(engine, lambda: save_all(engine, _orders(TIER, relationships=(by_tier,))),
                               error="RelationshipKeyError", name="orders")
        refusal = await _refused(engine, lambda: save_all(engine, qb_def(TIER, relationships=[to_customers(), by_tier])),
                                 error="RelationshipKeyError")
    assert "'tier'" in _summary(table, dataset="orders")
    assert _summary(refusal, dataset="qb") == _summary(table, dataset="orders")


async def test_a_key_carrying_a_filter_is_refused_as_a_tables_is(backend: Backend, tmp_path: Path) -> None:
    on_table = declared("cid", "customer_id", filter="amount > 60")
    on_qb = declared("cid", "customer_id", filter="amount_sum > 100")
    async with _saved(backend, tmp_path) as engine:
        table = await _refused(engine, lambda: save_all(engine, _orders(on_table, relationships=(to_customers("cid"),))),
                               error="RelationshipKeyError", name="orders")
        refusal = await _refused(engine, lambda: save_all(engine, qb_def(on_qb, relationships=[to_customers("cid")])),
                                 error="RelationshipKeyError")
    assert "'cid'" in _summary(table, dataset="orders")
    assert _summary(refusal, dataset="qb") == _summary(table, dataset="orders")


# --------------------------------------------------------------------------- #
# Ossie export and import
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("fields", [(), (DOUBLE,)], ids=["no-declaration", "declared"])
async def test_a_declared_field_is_exported_and_imported_with_its_expression(
    backend: Backend, tmp_path: Path, fields: tuple[dict[str, Any], ...],
) -> None:
    provider = shop_provider(backend, tmp_path)
    async with shop_engine(backend, tmp_path / "source", composites=[], provider=provider) as source:
        await save_all(source, qb_def(*fields))
        result = await export_osi(engine=source, datasource=SHOP_DS)
    exported = {f["name"] for f in dataset(result.document, "qb").get("fields") or []}
    assert exported == {"customer_id", "amount_sum", *(f["name"] for f in fields)}
    path = tmp_path / "shop.osi.yaml"
    path.write_text(export_text(result), encoding="utf-8")
    async with shop_engine(backend, tmp_path / "target", composites=[], datasets=[], provider=provider) as target:
        await import_osi(storage=target.storage, path=path, data_source=SHOP_DS, engine=target)
        loaded = await target.storage.get_dataset("qb", data_source=SHOP_DS)
        assert loaded is not None
        assert {f.name: f.expression for f in loaded.fields if f.expression} == {
            f["name"]: f["expression"] for f in fields}
        if fields:
            assert_rows(await target.execute({**BY_CUSTOMER, "order": asc("qb.customer_id")}), DOUBLED,
                        backend=backend)
