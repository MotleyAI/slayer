"""Query execution reads samples without profiling, and only those the caller may see (spec: models/sample-profiling)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine import profiling
from slayer.engine.query_engine import SlayerQueryEngine
from tests._absent_value_fixtures import (
    BACKENDS, DS, STATUSES, absent, field_of, filtered, holding_engine, only, orders_dataset, policy, profile,
    shop_engine, shop_store,
)
from tests._engine_helpers import owned_query_engine

HOLDERS = ("policy", "read_only")
CANCELLED = "orders.status = 'Cancelled'"


@pytest.fixture
def profiled(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every profiling query, as ``<kind> <dataset>``."""
    calls: list[str] = []

    def recording(kind: str, real: Any) -> Any:
        async def run(*, dataset: SlayerDataset, engine: SlayerQueryEngine, **kw: Any) -> Any:
            calls.append(f"{kind} {dataset.name}")
            return await real(dataset=dataset, engine=engine, **kw)
        return run

    for name in ("_profile_categorical", "_profile_numeric_temporal", "_probe"):
        monkeypatch.setattr(profiling, name, recording(name, getattr(profiling, name)))
    return calls


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


class TestNoProfilingAtExecution:
    async def test_an_unsampled_column_is_read_as_unsampled(self, backend: str, profiled: list[str]) -> None:
        async with shop_engine(backend, datasets=[orders_dataset(backend=backend, samples=False)]) as eng:
            resp = await eng.execute(filtered("orders.status = 'Completed'", "orders.note = 'nope'"))
        assert profiled == []
        assert absent(resp) == []

    @pytest.mark.parametrize("holder", HOLDERS)
    async def test_an_engine_holding_no_sample_never_profiles(self, backend: str, holder: str,
                                                              profiled: list[str]) -> None:
        async with holding_engine(holder, backend, datasets=[orders_dataset(backend=backend, samples=False)]) as eng:
            resp = await eng.execute(filtered("orders.status = 'Completed'"))
        assert profiled == []
        assert absent(resp) == []


class TestPolicy:
    async def test_without_a_policy_the_persisted_samples_are_read(self, backend: str) -> None:
        async with shop_engine(backend) as eng:
            assert only(await eng.execute(filtered(CANCELLED)))["suggestion"] == "cancelled"

    async def test_a_policy_engine_never_reads_persisted_samples(self, backend: str) -> None:
        async with shop_engine(backend, policy=policy()) as eng:
            resp = await eng.execute(filtered(CANCELLED))
        assert absent(resp) == []
        dumped = resp.model_dump_json()
        assert all(other not in dumped for other in ("cancelled", "refunded")), dumped

    async def test_a_policy_engine_reads_its_own_samples(self, backend: str) -> None:
        async with holding_engine("policy", backend) as eng:
            assert field_of(await profile(eng), "status").sampled_values == ["completed"]
            resp = await eng.execute(filtered("orders.status = 'refunded'"))
        w = only(resp)
        assert w["value"] == "refunded"
        dumped = resp.model_dump_json()
        assert "cancelled" not in dumped, dumped

    async def test_without_a_policy_every_tenants_value_is_present(self, backend: str) -> None:
        async with shop_engine(backend) as eng:
            assert absent(await eng.execute(filtered("orders.status = 'refunded'"))) == []


class TestReadOnlyStorage:
    async def test_read_only_storage_reads_engine_held_samples(self, backend: str) -> None:
        async with holding_engine("read_only", backend,
                                  datasets=[orders_dataset(backend=backend, samples=False)]) as eng:
            assert field_of(await profile(eng), "status").sampled_values is not None
            w = only(await eng.execute(filtered("orders.status = 'Completed'")))
        assert (w["value"], w["suggestion"]) == ("Completed", "completed")

    async def test_read_only_storage_reads_persisted_samples(self, backend: str, profiled: list[str]) -> None:
        async with holding_engine("read_only", backend) as eng:
            w = only(await eng.execute(filtered("orders.status = 'Completed'")))
        assert w["suggestion"] == "completed"
        assert profiled == []


def _floored() -> SlayerDataset:
    """SQL-backed over ``orders`` with a ``{floor}`` threshold (default 0)."""
    return SlayerDataset(
        name="floored", data_source=DS, query_variables={"floor": 0},
        source="SELECT id, org, status FROM orders WHERE amount >= {floor}", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="org", datatype=DataType.STRING),
                DatasetField(name="status", datatype=DataType.STRING)],
    )


def _statuses() -> SlayerDataset:
    return SlayerDataset.model_validate({"name": "statuses", "data_source": DS, "source_queries": [
        {"population": "orders", "dimensions": ["orders.status"],
         "metrics": [{"metric": "count(orders.*)", "alias": "n"}]}]})


def _live_typed(backend: str) -> SlayerDataset:
    """``orders`` with ``note`` untyped, so the query types it live."""
    dataset = orders_dataset(backend=backend, samples=False)
    return dataset.model_copy(update={"fields": [
        DatasetField(name="note", datatype=None) if f.name == "note" else f for f in dataset.fields]})


class TestHeldSampleKeys:
    """The engine finds the samples it holds for the dataset as loaded."""

    @pytest.mark.parametrize("holder", HOLDERS)
    @pytest.mark.parametrize("variables", [None, {"floor": 15}])
    async def test_a_variable_bound_dataset(self, backend: str, holder: str, variables: Any) -> None:
        async with holding_engine(holder, backend, datasets=[orders_dataset(backend=backend), _floored()]) as eng:
            await profile(eng, "floored")
            resp = await eng.execute({"population": "floored", "metrics": ["count(floored.*)"],
                                      "filters": ["floored.status = 'Completed'"]}, variables=variables)
        assert only(resp)["field"] == "floored.status"

    @pytest.mark.parametrize("holder", HOLDERS)
    async def test_a_query_backed_dataset(self, backend: str, holder: str) -> None:
        async with holding_engine(holder, backend, saved=(_statuses(),)) as eng:
            assert field_of(await profile(eng, "statuses"), "status").sampled_values
            resp = await eng.execute({"population": "statuses", "metrics": ["sum(statuses.n)"],
                                      "filters": ["statuses.status = 'Completed'"]})
        assert only(resp)["field"] == "statuses.status"

    @pytest.mark.parametrize("holder", HOLDERS)
    async def test_a_live_typed_dataset(self, backend: str, holder: str) -> None:
        async with holding_engine(holder, backend, datasets=[_live_typed(backend)]) as eng:
            await profile(eng)
            assert only(await eng.execute(filtered("orders.status = 'Completed'")))["value"] == "Completed"

    async def test_another_policy_engine_holds_no_sample(self, backend: str) -> None:
        async with shop_store(backend, datasets=[orders_dataset(backend=backend, samples=False)]) as (storage, _, _):
            async with owned_query_engine(storage=storage, policy=policy("b")) as other:
                await profile(other)
            async with owned_query_engine(storage=storage, policy=policy("a")) as eng:
                assert absent(await eng.execute(filtered("orders.status = 'Completed'"))) == []
                await profile(eng)
                assert only(await eng.execute(filtered("orders.status = 'Completed'")))["value"] == "Completed"

    async def test_the_stored_dataset_is_never_changed(self, backend: str) -> None:
        async with holding_engine("policy", backend) as eng:
            await profile(eng)
            await eng.execute(filtered("orders.status = 'refunded'"))
            stored = await eng.storage.get_dataset("orders", data_source=DS)
        assert stored is not None
        assert field_of(stored.fields, "status").sampled_values == STATUSES
