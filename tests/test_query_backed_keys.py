"""Spec: models/save-validation › A query-backed dataset's keys come from its backing query."""

from __future__ import annotations

import pickle
from typing import Any

import pytest

from slayer.core.errors import DatasetKeyError, _rebuild_dataset_key_error
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._deprecated_input_helpers import errors_in
from tests._dev1737_fixtures import seed_backend
from tests._dev2437_fixtures import CLEAN, DS, tables
from tests._engine_helpers import seeded_exec_engine

BACKENDS = ["sqlite", "duckdb"]
BY_REGION = {"population": "customers", "dimensions": ["customers.region"],
             "metrics": [{"metric": "count(*)", "alias": "n"}]}


def _customers() -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "customers", "source": "customers", "data_source": DS,
        "fields": [{"name": n, "datatype": "String"} for n in ("customer_id", "region", "manager_id", "tier")]
        + [{"name": "weight", "datatype": "Float"}],
        "primary_key": ["customer_id"],
    })


def _by_region(**keys: Any) -> SlayerDataset:
    return SlayerDataset.model_validate({"name": "by_region", "source_queries": [BY_REGION], **keys})


async def _saved(eng: SlayerQueryEngine, dataset: SlayerDataset) -> SlayerDataset:
    await eng.save_dataset(_customers())
    return await eng.save_dataset(dataset)


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize(("keys", "label", "members"), [
    ({"primary_key": ["n"]}, "primary_key", ["n"]),
    ({"unique_keys": [["region"], ["region", "n"]]}, "unique_keys[1]", ["region", "n"]),
], ids=["primary", "unique"])
async def test_a_key_the_backing_query_does_not_determine_is_refused(
    backend: str, keys: dict[str, Any], label: str, members: list[str],
) -> None:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables(CLEAN)),
                                  datasets=[]) as (eng, _):
        declared = _by_region(**keys)
        with pytest.raises(Exception) as caught:  # noqa: PT011 — asserted typed below
            await _saved(eng, declared)
        stored = await eng.storage.get_dataset("by_region")
    [error] = [e for e in errors_in(caught.value) if isinstance(e, DatasetKeyError)]
    assert (error.key, error.members) == (label, members)
    assert stored is None


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("keys", [{}, {"primary_key": ["region"]}, {"unique_keys": [["region"]]}],
                         ids=["none", "primary", "unique"])
async def test_a_key_the_backing_query_determines_is_kept(backend: str, keys: dict[str, Any]) -> None:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables(CLEAN)),
                                  datasets=[]) as (eng, _):
        saved = await _saved(eng, _by_region(**keys))
        loaded = await eng.storage.get_dataset("by_region")
        assert loaded is not None
        resaved = await eng.save_dataset(loaded.model_copy(update={"fields": []}))  # as an edit re-saves it
    assert saved.key_sets == resaved.key_sets == [["region"]]


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("sync", [False, True], ids=["async", "sync"])
async def test_create_from_query_takes_further_attributes(backend: str, sync: bool) -> None:
    attributes = {"primary_key": ["region"], "ai_context": "per region", "meta": {"owner": "ops"}}
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables(CLEAN)),
                                  datasets=[]) as (eng, _):
        await eng.save_dataset(_customers())
        if sync:
            eng.create_dataset_from_query_sync(query=BY_REGION, name="by_region", attributes=attributes)
        else:
            await eng.create_dataset_from_query(query=BY_REGION, name="by_region", attributes=attributes)
        stored = await eng.storage.get_dataset("by_region")
    assert stored is not None
    assert (stored.key_sets, stored.ai_context, stored.meta) == ([["region"]], "per region", {"owner": "ops"})


def test_a_key_error_pickles_with_its_suggestion_and_reads_an_older_pickle() -> None:
    error = DatasetKeyError(dataset="d", key="primary_key", members=["n"], reason="r", suggestion="s")
    copied = pickle.loads(pickle.dumps(error))
    older = _rebuild_dataset_key_error("d", "primary_key", ["n"], "r")
    assert (copied.suggestion, str(copied)) == ("s", str(error))
    assert older.suggestion == DatasetKeyError(dataset="d", key="primary_key", members=["n"], reason="r").suggestion
