"""A dataset named as a ``partition_by=`` key stands for its primary-key fields.

Spec: queries/partitioned-aggregates › A dataset as a partition key is its row identity.
Seed: ``tests/_query_namespace_fixtures.py``.
"""

from __future__ import annotations

import warnings
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import QueryTypeError
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2420_fixtures import assert_same_outcome, by_key, outcome
from tests._module_engines import MODULE_LOOP, checked
from tests._query_namespace_fixtures import BACKENDS, error, rule_warnings, tpch_engine

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
RULE = "DATASET_PARTITION_KEY"


@SHARED
async def seed(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(tpch_engine(request.param)) as engine:
        yield engine


def by_part(key: str) -> dict[str, Any]:
    return {"population": "partsupp", "dimensions": ["part.manufacturer"],
            "metrics": [f"avg(min(partsupp.supply_cost, partition_by={key}))"]}


def through_path(key: str) -> dict[str, Any]:
    return {"population": "lineitem", "dimensions": ["lineitem.ship_mode"],
            "metrics": [f"avg(max(lineitem.quantity, partition_by={key}))"]}


def composite(key: str) -> dict[str, Any]:
    return {"population": "lineitem", "dimensions": ["lineitem.ship_mode"],
            "metrics": [f"avg(count(lineitem.*, partition_by={key}))"]}


def ranked(key: str) -> dict[str, Any]:
    return {"population": "lineitem", "dimensions": ["lineitem.part.part_key", "lineitem.ship_mode"],
            "metrics": [f"rank(sum(lineitem.quantity), partition_by={key}, direction='desc')"]}


async def execute(engine: SlayerQueryEngine, query: dict[str, Any]) -> Any:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return await engine.execute(SlayerQuery.model_validate(query))


@MODULE_LOOP
class TestDatasetKeys:
    @pytest.mark.parametrize(("template", "star", "fields"), [
        (by_part, "part.*", "partsupp.part_key"),
        (through_path, "lineitem.part.*", "lineitem.part.part_key"),
        (composite, "lineitem.partsupp.*", "[lineitem.partsupp.part_key, lineitem.partsupp.supp_key]"),
        (ranked, "lineitem.part.*", "lineitem.part.part_key"),
    ], ids=["primary_key", "through_a_path", "composite_primary_key", "rank_family_transform"])
    async def test_a_dataset_key_equals_its_primary_key_fields(self, seed: SlayerQueryEngine, template: Any,
                                                               star: str, fields: str) -> None:
        dataset_key = await outcome(seed, template(star))
        assert dataset_key.error is None, dataset_key
        assert_same_outcome(dataset_key, await outcome(seed, template(fields)), same_keys=False, same_sql=False)

    async def test_a_dataset_key_partitions_by_part(self, seed: SlayerQueryEngine) -> None:
        o = await outcome(seed, by_part("part.*"))
        assert by_key(o, "part.manufacturer") == {("M1",): (4.0,), ("M2",): (8.0,)}

    @pytest.mark.parametrize(("template", "written", "star"), [
        (by_part, "part", "part.*"),
        (through_path, "lineitem.part", "lineitem.part.*"),
    ], ids=["dataset", "path"])
    async def test_a_bare_dataset_key_is_read_as_its_star_form(self, seed: SlayerQueryEngine, template: Any,
                                                               written: str, star: str) -> None:
        resp = await execute(seed, template(written))
        twin = await execute(seed, template(star))
        assert resp.data == twin.data
        assert [(w.original, w.normalized) for w in rule_warnings(resp, RULE)] == [(written, star)]
        assert not rule_warnings(twin, RULE)

    async def test_a_sibling_reads_the_key_of_a_bare_dataset_key_metric(self, seed: SlayerQueryEngine) -> None:
        key = (await execute(seed, by_part("part.*"))).columns[-1]
        query = by_part("part")
        query["metrics"] = [*query["metrics"], {"metric": f"{key} * 2", "alias": "twice"}]
        resp = await execute(seed, query)
        assert resp.columns[-2] == key
        assert all(r["twice"] == 2 * r[key] for r in resp.data)


@MODULE_LOOP
class TestKeylessDataset:
    @pytest.mark.parametrize("key", ["orders.notes.*", "orders.notes"])
    async def test_a_keyless_dataset_is_refused_as_a_key(self, seed: SlayerQueryEngine, key: str) -> None:
        refusal = error("PartitionKeyWithoutPrimaryKeyError")
        assert issubclass(refusal, QueryTypeError)
        with pytest.raises(refusal) as err:
            await execute(seed, {"population": "orders",
                                 "metrics": [f"sum(orders.amount, partition_by={key})"]})
        message = str(err.value)
        assert "notes" in message
        assert "primary_key" in message

    async def test_a_keyless_association_is_unchanged(self, seed: SlayerQueryEngine) -> None:
        o = await outcome(seed, {"population": "orders", "dimensions": ["orders.status"],
                                 "metrics": ["count(orders.notes.*)"]})
        assert by_key(o, "orders.status") == {("new",): (1,), ("ok",): (3,)}
