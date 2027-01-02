"""Law: population inference reads a stage-backed dataset as the dataset binding reads it.

Spec: queries/multi-stage › A stage is read as the dataset its schema defines; queries/population › Inference fails
closed; queries/composite-datasets › A read through a composite is an ordinary query. Engine P5.
"""

from __future__ import annotations

import contextlib
from typing import Any

import pytest

import slayer.engine.plan as plan_module
import slayer.engine.population.inference as inference_module
from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.errors import PopulationInferenceError
from slayer.core.models import DatasetField, SlayerDataset, is_key_set_unique
from slayer.core.ossie_steps import ossie_step_directions
from slayer.core.query import SetQuery, SlayerQuery
from slayer.engine.stage_ordering import USER_STAGE_PREFIX
from tests._slayer_sql_harvest import harvesting_now
from tests._dev2219_fixtures import DS, ext, m, orders, q, rel, relationship_to, shop, with_datasets
from tests._raw_row_keys_fixtures import keys_engine

RAW: dict[str, Any] = {"distinct_dimension_values": False}
REVENUE = m("sum(orders.amount)", "revenue")


class _Case:
    """Stages (the last one, ``target``, is read), stored datasets, composites as definitions (validated when the case
    runs), and the read column holding a customer id."""

    def __init__(self, *, target: str, stages: list[Any] | None = None, stored: list[SlayerDataset] | None = None,
                 key: str = "customer_id", datasets: list[SlayerDataset] | None = None,
                 composites: list[dict[str, Any]] | None = None) -> None:
        self.target, self.stages, self.stored, self.key = target, stages or [], stored or [], key
        self.datasets, self.composites = datasets, composites or []


def _stage(name: str | None = "s", **kw: Any) -> SlayerQuery:
    kw.setdefault("metrics", [REVENUE])
    return q(name=name, population="orders", **kw)


def _stored(name: str, *stages: SlayerQuery) -> SlayerDataset:
    return SlayerDataset(name=name, data_source=DS, source_queries=list(stages))


def _composite(**row_definition: Any) -> dict[str, Any]:
    """Composite ``pc`` over ``orders`` and ``events``, each binding ``customer_id``, unless ``row_definition`` lists
    members of its own."""
    members = [{"dataset": "orders", "on": {"customer_id": "customer_id"}},
               {"dataset": "events", "on": {"customer_id": "customer_id"}}]
    return {"name": "pc", "data_source": DS, "composite": {"members": members, **row_definition}}


def _renamed_orders() -> SlayerDataset:
    """``orders`` with ``cid`` renaming ``customer_id``, its edge to ``customers`` on ``cid``."""
    base = orders()
    return base.model_copy(update={
        "fields": [*base.fields, DatasetField(name="cid", expression="customer_id", datatype=DataType.INTEGER)],
        "relationships": [rel("customers", [("cid", "id")], join_type=JoinType.LEFT,
                              cardinality=RelationshipCardinality.MANY_TO_ONE)]})


CASES: dict[str, _Case] = {
    "single_column_grain": _Case(target="s", stages=[_stage(dimensions=["orders.customer_id"])]),
    "composite_grain": _Case(target="s", stages=[_stage(dimensions=["orders.customer_id", "orders.status"])]),
    "grain_with_a_time_dimension": _Case(target="s", stages=[_stage(
        dimensions=["orders.customer_id"], time_dimensions=[{"field": "orders.ordered_at", "granularity": "month"}])]),
    "two_time_dimensions_on_one_source": _Case(target="s", stages=[_stage(
        dimensions=["orders.customer_id"], time_dimensions=[{"field": "orders.ordered_at", "granularity": "month"},
                                                            {"field": "orders.ordered_at", "granularity": "year"}])]),
    "aliased_dimension": _Case(target="s", key="cid", stages=[_stage(
        dimensions=[{"field": "orders.customer_id", "alias": "cid"}])]),
    "raw_row_stage": _Case(target="s", stages=[_stage(
        dimensions=["orders.customer_id", "orders.amount"], metrics=[], **RAW)]),
    "raw_row_stage_showing_a_key": _Case(target="s", stages=[_stage(
        dimensions=["orders.id", "orders.customer_id"], metrics=[], **RAW)]),
    "stored_query_backed_raw_row_stage": _Case(target="pc", stored=[_stored("pc", _stage(
        None, dimensions=["orders.id", "orders.customer_id"], metrics=[], **RAW))]),
    "stage_over_a_stage": _Case(target="b", stages=[
        _stage("a", dimensions=["orders.customer_id"]),
        q(name="b", population="a", dimensions=["a.customer_id"], metrics=[m("sum(a.revenue)", "rev_b")])]),
    "root_field_spelled_in_another_case": _Case(target="s", stages=[_stage(dimensions=["orders.CUSTOMER_ID"])]),
    "stage_over_a_stage_spelled_in_another_case": _Case(target="b", stages=[
        _stage("a", dimensions=["orders.customer_id"]),
        q(name="b", population="a", dimensions=["a.CUSTOMER_ID"], metrics=[m("sum(a.revenue)", "rev_b")])]),
    "stage_over_an_alias_spelled_in_another_case": _Case(target="b", key="cid", stages=[
        _stage("a", dimensions=[{"field": "orders.customer_id", "alias": "cid"}]),
        q(name="b", population="a", dimensions=["a.CID"], metrics=[m("sum(a.revenue)", "rev_b")])]),
    "set_query": _Case(target="u", stages=[
        _stage("s1", dimensions=["orders.customer_id"], metrics=[]),
        _stage("s2", dimensions=["orders.customer_id"], metrics=[], filters=["orders.amount > 10"]),
        SetQuery.model_validate({"name": "u", "operation": "union", "inputs": ["s1", "s2"]})]),
    "renamed_pass_through_key": _Case(target="s", key="cid", datasets=with_datasets(_renamed_orders()),
                                      stages=[_stage(dimensions=["orders.cid"])]),
    "stored_query_backed_stage_extending_its_root": _Case(target="pc", key="region_id", stored=[_stored("pc", _stage(
        None, dimensions=["orders.region_id"], extensions=[ext("orders", relationship_to(
            "regions", [("region_id", "id")], cardinality="many_to_one"))]))]),
    "stage_extending_its_root": _Case(target="s", key="region_id", stages=[_stage(
        dimensions=["orders.region_id"], extensions=[ext("orders", relationship_to(
            "regions", [("region_id", "id")], cardinality="many_to_one"))])]),
    "stage_over_a_stage_extending_its_root": _Case(target="b", key="region_id", stages=[
        _stage("a", dimensions=["orders.region_id"]),
        q(name="b", population="a", dimensions=["a.region_id"], metrics=[m("sum(a.revenue)", "rev_b")],
          extensions=[ext("orders", relationship_to("regions", [("region_id", "id")], cardinality="many_to_one"))])]),
    "stage_over_a_stage_extending_it": _Case(target="b", key="region_id", stages=[
        _stage("a", dimensions=["orders.region_id"]),
        q(name="b", population="a", dimensions=["a.region_id"], metrics=[m("sum(a.revenue)", "rev_b")],
          extensions=[ext("a", relationship_to("regions", [("region_id", "id")], cardinality="many_to_one"))])]),
    "stage_over_an_inferred_pin": _Case(target="b", stages=[
        _stage("a", dimensions=["orders.customer_id"]),
        q(name="b", population="a", population_inferred=True, dimensions=["a.customer_id"],
          metrics=[m("sum(a.revenue)", "rev_b")])]),
    "stored_query_backed_inferred_pin": _Case(target="pc", stored=[_stored(
        "pc", _stage("a", dimensions=["orders.customer_id"]),
        q(population="a", population_inferred=True, dimensions=["a.customer_id"],
          metrics=[m("sum(a.revenue)", "rev_pc")]))]),
    "stored_query_backed_one_stage": _Case(target="pc", stored=[
        _stored("pc", _stage(None, dimensions=["orders.customer_id"]))]),
    "stored_query_backed_multi_stage": _Case(target="pc", stored=[_stored(
        "pc", _stage("a", dimensions=["orders.customer_id"]),
        q(population="a", dimensions=["a.customer_id"], metrics=[m("sum(a.revenue)", "rev_pc")]))]),
    "key_composite": _Case(target="pc", composites=[_composite(key=["customer_id"])]),
    "shared_composite": _Case(target="pc", composites=[_composite(shared=[{"name": "customer_id"}])]),
    "base_composite": _Case(target="pc", composites=[_composite(
        base={"dataset": "orders", "flatten": True},
        members=[{"dataset": "customers", "on": {"customer_id": "id"}}])]),
}


def _facts(dataset: SlayerDataset) -> tuple:
    """What a key or step reader sees of ``dataset``."""
    relationships = sorted(
        (r.to, tuple(map(tuple, r.column_pairs)), r.cardinality, r.name, r.inherited_from)
        for r in dataset.relationships)
    return (sorted(dataset.key_sets), sorted(dataset.constructed_keys), dataset.singleton,
            relationships)


class _Readings:
    """The views inference and binding build, captured per run."""

    def __init__(self) -> None:
        self.inference: list[dict[str, SlayerDataset]] = []
        self.binding: list[tuple[SlayerDataset | None, dict[str, SlayerDataset]]] = []

    async def read(self, engine: Any, stages: list[Any], *, target: str, dimensions: list[str],
                   extensions: list[dict]) -> list[tuple[SlayerDataset, dict[str, SlayerDataset]]]:
        """``target`` as the consumer naming it binds it, and as the root-less consumer's inference reads it; a
        composite's reading is the population its rewrite binds, under whatever name."""
        self.binding.clear()
        await engine.execute([*stages, q(population=target, dimensions=dimensions, extensions=extensions, **RAW)])
        population, consumer = self.binding[-1]
        names = {target, f"{USER_STAGE_PREFIX}{target}", *([population.name] if population is not None else [])}
        bound = [(d, consumer) for n, d in consumer.items() if n in names]
        assert len(bound) == 1, f"the consumer binds {len(bound)} readings of {target}"
        self.inference.clear()
        with contextlib.suppress(PopulationInferenceError):
            await engine.execute([*stages, q(dimensions=dimensions, extensions=extensions, **RAW)])
        inferred = [(d, view) for view in self.inference for n, d in view.items() if n in names]
        assert len(inferred) == 1, f"{len(inferred)} inference readings of {target}"
        return [inferred[0], bound[0]]


@pytest.fixture
def readings(monkeypatch: pytest.MonkeyPatch) -> _Readings:
    out = _Readings()
    view, apply = inference_module._extended_view, plan_module.apply_query_extensions

    def spy_view(query: SlayerQuery, **kw: Any) -> dict[str, SlayerDataset]:
        found = view(query, **kw)
        if not harvesting_now():
            out.inference.append(dict(found))
        return found

    def spy_apply(*, query: SlayerQuery, bundle: Any) -> Any:
        found = apply(query=query, bundle=bundle)
        datasets = [*([found.population] if found.population is not None else []), *found.referenced_datasets]
        if not harvesting_now():
            out.binding.append((found.population, {d.name: d for d in datasets}))
        return found

    monkeypatch.setattr(inference_module, "_extended_view", spy_view)
    monkeypatch.setattr(plan_module, "apply_query_extensions", spy_apply)
    return out


@pytest.mark.parametrize("extended", [False, True], ids=["inherited_only", "with_an_extension"])
@pytest.mark.parametrize("case", list(CASES.values()), ids=list(CASES))
async def test_inference_reads_a_stage_backed_dataset_as_binding_does(
        readings: _Readings, case: _Case, extended: bool) -> None:
    extensions = [ext(case.target, relationship_to("customers", [(case.key, "id")]))] if extended else []
    async with shop("sqlite", case.datasets) as engine:
        for dataset in [*case.stored, *(SlayerDataset.model_validate(d) for d in case.composites)]:
            await engine.save_dataset(dataset)
        (inferred, _), (bound, _) = await readings.read(
            engine, case.stages, target=case.target, dimensions=[f"{case.target}.{case.key}"],
            extensions=extensions)
    assert _facts(inferred) == _facts(bound)


async def _both_readings(readings: _Readings, stage: SlayerQuery, *, extensions: list[dict]) -> list[tuple]:
    async with shop("sqlite") as engine:
        return await readings.read(engine, [stage], target="s", dimensions=["s.customer_id", "customers.region"],
                                   extensions=extensions)


async def test_an_extension_edge_without_cardinality_on_the_grain_steps_both_ways(readings: _Readings) -> None:
    """Spec scenario: An extension edge without cardinality on a stage's grain steps both ways."""
    extensions = [ext("s", relationship_to("customers", [("customer_id", "id")]))]
    for stage, view in await _both_readings(readings, _stage(dimensions=["orders.customer_id"]), extensions=extensions):
        edge = next(r for r in stage.relationships if r.to == "customers" and r.inherited_from is None)
        assert edge.cardinality is None
        directions = ossie_step_directions(
            declaring=stage.name, to="customers", cardinality=edge.cardinality,
            declaring_keys=[a for a, _ in edge.column_pairs], to_keys=[b for _, b in edge.column_pairs],
            keyed=lambda name, keys: is_key_set_unique(key_fields=list(keys), unique_key_sets=view[name].key_sets))
        assert set(directions) == {(stage.name, "customers"), ("customers", stage.name)}


async def test_a_grain_with_a_time_dimension_is_a_key_set(readings: _Readings) -> None:
    """Spec scenario: A grain with a time dimension is a key set."""
    stage = _stage(dimensions=["orders.customer_id"], time_dimensions=[{"field": "orders.ordered_at", "granularity": "month"}])
    for dataset, _ in await _both_readings(readings, stage, extensions=[]):
        keys = dataset.key_sets
        assert [sorted(k) for k in keys] == [["customer_id", "ordered_at"]]
        assert not is_key_set_unique(key_fields=["customer_id"], unique_key_sets=keys)
        assert not is_key_set_unique(key_fields=["ordered_at"], unique_key_sets=keys)


@pytest.mark.parametrize("stored", [False, True], ids=["stage", "stored_final_stage"])
async def test_a_raw_row_stages_derived_key_is_read_by_every_reader(readings: _Readings, stored: bool) -> None:
    """Spec scenario: A raw-row stage's derived key is read by every reader."""
    stage = q(name=None if stored else "s", population="customers", dimensions=["customers.id", "customers.tier"],
              **RAW)
    target = "pc" if stored else "s"
    async with shop("sqlite") as engine:
        if stored:
            await engine.save_dataset(_stored("pc", stage))
        found = await readings.read(engine, [] if stored else [stage], target=target, dimensions=[f"{target}.id"],
                                    extensions=[])
    for dataset, _ in found:
        assert (dataset.primary_key, dataset.unique_keys) == ([], [["id"]])


_EVENTS = {"population": "events", "dimensions": ["events.ts", "events.kind"], **RAW}


@pytest.mark.parametrize(("stages", "keyed"), [
    ([q(name="s", **_EVENTS, time_zone="Europe/Oslo")], False),
    ([q(name="s", **_EVENTS, time_zone="UTC")], True),
    ([q(name="s", **_EVENTS)], True),
    ([q(name="e", **_EVENTS, time_zone="UTC"),
      q(name="s", population="e", dimensions=["e.ts", "e.kind"], time_zone="Europe/Oslo", **RAW)], False),
], ids=["converted", "in_its_own_zone", "no_zone", "converted_by_a_later_stage"])
async def test_a_timestamp_keys_zone_is_read_alike_by_every_reader(
        readings: _Readings, stages: list[SlayerQuery], keyed: bool) -> None:
    """Spec scenario: A raw-row stage's derived key is read by every reader — under the zone a stage reads in."""
    async with keys_engine("sqlite") as engine:
        found = await readings.read(engine, stages, target="s", dimensions=["s.kind"], extensions=[])
    assert [d.key_sets for d, _ in found] == [[["ts"]] if keyed else []] * 2
