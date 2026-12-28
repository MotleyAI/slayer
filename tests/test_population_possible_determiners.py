"""Population inference probes only the possible determiners; the chosen population, ties and refusals are unchanged
(spec: queries/population › Dimension-determined default)."""

from __future__ import annotations

import itertools
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import PopulationErrorReason, SlayerError
from slayer.core.keys import display_token
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.relationship_walker import canonical_token, neighbors, relationship_graph_memo, with_list_children
from slayer.core.time_spine import names_spine, spine_dataset
from slayer.engine import plan, query_engine
from slayer.engine.compile import row_supply
from slayer.engine.joined import JoinedPopulation
from slayer.engine.population import inference
from slayer.engine.population.inference import evaluate_candidates, items_anchor, possible_determiners

from tests import _dev1866_fixtures as chains
from tests import test_closest_dimension_anchor as closest
from tests._dev1737_fixtures import seed_backend
from tests._dev2212_fixtures import customers_dataset, orders_dataset, q, seed_datasets, seed_engine, to_customers
from tests._dev2501_fixtures import joined
from tests._engine_helpers import seeded_exec_engine
from tests._linkage_seed import DS as LINKAGE_DS
from tests._linkage_seed import OID, SID, linkage_engine
from tests._linkage_seed import datasets as linkage_datasets
from tests._slayer_sql_unnest_fixtures import unnest_datasets, unnest_engine

MANY_TO_ONE = RelationshipCardinality.MANY_TO_ONE

#: An anchor computation as ``items_anchor`` received it: items, datasets, stages, raw rows.
AnchorCall = tuple[list[str], dict[str, SlayerDataset], frozenset[str], bool]


def _s(name: str) -> DatasetField:
    return DatasetField(name=name, datatype=DataType.STRING)


def _ds(name: str, *fields: str, rels: tuple[DatasetRelationship, ...] = (), keyed: bool = True) -> SlayerDataset:
    return SlayerDataset(name=name, source=name, data_source="test", primary_key=["id"] if keyed else [],
                         fields=[_s("id"), *(_s(f) for f in fields)], relationships=list(rels))


def _to(target: str, column: str, *, cardinality: RelationshipCardinality | None = MANY_TO_ONE) -> DatasetRelationship:
    return DatasetRelationship(to=target, from_columns=[column], to_columns=["id"], cardinality=cardinality)


def _by_name(datasets: list[SlayerDataset]) -> dict[str, SlayerDataset]:
    return {d.name: d for d in datasets}


# --------------------------------------------------------------------------- #
# Star catalogs
# --------------------------------------------------------------------------- #
#: ``fact0``/``fact1`` join ``dim3`` and ``dim4``, ``fact2`` joins ``dim3``; padding facts join other dimensions only.
_LINKED = [(3, 4, 0), (3, 4, 1), (3, 0, 2)]
_PADDING = [(0, 1, 2), (1, 2, 5), (2, 5, 0), (5, 0, 1)]


def star(size: int) -> dict[str, SlayerDataset]:
    """Six dimensions and ``size - 6`` facts of three dimensions each, one connected component."""
    dims = [_ds(f"dim{i}", "name") for i in range(6)]
    joins = [*_LINKED, *(_PADDING[i % len(_PADDING)] for i in range(size - len(dims) - len(_LINKED)))]
    facts = [_ds(f"fact{i}", *(f"dim{d}_id" for d in ds), "amount", rels=tuple(_to(f"dim{d}", f"dim{d}_id") for d in ds))
             for i, ds in enumerate(joins)]
    return _by_name([*dims, *facts])


@pytest.fixture
def probed(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """The ``candidates`` of every ``evaluate_candidates`` call."""
    calls: list[list[str]] = []
    original = inference.evaluate_candidates

    def spy(*, candidates: list[str], **kw: Any) -> Any:
        calls.append(list(candidates))
        return original(candidates=candidates, **kw)

    monkeypatch.setattr(inference, "evaluate_candidates", spy)
    return calls


@pytest.mark.parametrize("size", [12, 30])
def test_one_dimension_probes_only_its_possible_determiners(probed: list[list[str]], size: int) -> None:
    found = items_anchor(["dim3.name"], datasets_by_name=star(size))
    assert found.datasets == ("dim3",)
    assert probed == [["dim3", "fact0", "fact1", "fact2"]]


@pytest.mark.parametrize("size", [12, 30])
def test_two_dimensions_probe_only_the_datasets_reaching_both(probed: list[list[str]], size: int) -> None:
    found = items_anchor(["dim3.name", "dim4.name"], datasets_by_name=star(size))
    assert found.error is not None
    assert (found.error.reason, found.error.candidates) == (PopulationErrorReason.TIE, ["fact0", "fact1"])
    assert probed == [["fact0", "fact1"]]


# --------------------------------------------------------------------------- #
# A linkage is tried before any full probe
# --------------------------------------------------------------------------- #
def test_a_linkage_probes_no_dataset_on_a_padded_catalog(probed: list[list[str]]) -> None:
    pads = [_ds(f"pad{i}", "order_id", rels=(_to("orders", "order_id"),)) for i in range(4)]
    found = items_anchor([OID, SID], datasets_by_name=_by_name([*linkage_datasets(), *pads]))
    assert found.error is None
    assert [linkage.datasets for linkage in found.linkages] == [("items", "orders", "products", "supplies")]
    assert [c for c in probed if c] == []


# --------------------------------------------------------------------------- #
# Refusals are built from the full component
# --------------------------------------------------------------------------- #
#: ``shipment`` has two unnamed edges to ``depot``; ``crate`` reaches ``shipment`` by an unproven hop into no key.
BLOCKED = [
    _ds("depot", "name"),
    _ds("shipment", "origin_id", "dest_id", keyed=False,
        rels=(_to("depot", "origin_id"), _to("depot", "dest_id"))),
    _ds("crate", "shipment_id", "label", rels=(_to("shipment", "shipment_id", cardinality=None),)),
]
#: ``carrier`` reaches ``shipment`` to-many, then the ambiguous ``depot`` hop.
AMBIGUOUS_ROUTE = [
    _ds("depot", "name"), _ds("carrier", "name"),
    _ds("shipment", "origin_id", "dest_id", "carrier_id",
        rels=(_to("depot", "origin_id"), _to("depot", "dest_id"), _to("carrier", "carrier_id"))),
]
_UNADDRESSABLE = ("depot↔shipment is joined by edges no path token addresses (id=origin_id; id=dest_id); name the "
                  "edges to make them addressable")
BLOCKED_REFUSAL = (
    "PopulationInferenceError: No single dataset determines every queried dimension along provably to-one "
    "relationship paths; name a `population` explicitly.\n"
    f"  scope: {_UNADDRESSABLE}\n"
    "  candidates: ['crate', 'depot', 'shipment']"
)
AMBIGUOUS_ROUTE_REFUSAL = (
    "PopulationInferenceError: A queried dimension's relationship path is ambiguous from every otherwise viable "
    "population; name a `population` explicitly.\n"
    "  scope: from candidate 'carrier', the relationship path to 'shipment.depot.name' is ambiguous; spell the path: "
    f"'carrier.shipment.depot.name'; {_UNADDRESSABLE}\n"
    "  candidates: ['carrier', 'shipment']"
)


def test_a_no_viable_refusal_names_every_blocking_pair_and_the_whole_component() -> None:
    found = items_anchor(["depot.name", "crate.label"], datasets_by_name=_by_name(BLOCKED), raw_rows=True)
    assert found.error is not None
    assert found.error.reason is PopulationErrorReason.NO_VIABLE_CANDIDATE
    assert found.error.candidates == ["crate", "depot", "shipment"]
    assert str(found.error) == BLOCKED_REFUSAL


def test_an_ambiguous_explicit_route_lists_a_candidate_reaching_its_anchor_to_many() -> None:
    found = items_anchor(["shipment.depot.name"], datasets_by_name=_by_name(AMBIGUOUS_ROUTE))
    assert found.error is not None
    assert found.error.reason is PopulationErrorReason.AMBIGUOUS_PATH
    assert found.error.candidates == ["carrier", "shipment"]
    assert str(found.error) == AMBIGUOUS_ROUTE_REFUSAL


# --------------------------------------------------------------------------- #
# Invariant: every viable or ambiguity-blocked candidate is a possible determiner
# --------------------------------------------------------------------------- #
def _assert_kept(items: list[str], *, datasets_by_name: dict[str, SlayerDataset], candidates: list[str]) -> None:
    for associate in (True, False):
        kept = possible_determiners(items=items, candidates=candidates, datasets_by_name=datasets_by_name,
                                    associate=associate)
        assert kept == [c for c in candidates if c in kept], (items, associate)
        verdicts = evaluate_candidates(items=items, candidates=candidates, datasets_by_name=datasets_by_name,
                                       associate=associate)
        needed = [v.dataset_name for v in verdicts if v.viable or v.ambiguous_blocked]
        assert set(needed) <= set(kept), (items, associate, needed, kept)


def _assert_kept_for_sets(singles: list[str], *, paired: list[str], datasets_by_name: dict[str, SlayerDataset],
                          candidates: list[str]) -> None:
    """The invariant over ``paired`` together, each of ``singles`` alone, and every pair of ``paired``."""
    with relationship_graph_memo():
        for item_set in [paired, *([i] for i in singles), *(list(p) for p in itertools.combinations(paired, 2))]:
            _assert_kept(item_set, datasets_by_name=datasets_by_name, candidates=candidates)


class CatalogItems(BaseModel):
    """Every ``dataset.field`` and ``dataset.hop.field`` over each dataset's hops (``singles``), and those hops with
    one field per dataset (``paired``); spine items excepted."""

    singles: list[str]
    paired: list[str]


def _catalog_items(datasets_by_name: dict[str, SlayerDataset]) -> CatalogItems:
    universe = with_list_children(datasets_by_name)
    fields = [f"{n}.{f.name}" for n, d in datasets_by_name.items() for f in d.fields]
    one_each = [f"{n}.{d.fields[-1].name}" for n, d in datasets_by_name.items() if d.fields]
    routed = [f"{n}.{display_token(canonical_token(e))}.{universe[e.to].fields[-1].name}"
              for n, d in datasets_by_name.items() for e in neighbors(dataset=d, datasets_by_name=universe)
              if e.to in universe and universe[e.to].fields]

    def kept(items: list[str]) -> list[str]:
        return [i for i in dict.fromkeys(items) if not names_spine(i)]

    return CatalogItems(singles=kept([*fields, *routed]), paired=kept([*one_each, *routed]))


CATALOGS: dict[str, list[SlayerDataset]] = {
    "chain": chains.chain_datasets(),
    "pair": chains.pair_datasets(),
    "fan": chains.fan_datasets(),
    "parallel edges": chains.ambig_datasets(),
    "unknown cardinality": chains.unknown_datasets(),
    "key coverage": chains.keycov_datasets(),
    "named relationship": chains.named_datasets(),
    "non-comparable": closest.REPRO_DATASETS,
    "association": closest.ASSOC_DATASETS,
    "extension tie": closest.EXT_DATASETS,
    "read around": closest.AROUND_DATASETS,
    "linkage": linkage_datasets(),
    "linkage variants": linkage_datasets(store=True, gift=True, main=True, ticket=True),
    "time spine": [*linkage_datasets(), spine_dataset(data_source=LINKAGE_DS)],
    "unproven hop": seed_datasets(customers=customers_dataset(keyed=False),
                                  orders=orders_dataset(relationship=to_customers(cardinality=None))),
    "list field": unnest_datasets(lists=True),
    "star": [d for n, d in star(9).items() if n in {"dim0", "dim3", "dim4", "fact0", "fact1", "fact2"}],
    "blocked": BLOCKED,
    "ambiguous route": AMBIGUOUS_ROUTE,
}


@pytest.mark.parametrize("catalog", CATALOGS)
def test_every_determiner_is_kept_on_fixture_catalogs(catalog: str) -> None:
    by_name = _by_name(CATALOGS[catalog])
    items = _catalog_items(by_name)
    _assert_kept_for_sets(items.singles, paired=items.paired, datasets_by_name=by_name, candidates=sorted(by_name))


@pytest.fixture
def anchored(monkeypatch: pytest.MonkeyPatch) -> list[AnchorCall]:
    """Every ``items_anchor`` call the engine makes."""
    calls: list[AnchorCall] = []
    original = inference.items_anchor

    def spy(items: list[str], *, datasets_by_name: dict[str, SlayerDataset], raw_rows: bool = False,
            stages: frozenset[str] = frozenset()) -> Any:
        calls.append((list(items), dict(datasets_by_name), frozenset(stages), raw_rows))
        return original(items, datasets_by_name=datasets_by_name, raw_rows=raw_rows, stages=stages)

    for module in (inference, query_engine, row_supply):
        monkeypatch.setattr(module, "items_anchor", spy)
    return calls


async def _attempt(run: Awaitable[Any]) -> None:
    try:
        await run
    except SlayerError:
        pass  # a refusal still records its anchor computation


async def _extension(_base: Path) -> None:
    async with seeded_exec_engine(dialect="sqlite", seed=lambda p: seed_backend("sqlite", p, closest.EXT_TABLES),
                                  datasets=closest.EXT_DATASETS) as (eng, _):
        await _attempt(eng.execute(q(extensions=[closest.VISIT_KIOSK], dimensions=closest.NAMES)))


_SPEND_STAGE = {"population": "orders", "dimensions": ["orders.customer_id"],
                "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}


async def _sibling_stage(_base: Path) -> None:
    async for eng in chains.make_chain_exec_engine("sqlite"):
        await _attempt(eng.execute(query=[{**_SPEND_STAGE, "name": "s1"},
                                          {"dimensions": ["s1.customer_id", "customers.region"]}], data_source=None))


async def _stored_stage(_base: Path) -> None:
    async for eng in chains.make_chain_exec_engine("sqlite"):
        await eng.storage.save_dataset(SlayerDataset(name="spend", data_source=chains.DS_CHAIN,
                                                     source_queries=[SlayerQuery.model_validate(_SPEND_STAGE)]))
        await _attempt(eng.execute(q(dimensions=["spend.customer_id", "customers.region"])))


_ORDERS_STEP = {"type": "cross", "unnest": "c.orders", "alias": "o"}
_TAGS_STEP = {"type": "cross", "unnest": "c.tags", "alias": "u", "column": "tag"}


async def _joined(base: Path) -> None:
    pytest.importorskip("duckdb")
    async with unnest_engine("duckdb", base) as eng:
        await _attempt(eng.execute(q(population=joined("customers", "c", _ORDERS_STEP), dimensions=["c.region"],
                                     metrics=["o.revenue"])))
        await _attempt(eng.execute(q(population=joined("customers", "c", _TAGS_STEP),
                                     dimensions=["u.tag", "c.region"], metrics=["count(*)"])))


async def _list_field(base: Path) -> None:
    pytest.importorskip("duckdb")
    async with unnest_engine("duckdb", base) as eng:
        await _attempt(eng.execute(q(dimensions=["customers.region", "orders.status"])))


async def _spine(_base: Path) -> None:
    month = {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}
    async with linkage_engine("sqlite") as eng:
        await _attempt(eng.execute(q(dimensions=[OID, "orders.ordered_at"], time_dimensions=[month])))
        await _attempt(eng.execute(q(dimensions=[OID, SID], time_dimensions=[month])))


async def _product(_base: Path) -> None:
    async with linkage_engine("sqlite", ticket=True) as eng:
        await _attempt(eng.execute(q(dimensions=[OID, SID, "tickets.priority"])))


async def _raw_rows(_base: Path) -> None:
    unproven = seed_datasets(customers=customers_dataset(keyed=False),
                             orders=orders_dataset(relationship=to_customers(cardinality=None)))
    async with seed_engine("sqlite", datasets=unproven) as eng:
        await _attempt(eng.execute(q(dimensions=["orders.status", "customers.region"],
                                     distinct_dimension_values=False)))


#: Each engine shape, and how a recorded call shows it was exercised.
SHAPES: dict[str, tuple[Callable[[Path], Awaitable[None]], Callable[[AnchorCall], bool]]] = {
    "query extension": (_extension, lambda c: c[0] == closest.NAMES
                        and any(j.to == "kiosks" for j in c[1]["visits"].relationships)),
    "sibling stage": (_sibling_stage, lambda c: "s1.customer_id" in c[0]
                      and any(d.explicit_spelling is not None for d in c[1].values())),
    "stored query-backed dataset": (_stored_stage, lambda c: "spend.customer_id" in c[0] and "spend" not in c[2]),
    "list field": (_list_field, lambda c: "customers.region" in c[0]
                   and any(d.list_fields() for d in c[1].values())),
    "time spine beside a dimension": (_spine, lambda c: OID in c[0]),
    "unconnected groups": (_product, lambda c: "tickets.priority" in c[0] and len(c[0]) > 1),
    "unknown hop under raw rows": (_raw_rows, lambda c: c[3] and c[0] == ["orders.status", "customers.region"]),
}


@pytest.mark.parametrize("shape", SHAPES)
async def test_every_determiner_is_kept_on_engine_shapes(anchored: list[AnchorCall], shape: str,
                                                         tmp_path: Path) -> None:
    run, exercised = SHAPES[shape]
    await run(tmp_path)
    assert any(exercised(call) for call in anchored)
    for items, by_name, stages, _raw in anchored:
        _assert_kept_for_sets(items, paired=items, datasets_by_name=by_name,
                              candidates=sorted(n for n in by_name if n not in stages))


async def test_every_determiner_is_kept_over_joined_hosts(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A joined host reads its aliases' items, which no other reader resolves."""
    hosts: list[JoinedPopulation] = []
    original = plan.joined_population

    def spy(**kw: Any) -> JoinedPopulation:
        hosts.append(original(**kw))
        return hosts[-1]

    monkeypatch.setattr(plan, "joined_population", spy)
    await _joined(tmp_path)
    assert hosts
    for found in hosts:
        host = found.dataset
        by_name = {**_by_name(unnest_datasets(lists=True)), host.name: host, **_by_name(found.aliases)}
        alias_items = [f"{j.name}.{f.name}" for j in host.relationships if j.name in host.joined_aliases
                       for f in by_name[j.to].fields]
        assert alias_items
        items = _catalog_items(by_name)
        _assert_kept_for_sets([*alias_items, *items.singles], paired=alias_items, datasets_by_name=by_name,
                              candidates=sorted(by_name))
