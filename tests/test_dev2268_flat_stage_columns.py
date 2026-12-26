"""A joined stage's flattened fields are read by their flat names; a dotted spelling is refused with the flat name."""

from __future__ import annotations

from typing import Any

import pytest

import slayer.core.scope as scope_module
from slayer.core.enums import DataType
from slayer.core.errors import (
    UnknownReferenceError,
    UnrelatedDatasetError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from tests._dev2102_fixtures import DIALECTS, DS, customers, ext, relationship_to, orders, q, rows, shop, with_datasets

_N = {"metric": "count(orders.*)", "alias": "n"}
_S = {"name": "s", "population": "orders", "dimensions": ["customers.name"], "metrics": [_N]}
_ISSUE_PAIRS = [["id", "n"]]
_REGION_PAIRS = [["region_id", "id"]]


def _joined(root: str, ref: str, *, stage: dict | None = None, pairs: list[list[str]] | None = None,
            leading: str = "id") -> list[SlayerQuery | dict]:
    """Stage ``s``, then a query rooted at ``root`` that joins ``s`` and selects ``ref``."""
    return [q(**(stage or _S)), q(population=root, dimensions=[f"{root}.{leading}", ref],
                                  extensions=[ext(root, relationships=[relationship_to("s", pairs or _ISSUE_PAIRS)])])]


async def _refused(payload: Any, *, datasets: list[SlayerDataset] | None = None,
                   exc: type[Exception] = UnknownReferenceError) -> Any:
    async with shop("sqlite", datasets) as engine:
        with pytest.raises(exc) as ei:
            await engine.execute(payload)
    return ei.value


def _hint(err: Exception) -> str:
    return (getattr(err, "suggestion", None) or "") + (getattr(err, "suggested_path", None) or "")


# --------------------------------------------------------------------------- #
# The flat spelling executes.
# --------------------------------------------------------------------------- #
_KEYED = {**_S, "dimensions": ["orders.customer_id", "customers.name"]}
_BY_REGION = {**_S, "dimensions": ["customers.region_id", "customers.name"]}
_BY_CUSTOMER = [(11, "Ann"), (12, "Bob"), (13, "Eve"), (14, "Bob")]
_CUSTOMER_PAIRS = [["id", "customer_id"]]


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize(("payload", "keys", "expected"), [
    pytest.param(_joined("addresses", "s.customers__name", stage=_KEYED, pairs=[["customer_id", "customer_id"]]),
                 ("addresses.id", "s.customers__name"), _BY_CUSTOMER, id="stored-addresses"),
    pytest.param(_joined("regions", "s.customers__name", stage=_BY_REGION, pairs=[["id", "customers__region_id"]]),
                 ("regions.id", "s.customers__name"), [(1, "Ann"), (2, "Bob"), (3, "Eve")],
                 id="stored-regions"),
    pytest.param(_joined("customers", "s.customers__name", stage=_KEYED, pairs=_CUSTOMER_PAIRS),
                 ("customers.id", "s.customers__name"),
                 [(1, "Ann"), (2, "Bob"), (3, "Cid"), (4, "Dee"), (5, "Eve")], id="stored-customers"),
    pytest.param([q(name="s", population="orders", dimensions=["orders.customer_id"]),
                  q(population="addresses", dimensions=["addresses.id", "s.customers.name"], extensions=[
                      ext("addresses", relationships=[relationship_to("s", [["customer_id", "customer_id"]])]),
                      ext("s", relationships=[relationship_to("customers", [["customer_id", "id"]])])])],
                 ("addresses.id", "s.customers.name"), _BY_CUSTOMER, id="genuine-join-through-a-stage"),
])
async def test_a_joined_stage_column_executes(dialect: str, payload: list[SlayerQuery | dict], keys: tuple[str, str],
                                              expected: list[tuple]) -> None:
    async with shop(dialect) as engine:
        resp = await engine.execute(payload)
    assert rows(resp, *keys) == expected


# --------------------------------------------------------------------------- #
# The dotted spelling is refused with the flat name.
# --------------------------------------------------------------------------- #
async def test_a_stored_roots_dotted_spelling_suggests_the_flat_column() -> None:
    err = await _refused(_joined("addresses", "s.customers.name"))
    assert "'s'" in err.scope_summary
    assert "customers__name" in err.scope_summary
    assert "s.customers__name" in err.suggestion
    assert "__slayer_" not in str(err)


async def test_a_routable_target_does_not_override_the_flat_column() -> None:
    models = with_datasets(customers(DatasetRelationship(to="regions", from_columns=[p[0] for p in _REGION_PAIRS], to_columns=[p[1] for p in _REGION_PAIRS])))
    err = await _refused(_joined("regions", "s.customers.name"), datasets=models)
    assert "s.customers__name" in err.suggestion
    assert "'customers.name'" not in str(err)


async def test_a_hop_back_to_the_root_runs_as_written() -> None:
    async with shop("sqlite") as engine:
        resp = await engine.execute(_joined("customers", "s.customers.name", stage=_KEYED, pairs=_CUSTOMER_PAIRS))
    assert rows(resp, "customers.id", "s.customers.name") == [(1, "Ann"), (2, "Bob"), (3, "Cid"), (4, "Dee"),
                                                             (5, "Eve")]
    assert [w.spelling for w in resp.warnings if w.kind == "returning_reference"] == ["customers.name"]


def _authored(name: str, flat: str, *relationships: DatasetRelationship) -> SlayerDataset:
    return SlayerDataset(name=name, data_source=DS, source="customers", relationships=list(relationships), fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name=flat, expression="name", datatype=DataType.STRING)], primary_key=['id'])


def _root_joining(target: str, ref: str) -> SlayerQuery:
    return q(population="addresses", dimensions=["addresses.id", ref],
             extensions=[ext("addresses", relationships=[relationship_to(target, [["customer_id", "id"]])])])


async def test_the_longest_flat_name_wins() -> None:
    m1 = _authored("m1", "a__b__c", DatasetRelationship(to="m2", name="a", from_columns=["id"], to_columns=["id"]))
    err = await _refused(_root_joining("m1", "m1.a.b.c"), datasets=with_datasets(m1, _authored("m2", "b__c")))
    assert "'m1'" in err.scope_summary
    assert "m1.a__b__c" in err.suggestion
    assert "m1.a.b__c" not in err.suggestion


async def test_an_authored_models_literal_flat_column_is_suggested() -> None:
    err = await _refused(_root_joining("m", "m.a.b"), datasets=with_datasets(_authored("m", "a__b")))
    assert "'m'" in err.scope_summary
    assert "m.a__b" in err.suggestion


async def test_a_flat_column_wins_over_an_opaque_list_hop() -> None:
    m = _authored("m", "a__b__c")
    m = m.model_copy(update={"fields": [*m.fields, DatasetField(name="a", expression="name", datatype=DataType.ARRAY, element_type=DataType.OPAQUE)]})
    err = await _refused(_root_joining("m", "m.a.b.c"), datasets=with_datasets(m))
    assert "m.a__b__c" in err.suggestion


def _hr(*names: str) -> list[SlayerDataset]:
    """``customers → regions`` under each named edge, so ``customers__regions__name`` respells each."""
    return with_datasets(customers(*(DatasetRelationship(to="regions", name=n, from_columns=[p[0] for p in _REGION_PAIRS], to_columns=[p[1] for p in _REGION_PAIRS])
                                   for n in names)))


async def test_a_stale_respelling_suggests_the_canonical_column(monkeypatch: pytest.MonkeyPatch) -> None:
    recorded: list[Any] = []
    monkeypatch.setattr(scope_module, "record_stale_spelling", lambda **kw: recorded.append(kw))
    stage = {**_S, "dimensions": ["customers.hr.name"]}
    err = await _refused(_joined("addresses", "s.customers.regions.name", stage=stage), datasets=_hr("hr"))
    assert "s.customers__hr__name" in err.suggestion
    assert recorded == []


async def test_an_ambiguous_respelling_gives_no_hint() -> None:
    stage = {**_S, "dimensions": ["customers.hr.name", "customers.hr2.name"]}
    err = await _refused(_joined("addresses", "s.customers.regions.name", stage=stage), datasets=_hr("hr", "hr2"),
                         exc=UnresolvableDimensionRelationshipError)
    assert err.reference == "s.customers.regions.name"
    assert "customers__" not in _hint(err)


@pytest.mark.parametrize(("ref", "hint"), [
    ('s."customers"."name"', 's."customers__name"'),
    ('s.customers."name"', 's."customers__name"'),
    ("s.CUSTOMERS.NAME", "s.customers__name"),
    ('"addresses".s.customers.name', '"addresses".s.customers__name'),
], ids=["quoted", "leaf-quoted", "case-folded", "root-quoted"])
async def test_the_flat_hint_follows_quoting(ref: str, hint: str) -> None:
    err = await _refused(_joined("addresses", ref))
    assert hint in err.suggestion


@pytest.mark.parametrize(("ref", "reference"), [
    ('s."Customers".name', "s.Customers.name"),
    ('s.customers."Name"', "s.customers.Name"),
], ids=["hop", "leaf"])
async def test_a_quoted_segment_in_the_wrong_case_gives_no_hint(ref: str, reference: str) -> None:
    err = await _refused(_joined("addresses", ref), exc=UnresolvableDimensionRelationshipError)
    assert err.reference == reference
    assert "customers__name" not in _hint(err)


async def test_a_routing_short_form_is_not_pre_empted_by_a_flat_column() -> None:
    flat = orders().model_copy(update={"fields": [
        *orders().fields, DatasetField(name="regions__name", expression="status", datatype=DataType.STRING)]})
    models = with_datasets(flat, customers(DatasetRelationship(to="regions", from_columns=[p[0] for p in _REGION_PAIRS], to_columns=[p[1] for p in _REGION_PAIRS])))
    async with shop("sqlite", models) as engine:
        resp = await engine.execute(q(population="orders", dimensions=["orders.id", "regions.name"]))
    assert rows(resp, "orders.id", "regions.name") == [
        (1, "North"), (2, "North"), (3, "South"), (4, None), (5, None), (6, "East"), (7, None)]


async def test_a_downstream_stages_dotted_spelling_names_the_flat_column() -> None:
    err = await _refused([q(**_S), q(population="s", dimensions=["s.customers.name"])])
    assert "customers__name" in _hint(err)


async def test_a_downstream_dotted_spelling_shaped_like_a_list_element_names_the_flat_column() -> None:
    valued = customers().model_copy(update={"fields": [
        *customers().fields, DatasetField(name="value", expression="credit", datatype=DataType.FLOAT)]})
    stage = {**_S, "dimensions": ["customers.value"]}
    err = await _refused([q(**stage), q(population="s", dimensions=["s.customers.value"])],
                         datasets=with_datasets(valued))
    assert "customers__value" in _hint(err)


async def test_an_unrelated_short_form_suggests_the_populations_flat_column() -> None:
    err = await _refused([q(**_S), q(population="s", dimensions=["customers.name"])], exc=UnrelatedDatasetError)
    assert "customers__name" in err.suggestion
    assert err.suggestion.index("customers__name") < err.suggestion.index("max(")


# --------------------------------------------------------------------------- #
# Reference errors name datasets as the user spells them.
# --------------------------------------------------------------------------- #
async def test_an_unknown_field_of_a_joined_stage_names_the_stage() -> None:
    err = await _refused(_joined("addresses", "s.nope"))
    assert "'s'" in err.scope_summary or "'s'" in (err.suggestion or "")
    assert "customers__name" in str(err)
    assert "__slayer_" not in str(err)


async def test_an_unknown_field_of_a_stage_source_names_the_stage() -> None:
    err = await _refused([q(**_S), q(population="s", dimensions=["s.nope"])])
    assert "'s'" in str(err)
    assert "__slayer_" not in str(err)


@pytest.mark.parametrize("payload", [
    _joined("addresses", "s.customers.nope"),
    [q(**_S), q(population="addresses", dimensions=["addresses.id"], metrics=[{"metric": "count(s.customers.*)", "alias": "c"}],
                extensions=[ext("addresses", relationships=[relationship_to("s", _ISSUE_PAIRS)])])],
], ids=["column", "star"])
async def test_a_broken_chain_through_a_joined_stage_names_its_columns(payload: list[SlayerQuery | dict]) -> None:
    err = await _refused(payload, exc=UnresolvableDimensionRelationshipError)
    msg = str(err)
    assert "'s'" in msg
    assert "customers__name" in msg
    assert "__slayer_" not in msg
