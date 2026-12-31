"""Spec: models/composite-datasets › A composite that every read would fail is refused when saved, A field that reads
only a composite's rows is a column of them (the refused scenario)."""

from __future__ import annotations

import re
import warnings
from collections.abc import AsyncGenerator, Callable
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import DatasetFilterCycleError
from slayer.core.models import SlayerDataset
from slayer.core.warnings import NarrowedAccessWarning, SlayerWarning
from slayer.engine.query_engine import SlayerQueryEngine
from tests._composite_shop import (
    INVALID_ERROR, SHOP_DS, Backend, asc, composite, customer_def, edited, member, order_desk_def, plain_datasets,
    plain_definitions, sales_def, shop_engine, shop_fixtures, shop_provider,
)
from tests._dev2501_fixtures import raise_inside
from tests._slayer_sql_fixtures import MODULE_LOOP, result_rows

backend, _shop = shop_fixtures()


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="plain_shop")
async def plain_shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The shop's plain datasets, no composite stored."""
    async with shop_engine(backend, tmp_path_factory.mktemp(f"plain_{backend}"), composites=[]) as engine:
        yield engine


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _reasons(refused: BaseException) -> list[str]:
    reasons = getattr(refused, "reasons", None)
    assert reasons, f"no reasons on {refused!r}"
    return [str(r) for r in reasons]


def _names(text: str, *names: str) -> None:
    for name in names:
        assert re.search(rf"\b{re.escape(name)}\b", text), f"{name!r} not named in: {text}"


async def _refused(engine: SlayerQueryEngine, definition: dict[str, Any]) -> BaseException:
    """The typed save refusal of ``definition``; asserts nothing new was stored."""
    before = await engine.storage.get_dataset(definition["name"], data_source=SHOP_DS)
    dataset = composite(definition)
    with pytest.raises(Exception) as raised:  # noqa: B017 — the typed refusal is found below
        await engine.storage.save_dataset(dataset)
    after = await engine.storage.get_dataset(definition["name"], data_source=SHOP_DS)
    assert after == before, f"{definition['name']} was stored after a refusal"
    return raise_inside(raised.value, INVALID_ERROR)


def _with(definition: dict[str, Any], change: Callable[[dict[str, Any]], Any]) -> dict[str, Any]:
    out = edited(definition)
    change(out)
    return out


def _members(*entries: dict[str, Any]) -> Callable[[dict[str, Any]], None]:
    return lambda d: d["composite"]["members"].extend(entries)


def _on(alias: str, /, **changes: Any) -> Callable[[dict[str, Any]], None]:
    return lambda d: member(d, alias).update(changes)


def _binding(alias: str, name: str, value: Any) -> Callable[[dict[str, Any]], None]:
    return lambda d: member(d, alias)["on"].__setitem__(name, value)


def _fields(*entries: dict[str, Any]) -> Callable[[dict[str, Any]], None]:
    return lambda d: d.setdefault("fields", []).extend(entries)


def _metrics(*entries: dict[str, Any]) -> Callable[[dict[str, Any]], None]:
    return lambda d: d.setdefault("metrics", []).extend(entries)


def _filters(*predicates: str) -> Callable[[dict[str, Any]], None]:
    return lambda d: d.setdefault("filters", []).extend(predicates)


def _all(*changes: Callable[[dict[str, Any]], Any]) -> Callable[[dict[str, Any]], None]:
    def apply(d: dict[str, Any]) -> None:
        for change in changes:
            change(d)
    return apply


def _relationships(*entries: dict[str, Any]) -> Callable[[dict[str, Any]], None]:
    return lambda d: d.setdefault("relationships", []).extend(entries)


def _to_regions(from_column: str, *, target: str = "regions", to_column: str = "id") -> dict[str, Any]:
    return {"to": target, "from_columns": [from_column], "to_columns": [to_column], "cardinality": "many_to_one"}


ORDERS_ON_KEY = {"dataset": "orders", "on": {"id": "customer_id"}}


def _without_regions(d: dict[str, Any]) -> None:
    d["composite"]["members"] = [m for m in d["composite"]["members"] if m["dataset"] != "regions"]


def _homeless() -> dict[str, Any]:
    """A base over ``customers`` with ``orders`` and ``returns`` each joined on an unproven hop."""
    return {"name": "x", "data_source": SHOP_DS,
            "composite": {"base": "customers", "members": [
                {"dataset": "orders", "on": {"id": "customer_id"}},
                {"dataset": "returns", "on": {"id": "customer_id"}}]},
            "fields": [{"name": "both", "expression": "orders.amount + returns.amount"}]}


def _case(case_id: str, definition: dict[str, Any], *names: str) -> Any:
    return pytest.param(edited(definition, name=case_id), names, id=case_id)


# --------------------------------------------------------------------------- #
# One case per listed problem, the scenarios among them
# --------------------------------------------------------------------------- #
CASES = [
    # a member names no dataset of the datasource
    _case("unknown_member", _with(customer_def(), _members({"dataset": "nowhere", "on": {"id": "id"}})), "nowhere"),
    # two members share an alias
    _case("shared_alias", _with(customer_def(), _all(_on("acquisition", alias="twin"), _on("delivery", alias="twin"))),
          "twin"),
    # a composite contains itself
    _case("self_member", _with(customer_def(), _members({"dataset": "self_member", "on": {"id": "id"}})),
          "self_member"),
    # Scenario: An unbound key part
    _case("unbound_key_part", _with(customer_def(), _on("delivery", on={})), "delivery", "id"),
    # more than one member is complete
    _case("two_complete", _with(customer_def(), _all(_on("profiles", complete=True), _on("acquisition", complete=True))),
          "profiles", "acquisition"),
    # Scenario: A field over a to-many member
    _case("field_over_to_many", _with(customer_def(), _all(
        _members(ORDERS_ON_KEY), _fields({"name": "last_amount", "expression": "orders.amount"}))),
        "last_amount", "orders"),
    # a shared relationship's to names no dataset
    _case("unknown_target", _with(sales_def(), lambda d: d["composite"]["shared"][1].update(to="nobody")), "nobody"),
    # a binding's count does not fit the target's primary key
    _case("binding_count", _with(sales_def(), _binding("orders", "customer", ["customer_id", "payer_id"])),
          "orders", "customer"),
    # a binding's type does not fit the target's primary key
    _case("binding_type", _with(sales_def(), _binding("orders", "customer", "order_date")),
          "orders", "customer", "order_date"),
    # a binding by relationship names no relationship of the member to the target
    _case("unknown_relationship", _with(sales_def(), _binding("orders", "customer", {"relationship": "nope"})),
          "orders", "nope"),
    # Scenario: A time binding that is no time field
    _case("time_binding_not_axis", _with(sales_def(), _binding("events", "date", "amount")), "events", "date", "amount"),
    # two shared relationships are time
    _case("two_time", _with(sales_def(), _all(
        lambda d: d["composite"]["shared"].append({"name": "booked", "time": True}),
        _binding("orders", "booked", "order_date"))), "date", "booked"),
    # a base member's from names no member
    _case("unknown_from", _with(order_desk_def(), _on("regions", **{"from": "nowhere"})), "regions", "nowhere"),
    # a base join's on names a field its from side does not have
    _case("join_from_field", _with(order_desk_def(), _on("customers", on={"no_such": "id"})), "customers", "no_such"),
    # a base join's on names a field its member side does not have
    _case("join_member_field", _with(order_desk_def(), _on("customers", on={"customer_id": "no_such"})),
          "customers", "no_such"),
    # a base join's type is neither left nor inner
    _case("join_type", _with(order_desk_def(), _on("customers", type="full")), "customers", "full"),
    # an exposure entry names no field of its member
    _case("exposed_field", _with(order_desk_def(), _on("customers", fields=["nope"])), "customers", "nope"),
    # an exposure entry leaves out no field of its member
    _case("excluded_field", _with(order_desk_def(), _on("customers", fields=["*", "!nope"])), "customers", "nope"),
    # an exposure entry names no metric of its member
    _case("exposed_metric", _with(sales_def(), _on("orders", metrics=["nope"])), "orders", "nope"),
    # two names of the composite collide: a key part and an own field
    _case("key_part_collision", _with(customer_def(), _fields({"name": "id", "expression": "profiles.id"})), "id"),
    # two names of the composite collide: a shared relationship and an own field
    _case("shared_collision", _with(sales_def(), _fields({"name": "customer", "expression": "date"})), "customer"),
    # Scenario: A collision from flattening
    _case("flatten_collision", _with(sales_def(), _all(_on("orders", flatten=True), _on("returns", flatten=True))),
          "amount", "orders", "returns"),
    # an expression does not parse: a field, a metric, a filter
    _case("unparsed_field", _with(customer_def(), _fields({"name": "broken", "expression": "profiles.plan +"})),
          "broken"),
    _case("unparsed_metric", _with(sales_def(), _metrics({"name": "broken", "expression": "sum(orders.amount"})),
          "broken"),
    _case("unparsed_filter", _with(customer_def(), _filters("plan = ")), "plan"),
    # an expression reads a name the composite does not reach
    _case("unreached_member", _with(customer_def(), _fields({"name": "lost", "expression": "nowhere.plan"})),
          "lost", "nowhere"),
    _case("unreached_field", _with(customer_def(), _fields({"name": "lost", "expression": "profiles.nope"})),
          "lost", "nope"),
    _case("unexposed_field", _with(customer_def(), _on("acquisition", fields=["*", "!channel"])),
          "channel", "acquisition"),
    _case("undeclared_relationship", _with(order_desk_def(), _all(
        _without_regions, _fields({"name": "region", "expression": "customers.regions.name"}))), "region", "regions"),
    _case("unreached_metric", _with(sales_def(), _metrics({"name": "lost", "expression": "sum(nowhere.amount)"})),
          "lost", "nowhere"),
    # a composite field has no home dataset
    _case("no_home", _homeless(), "both"),
    # a filter reads what not every row has: a member field of a shared composite, a to-many member of a key one
    _case("shared_member_filter", _with(sales_def(), _filters("orders.amount > 10")), "orders"),
    _case("to_many_filter", _with(customer_def(), _all(_members(ORDERS_ON_KEY), _filters("orders.amount > 10"))),
          "orders"),
    # a relationship declared on the composite: an unknown target, a target field it lacks, a key that is no column
    # of the composite's rows
    _case("relationship_target", _with(customer_def(), _relationships(_to_regions("id", target="nowhere"))),
          "nowhere"),
    _case("relationship_target_field", _with(customer_def(), _relationships(_to_regions("id", to_column="nope"))),
          "regions", "nope"),
    _case("relationship_own_field", _with(customer_def(), _relationships(_to_regions("plan"))), "regions", "plan"),
    _case("relationship_flattened_field", _with(customer_def(), _all(
        _on("profiles", flatten={"prefix": "p_"}), _relationships(_to_regions("p_plan")))), "regions", "p_plan"),
    # Scenario: A field across a joined member
    _case("relationship_joined_member_field", _with(order_desk_def(), _all(
        _fields({"name": "region", "expression": "customers.region_id"}),
        _relationships({**_to_regions("region"), "name": "home"}))), "home", "region"),
]


@MODULE_LOOP
@pytest.mark.parametrize(("definition", "names"), CASES)
async def test_a_composite_every_read_would_fail_is_refused_naming_the_problem(
        plain_shop: SlayerQueryEngine, definition: dict[str, Any], names: tuple[str, ...]) -> None:
    refused = await _refused(plain_shop, definition)
    _names(str(refused), definition["name"])
    _names("\n".join(_reasons(refused)), *names)


@MODULE_LOOP
async def test_a_relationship_keyed_on_a_members_field_suggests_a_key_part(plain_shop: SlayerQueryEngine) -> None:
    definition = _with(edited(customer_def(), name="keyed_on_plan"), _relationships(_to_regions("plan")))
    reasons = "\n".join(_reasons(await _refused(plain_shop, definition)))
    _names(reasons, "regions", "plan")
    assert re.search(r"key part", reasons), reasons


@MODULE_LOOP
async def test_several_problems_at_once_are_all_listed(plain_shop: SlayerQueryEngine) -> None:
    definition = _with(edited(customer_def(), name="several"), _all(
        _members({"dataset": "nowhere", "on": {"id": "id"}}),
        _on("acquisition", alias="twin"), _on("delivery", alias="twin")))
    reasons = _reasons(await _refused(plain_shop, definition))
    unknown = [r for r in reasons if re.search(r"\bnowhere\b", r)]
    aliased = [r for r in reasons if re.search(r"\btwin\b", r)]
    assert unknown, reasons
    assert aliased, reasons
    assert set(unknown) != set(aliased), reasons


# --------------------------------------------------------------------------- #
# Scenario: A containment cycle
# --------------------------------------------------------------------------- #
def _keyed(name: str, *inner: str) -> dict[str, Any]:
    """A ``key`` composite over ``profiles`` and each of ``inner``, on ``id``."""
    return {"name": name, "data_source": SHOP_DS,
            "composite": {"key": ["id"], "members": [
                {"dataset": "profiles", "on": {"id": "id"}}, *({"dataset": n, "on": {"id": "id"}} for n in inner)]}}


@pytest.mark.parametrize("chain", [("a", "b"), ("a", "b", "c")], ids=["direct", "through_another"])
async def test_a_containment_cycle_is_refused_naming_the_composites(backend: Backend, tmp_path: Path,
                                                                   chain: tuple[str, ...]) -> None:
    *heads, last = chain
    stored = [_keyed(last)] + [_keyed(name, nxt) for name, nxt in reversed(list(zip(heads, chain[1:])))]
    async with shop_engine(backend, tmp_path, composites=stored) as engine:
        refused = await _refused(engine, _keyed(last, chain[0]))
        kept = await engine.storage.get_dataset(last, data_source=SHOP_DS)
    assert kept is not None
    assert [m.get("dataset") for m in kept.model_dump(mode="json", exclude_none=True, by_alias=True)[
        "composite"]["members"]] == ["profiles"]
    _names("\n".join(_reasons(refused)), *chain)


# --------------------------------------------------------------------------- #
# An unproven hop saves with the derived-field warning
# --------------------------------------------------------------------------- #
async def test_a_field_across_an_unproven_hop_saves_with_the_derived_field_warning(backend: Backend,
                                                                                  tmp_path: Path) -> None:
    definition = {"name": "customer_orders", "data_source": SHOP_DS,
                  "composite": {"base": "customers", "members": [{"dataset": "orders", "on": {"id": "customer_id"}}]},
                  "fields": [{"name": "last_amount", "expression": "orders.amount"}]}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always")
            await engine.storage.save_dataset(composite(definition))
        assert await engine.storage.get_dataset("customer_orders", data_source=SHOP_DS) is not None
    hop = [str(w.message) for w in recorded if "unproven relationship hop" in str(w.message)]
    assert any(re.search(r"\blast_amount\b", m) and re.search(r"\borders\b", m) for m in hop), [
        str(w.message) for w in recorded]


def _people(*members: dict[str, Any]) -> dict[str, Any]:
    return {"name": "people", "data_source": SHOP_DS, "composite": {"key": ["id"], "members": [
        {"dataset": "profiles", "on": {"id": "id"}, "complete": True}, *members]}}


async def test_a_composite_member_bound_to_no_column_of_its_rows_is_refused(backend: Backend, tmp_path: Path) -> None:
    with_pid = edited(customer_def(), fields=[*customer_def()["fields"], {"name": "pid", "expression": "profiles.id"}])
    async with shop_engine(backend, tmp_path, composites=[with_pid]) as engine:
        refused = await _refused(engine, _people({"dataset": "customer", "on": {"id": "pid + 0"}}))
    _names(" ".join(_reasons(refused)), "customer", "pid")


async def test_a_join_from_a_composites_name_that_is_no_column_of_its_rows_is_refused(backend: Backend,
                                                                                      tmp_path: Path) -> None:
    def desk(name: str, on: dict[str, str]) -> dict[str, Any]:
        return {"name": name, "data_source": SHOP_DS,
                "composite": {"base": "customer", "members": [{"dataset": "regions", "on": on}]}}

    async with shop_engine(backend, tmp_path, composites=[customer_def()]) as engine:
        await engine.storage.save_dataset(composite(desk("id_desk", {"id": "id"})))
        refused = await _refused(engine, desk("plan_desk", {"plan": "name"}))
    _names(" ".join(_reasons(refused)), "regions", "plan")


@pytest.mark.parametrize(("base", "on"), [("customer", {"ID": "ID"}), ("customers", {"REGION_ID": "ID"})],
                         ids=["composite_parent", "plain_parent"])
async def test_a_join_written_in_another_case_saves_and_reads(backend: Backend, tmp_path: Path, base: str,
                                                              on: dict[str, str]) -> None:
    def desk(name: str, spelled: dict[str, str]) -> dict[str, Any]:
        return {"name": name, "data_source": SHOP_DS,
                "composite": {"base": base, "members": [{"dataset": "regions", "on": spelled}]}}

    rows = []
    async with shop_engine(backend, tmp_path, composites=[customer_def()]) as engine:
        for name, spelled in (("case_desk", on), ("plain_desk", {k.lower(): v.lower() for k, v in on.items()})):
            await engine.save_dataset(composite(desk(name, spelled)))
            response = await engine.execute({"population": name, "dimensions": [f"{name}.regions.name"],
                                             "metrics": [f"count({name}.*)"], "order": asc(f"{name}.regions.name")})
            rows.append(result_rows(response))
    assert rows[0] == rows[1] != []


@pytest.mark.parametrize(("alias", "dataset"), [("customers", "orders"), ("acquisition", "customer")])
async def test_a_member_named_like_an_edge_of_its_dataset_is_refused(backend: Backend, tmp_path: Path, alias: str,
                                                                     dataset: str) -> None:
    binding = {"orders": "id", "customer": "id"}[dataset]
    async with shop_engine(backend, tmp_path, composites=[customer_def()]) as engine:
        refused = await _refused(engine, _people({"dataset": dataset, "alias": alias, "on": {"id": binding}}))
    _names(" ".join(_reasons(refused)), alias, dataset)


# --------------------------------------------------------------------------- #
# The engine's composite save
# --------------------------------------------------------------------------- #
async def test_a_composite_saves_beside_a_namesake_in_another_datasource(backend: Backend, tmp_path: Path) -> None:
    provider = shop_provider(backend, tmp_path)
    async with shop_engine(backend, tmp_path, composites=[], provider=provider) as engine:
        await engine.storage.save_datasource(provider.datasource("other"))
        for dataset in plain_datasets(data_source="other"):
            await engine.storage.save_dataset(dataset, _validate=False)
        await engine.save_dataset(composite(customer_def(data_source="other")))
        saved = await engine.save_dataset(composite(customer_def()))
        stored = await engine.storage.get_dataset("customer", data_source=SHOP_DS)
    assert saved.data_source == SHOP_DS
    assert stored is not None
    assert stored.composite is not None


class _Failing:
    """An ``execute`` that raises, after storing ``meanwhile`` (when given) as a concurrent save would."""

    def __init__(self, engine: SlayerQueryEngine, *, meanwhile: SlayerDataset | None) -> None:
        self.engine = engine
        self.meanwhile = meanwhile

    async def __call__(self, *_args: Any, **_kwargs: Any) -> Any:
        if self.meanwhile is not None:
            await self.engine.storage.save_dataset(self.meanwhile)
        raise RuntimeError("dry run failed")


@pytest.mark.parametrize("meanwhile", [False, True], ids=["alone", "meanwhile"])
async def test_a_failed_composite_save_keeps_a_save_that_landed_meanwhile(backend: Backend, tmp_path: Path,
                                                                         monkeypatch: pytest.MonkeyPatch,
                                                                         meanwhile: bool) -> None:
    landed = composite(edited(customer_def(), description="landed meanwhile"))
    async with shop_engine(backend, tmp_path, composites=[customer_def()]) as engine:
        prior = await engine.storage.get_dataset("customer", data_source=SHOP_DS)
        monkeypatch.setattr(engine, "execute", _Failing(engine, meanwhile=landed if meanwhile else None))
        failed = composite(edited(customer_def(), description="the failed save"))
        with pytest.raises(RuntimeError, match="dry run failed"):
            await engine.save_dataset(failed)
        stored = await engine.storage.get_dataset("customer", data_source=SHOP_DS)
    assert stored is not None
    assert stored.description == ("landed meanwhile" if meanwhile else None)
    if not meanwhile:
        assert stored == prior


async def test_a_composite_save_reports_narrowed_access_and_runs_providers(backend: Backend, tmp_path: Path,
                                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def provider(*, before: Any, after: Any, saved: SlayerDataset, data_source_types: Any) -> list[SlayerWarning]:
        calls.append(saved.name)
        return []

    profiles = {**plain_definitions()["profiles"], "access_tags": ["secret"]}
    async with shop_engine(backend, tmp_path, composites=[], datasets=plain_datasets(profiles=profiles)) as engine:
        engine.save_warning_providers.append(provider)
        with monkeypatch.context() as patched:
            patched.setattr(engine, "execute", _Failing(engine, meanwhile=None))
            refused = composite(customer_def())
            with pytest.raises(RuntimeError):
                await engine.save_dataset(refused, warnings_out=[])
        assert calls == []
        out: list[SlayerWarning] = []
        await engine.save_dataset(composite(customer_def()), warnings_out=out)
    narrowed = [w for w in out if isinstance(w, NarrowedAccessWarning)]
    assert [(w.data_source, w.dataset, w.narrowed_by) for w in narrowed] == [(SHOP_DS, "customer", ["shop.profiles"])]
    assert calls == ["customer"]


async def test_an_empty_time_binding_is_refused(backend: Backend, tmp_path: Path) -> None:
    sales = edited(sales_def())
    member(sales, "orders")["on"]["date"] = []
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        refused = await _refused(engine, sales)
    _names(" ".join(_reasons(refused)), "orders", "date")


@pytest.mark.parametrize("binding", [[], ["id"]])
async def test_a_key_part_bound_to_a_list_is_refused(backend: Backend, tmp_path: Path, binding: list[str]) -> None:
    customer = edited(customer_def())
    member(customer, "profiles")["on"]["id"] = binding
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        refused = await _refused(engine, customer)
    _names(" ".join(_reasons(refused)), "profiles", "id")


@pytest.mark.parametrize(("key", "value"), [
    ("range_keys", [{"key": ["id"], "start": "plan", "end": "channel"}]),
    ("enforced_keys", [["id"]]),
    ("enforced_not_null", ["id"]),
])
async def test_a_composite_declaring_a_key_it_cannot_hold_is_refused(plain_shop: SlayerQueryEngine, key: str,
                                                                    value: Any) -> None:
    refused = await _refused(plain_shop, edited(customer_def(), **{key: value}))
    _names(" ".join(_reasons(refused)), key)


async def test_a_base_without_a_key_is_refused(backend: Backend, tmp_path: Path) -> None:
    orders = {**plain_definitions()["orders"], "primary_key": [], "unique_keys": [["customer_id"]]}
    definition = {"name": "desk", "data_source": SHOP_DS, "composite": {"base": "orders", "members": []}}
    async with shop_engine(backend, tmp_path, composites=[], datasets=plain_datasets(orders=orders)) as engine:
        refused = await _refused(engine, definition)
    _names(" ".join(_reasons(refused)), "orders")


# --------------------------------------------------------------------------- #
# A filter cycle through a composite's members
# --------------------------------------------------------------------------- #
def _delivery_filtered_by_customer() -> SlayerDataset:
    return SlayerDataset.model_validate({**plain_definitions()["delivery"], "filters": ["customer.plan = 'pro'"],
                                         "relationships": [{"to": "customer", "from_columns": ["customer_id"],
                                                            "to_columns": ["id"], "cardinality": "many_to_one"}]})


def _customer_without_delivery() -> dict[str, Any]:
    out = edited(customer_def())
    out["composite"]["members"] = [m for m in out["composite"]["members"] if m["dataset"] != "delivery"]
    out["fields"] = [f for f in out["fields"] if not f["expression"].startswith("delivery.")]
    return out


@pytest.mark.parametrize("door", ["engine", "storage"])
@pytest.mark.parametrize("closer", ["member_filter", "composite"])
async def test_a_filter_cycle_through_a_composite_is_refused(backend: Backend, tmp_path: Path, door: str,
                                                             closer: str) -> None:
    first = customer_def() if closer == "member_filter" else _customer_without_delivery()
    async with shop_engine(backend, tmp_path, composites=[first]) as engine:
        if closer == "composite":
            await engine.save_dataset(_delivery_filtered_by_customer())
        closing = _delivery_filtered_by_customer() if closer == "member_filter" else composite(customer_def())
        before = await engine.storage.get_dataset(closing.name, data_source=SHOP_DS)
        save = engine.save_dataset if door == "engine" else engine.storage.save_dataset
        with pytest.raises(DatasetFilterCycleError) as raised:
            await save(closing)
        assert await engine.storage.get_dataset(closing.name, data_source=SHOP_DS) == before
    other = "customer" if closing.name == "delivery" else "delivery"
    assert raised.value.cycle == [closing.name, other, closing.name]
