"""Law: an operand's backing does not change a joined relation's rows.

Spec: queries/joined-relations › An operand's backing does not change a joined relation's rows. Engine P5.

``lines`` and ``prices`` are tables; ``line_list`` and ``price_list`` are query-backed over them; the stages ``keys``
and ``pk`` list them. Each query is compared with its all-table twin.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.core.scope import StageField, StageSchema
from slayer.engine.plan import _StagePlanner
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.source_bundle import ResolvedSourceBundle
from tests._conditioned_fixtures import BACKENDS, norm
from tests._dev1737_fixtures import TableSpec, exec_engine
from tests._dev2501_fixtures import join, joined

DS = "test"
LINES = TableSpec(name="lines", columns=[("id", "INT"), ("service_id", "INT"), ("tier", "TEXT")],
                  rows=[(1, 10, "a"), (2, 10, "b"), (3, 20, "a")])
PRICES = TableSpec(name="prices", columns=[("service_id", "INT"), ("tier", "TEXT"), ("price", "DOUBLE")],
                   rows=[(10, "a", 5.0), (10, "b", 7.0)])
LINE_FIELDS = [("id", "Integer"), ("service_id", "Integer"), ("tier", "String")]
PRICE_FIELDS = [("service_id", "Integer"), ("tier", "String"), ("price", "Float")]
LINED = {"name": "lined", "to": "lines", "from_columns": ["service_id", "tier"],
         "to_columns": ["service_id", "tier"], "cardinality": "one_to_many"}

ON = "t0.service_id = l.service_id AND t0.tier = l.tier"
ALL = [(1, 5.0), (2, 7.0), (3, None)]
MATCHED = [(1, 5.0), (2, 7.0)]

TABLE, QUERY_BACKED, STAGE = "table", "query_backed", "stage"
BACKINGS = (TABLE, QUERY_BACKED, STAGE)
#: Each side's operand name per backing.
LINE_SIDE = {TABLE: "lines", QUERY_BACKED: "line_list", STAGE: "keys"}
PRICE_SIDE = {TABLE: "prices", QUERY_BACKED: "price_list", STAGE: "pk"}
KEYS = {"name": "keys", "population": "lines", "dimensions": ["lines.id", "lines.service_id", "lines.tier"]}
PK = {"name": "pk", "population": "prices", "dimensions": ["prices.service_id", "prices.tier", "prices.price"]}
STAGES = {"keys": KEYS, "pk": PK}

backends = pytest.mark.parametrize("backend", BACKENDS)


def _table(name: str, fields: list[tuple[str, str]], key: list[str], *,
           relationships: Optional[list[dict]] = None) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": name, "data_source": DS, "source": name, "primary_key": key,
        "fields": [{"name": n, "datatype": t, "not_null": n in key} for n, t in fields],
        "relationships": relationships or []})


def _query_backed(name: str, over: str, fields: list[tuple[str, str]], *,
                  relationships: Optional[list[dict]] = None) -> SlayerDataset:
    """``name``, a raw-row query over ``over`` listing ``fields``."""
    return SlayerDataset.model_validate({
        "name": name, "data_source": DS, "relationships": relationships or [], "source_queries": [{
            "population": over, "distinct_dimension_values": False,
            "dimensions": [{"field": f"{over}.{n}", "alias": n} for n, _ in fields]}]})


def datasets(*, lined: tuple[str, ...] = ()) -> list[SlayerDataset]:
    """The four datasets, each named in ``lined`` declaring ``lined`` to ``lines``."""
    def edges(name: str) -> list[dict]:
        return [LINED] if name in lined else []

    return [_table("lines", LINE_FIELDS, ["id"]),
            _table("prices", PRICE_FIELDS, ["service_id", "tier"], relationships=edges("prices")),
            _query_backed("line_list", "lines", LINE_FIELDS),
            _query_backed("price_list", "prices", PRICE_FIELDS, relationships=edges("price_list"))]


@contextlib.asynccontextmanager
async def engine(backend: str, *, lined: tuple[str, ...] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    async with exec_engine(backend, tables=[LINES, PRICES], datasets=datasets(lined=lined)) as eng:
        yield eng


def statement(population: dict[str, Any], *, select: tuple[str, ...] = ("l.id", "t0.price"),
              **parts: Any) -> list[dict[str, Any]]:
    """The root query over ``population``, after every sibling stage its operands name."""
    root = {"population": population, "dimensions": list(select), "order": [{"column": select[0]}], **parts}
    names = _operands(population)
    return [*(STAGES[n] for n in STAGES if n in names), root]


def _operands(relation: dict[str, Any]) -> set[str]:
    found = {relation["dataset"]}
    for step in relation.get("joins", []):
        if "relation" in step:
            found |= _operands(step["relation"])
        elif "dataset" in step:
            found.add(step["dataset"])
    return found


def values(response: SlayerResponse) -> list[tuple]:
    """The rows in order, each as its values."""
    return [tuple(norm(v) for v in row.values()) for row in response.data]


async def run(backend: str, query: list[Any], *, lined: tuple[str, ...] = ()) -> list[tuple]:
    async with engine(backend, lined=lined) as eng:
        return values(await eng.execute(query))


def _swap(query: Any, renames: dict[str, str]) -> Any:
    """``query`` with each operand named in ``renames`` renamed."""
    if isinstance(query, list):
        return [_swap(q, renames) for q in query]
    if isinstance(query, dict):
        return {k: renames.get(v, v) if k == "dataset" else _swap(v, renames) for k, v in query.items()}
    return query


def all_table(query: list[Any]) -> list[Any]:
    """``query``'s twin reading only ``lines`` and ``prices``."""
    return [q for q in _swap(query, {"line_list": "lines", "keys": "lines", "price_list": "prices", "pk": "prices"})
            if q.get("name") not in STAGES]


async def assert_parity(backend: str, query: list[Any], want: list[tuple], *,
                        lined: tuple[str, ...] = ()) -> None:
    """``query`` returns ``want``, as its all-table twin does."""
    async with engine(backend, lined=lined) as eng:
        assert values(await eng.execute(all_table(query))) == want
        assert values(await eng.execute(query)) == want


# --------------------------------------------------------------------------- #
# The backing × position × join type matrix
# --------------------------------------------------------------------------- #
@backends
@pytest.mark.parametrize("kind", ["left", "inner"])
@pytest.mark.parametrize("first", ["lines", "prices"], ids=["lines_first", "prices_first"])
@pytest.mark.parametrize("price_side", BACKINGS, ids=[f"prices_{b}" for b in BACKINGS])
@pytest.mark.parametrize("line_side", BACKINGS, ids=[f"lines_{b}" for b in BACKINGS])
async def test_an_operands_backing_does_not_change_the_rows(
        backend: str, line_side: str, price_side: str, first: str, kind: str) -> None:
    line, price = (LINE_SIDE[line_side], "l"), (PRICE_SIDE[price_side], "t0")
    (head, head_alias), (tail, tail_alias) = (line, price) if first == "lines" else (price, line)
    want = ALL if first == "lines" and kind == "left" else MATCHED
    await assert_parity(backend, statement(joined(head, head_alias, join(kind, tail, tail_alias, on=ON))), want)


# --------------------------------------------------------------------------- #
# The remaining scenarios
# --------------------------------------------------------------------------- #
@backends
async def test_a_sibling_stage_population_left_joined_to_a_query_backed_dataset(backend: str) -> None:
    """Spec scenario: A sibling-stage population left-joined to a query-backed dataset."""
    query = statement(joined("keys", "l", join("left", "price_list", "t0", on=ON)))
    assert await run(backend, query) == ALL
    assert await run(backend, _swap(query, {"price_list": "prices"})) == ALL
    assert await run(backend, [_swap(query[-1], {"keys": "lines"})]) == ALL


@backends
@pytest.mark.parametrize("kind", ["right", "full"])
async def test_a_query_backed_first_operand_under_an_outer_join(backend: str, kind: str) -> None:
    """Spec scenario: A query-backed dataset as the first operand — ``right`` and ``full``."""
    await assert_parity(backend, statement(joined("price_list", "t0", join(kind, "lines", "l", on=ON))), ALL)


@backends
async def test_a_query_backed_dataset_joined_to_itself(backend: str) -> None:
    """Spec scenario: A query-backed dataset joined to itself."""
    query = statement(joined("price_list", "t0", join("inner", "price_list", "l", on=ON)), select=("l.price", "t0.price"))
    await assert_parity(backend, query, [(5.0, 5.0), (7.0, 7.0)])


@backends
async def test_two_sibling_stages_then_a_query_backed_dataset(backend: str) -> None:
    """Spec scenario: Two sibling stages, then a query-backed dataset."""
    query = statement(joined("keys", "l", join("left", "pk", "p", on="p.service_id = l.service_id AND p.tier = l.tier"),
                             join("left", "price_list", "t0", on=ON)))
    await assert_parity(backend, query, ALL)


@backends
@pytest.mark.parametrize("condition", [{"using": ["service_id", "tier"]}, {"natural": True}], ids=["using", "natural"])
async def test_a_using_and_a_natural_join_from_a_query_backed_dataset(backend: str, condition: dict[str, Any]) -> None:
    """Spec scenario: A using and a natural join from a query-backed dataset."""
    await assert_parity(backend, statement(joined("price_list", "t0", join("left", "lines", "l", **condition))), MATCHED)


@backends
async def test_a_nested_relation_beside_a_query_backed_dataset(backend: str) -> None:
    """Spec scenario: A nested relation beside a query-backed dataset."""
    nested = joined("lines", "l", join("inner", "prices", "p", on="p.service_id = l.service_id AND p.tier = l.tier"))
    query = statement(joined("price_list", "t0", {"type": "left", "relation": nested, "on": ON}))
    await assert_parity(backend, query, MATCHED)


@backends
async def test_an_unnest_path_from_a_query_backed_dataset(backend: str) -> None:
    """Spec scenario: An unnest path from a query-backed dataset."""
    query = statement(joined("price_list", "t0", {"type": "cross", "unnest": "t0.lined", "alias": "l"}))
    await assert_parity(backend, query, MATCHED, lined=("prices", "price_list"))


@backends
@pytest.mark.parametrize("population", ["lines", "keys"])
async def test_an_extension_and_a_variable_on_a_query_backed_operand(backend: str, population: str) -> None:
    """Spec scenario: An extension and a variable on a query-backed operand."""
    root = {"population": joined(population, "l", join("left", "price_list", "t0", on=ON)),
            "dimensions": ["l.id"], "metrics": ["t0.top"], "filters": ["t0.price >= {floor}"],
            "variables": {"floor": 6}, "order": [{"column": "l.id"}],
            "extensions": [{"dataset": "price_list", "metrics": [{"name": "top", "expression": "max(price)"}]}]}
    query = [KEYS, root] if population == "keys" else [root]
    await assert_parity(backend, query, [(2, 7.0)])


@backends
async def test_a_joined_query_over_a_query_backed_operand_stored(backend: str) -> None:
    """Spec scenario: A joined query over a query-backed operand, stored."""
    stages = statement(joined("keys", "l", join("left", "price_list", "t0", on=ON)))
    found = {}
    async with engine(backend) as eng:
        for name, source in (("priced_tables", all_table(stages)), ("priced", stages)):
            await eng.save_dataset(SlayerDataset.model_validate(
                {"name": name, "data_source": DS, "source_queries": source}))
            loaded = await eng.storage.get_dataset(name)
            assert loaded is not None
            key, price = fields = [f.name for f in loaded.fields]
            response = await eng.execute({"population": name, "dimensions": [f"{name}.{key}", f"{name}.{price}"],
                                          "order": [{"column": f"{name}.{key}"}]})
            found[name] = (fields, values(response))
    assert found["priced"] == found["priced_tables"]
    assert found["priced"][1] == ALL


# --------------------------------------------------------------------------- #
# An inferred stage over the query-backed population
# --------------------------------------------------------------------------- #
#: Each inferred stage (over ``{p}``, the prices side) and the base it is lowered to.
INFERRED = {
    "hosted_at_it": ({"dimensions": ["{p}.tier"], "metrics": ["count(lines.id)"]}, "lines",
                     [("a", 1.0), ("b", 1.0), (None, 1.0)]),
    "lowered_to_it": ({"dimensions": ["lines.tier"], "metrics": ["sum({p}.price)"]}, "{p}", [("a", 5.0), ("b", 7.0)]),
}


def _over(query: dict[str, Any], prices: str) -> dict[str, Any]:
    return {k: [v.format(p=prices) for v in vs] for k, vs in query.items()}


@backends
@pytest.mark.parametrize("zone", [None, "Europe/Oslo"], ids=["no_zone", "zoned"])
@pytest.mark.parametrize("name", INFERRED)
async def test_an_inferred_stage_lowered_beside_the_query_backed_population(
        monkeypatch: pytest.MonkeyPatch, backend: str, name: str, zone: Optional[str]) -> None:
    """Design decision 10: the query-backed population hosts the stage, or is the base it is lowered to."""
    query, base, want = INFERRED[name]
    bases: list[str] = []
    lowered = _StagePlanner._lowered

    def spy(self: _StagePlanner, *args: Any, **kw: Any) -> Any:
        bases.append(kw["base"])
        return lowered(self, *args, **kw)

    monkeypatch.setattr(_StagePlanner, "_lowered", spy)
    zoned = {"time_zone": zone} if zone else {}
    for prices in ("prices", "price_list"):
        bases.clear()
        got = await run(backend, [{**_over(query, prices), **zoned}], lined=("prices",))
        assert sorted(got, key=repr) == sorted(want, key=repr), prices
        assert base.format(p=prices) in bases, (prices, bases)


# --------------------------------------------------------------------------- #
# One form per dataset
# --------------------------------------------------------------------------- #
def _stage_schema(name: str) -> StageSchema:
    return StageSchema(relation_name=name,
                       fields=[StageField(name="price", sql_alias="price", datatype=DataType.FLOAT)])


def _planner(*, stage: str, spliced: bool) -> _StagePlanner:
    """A planner whose statement holds ``prices`` and ``price_list`` in stored form, and a planned stage ``stage``;
    with ``spliced``, ``price_list`` is a query-backed dataset the statement may splice."""
    table, stored = datasets()[1], datasets()[3]
    bundle = ResolvedSourceBundle(dialect="sqlite", population=table,
                                  query_backed={"price_list": stored} if spliced else {})
    planner = _StagePlanner(bundle=bundle, outer_variables={})
    planner.bundle = planner.bundle.model_copy(update={"referenced_datasets": [stored]})
    planner.state.schemas[stage] = _stage_schema(stage)
    return planner


@pytest.mark.parametrize(("stage", "spliced"), [("prices", False), ("price_list", True)],
                         ids=["a_planned_stage", "a_spliced_dataset"])
def test_one_name_in_two_forms_is_refused(stage: str, spliced: bool) -> None:
    """Design decisions 5 and 9: a statement dataset named like a planned stage or a spliced dataset is refused."""
    _planner(stage="s", spliced=spliced)._known_datasets()
    planner = _planner(stage=stage, spliced=spliced)
    with pytest.raises(Exception) as raised:  # noqa: PT011 — the class is internal; its message names the dataset
        planner._known_datasets()
    assert not isinstance(raised.value, (AssertionError, KeyError, AttributeError, TypeError, SlayerError)), raised.value
    assert stage in str(raised.value), raised.value
