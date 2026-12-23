"""A window, or a composite around one, over an aggregate of a join-crossing field, on SQLite and DuckDB.

products (sku, type, price): a jaffle 10 | b beverage 5
items (id, sku, qty): 1 a 1 | 2 a 2 | 3 b 3      unit_price = products.price, rev = qty * products.price
line_sales by type: beverage 5, jaffle 20 (25) | revenue: 15, 30 (45) | qty_total: 3, 3 (6)
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from decimal import Decimal
from typing import Any, Optional

import pytest
from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.keys import (
    AggregateKey, ArithmeticKey, AttachedKey, FieldKey, Grain, LiteralKey, Phase, TransformKey, ValueKey, WindowKey,
    is_transform, substitute_value_keys,
)
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine import query_engine as query_engine_module
from slayer.engine.compile.projection import ProjectionPlanner, ReadPosition, ValueRegistry
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.bound import BoundExpr, DeclaredMetric
from slayer.ir.planned import PlannedQuery, ValueSlot
from tests._engine_helpers import seed_tables, seeded_exec_engine
from tests._slot_typing_fixtures import SHOP_TYPING

BACKENDS = ("sqlite", "duckdb")
AFTER, PER_ROW = ReadPosition.AFTER_AGGREGATION, ReadPosition.PER_ROW

SHARE = "AGG(line_sales) / SUM(AGG(line_sales)) OVER ()"
JSON_SHARE = "sum(items.unit_price) / SUM(sum(items.unit_price)) OVER ()"
JSON_WINDOW = "SUM(sum(items.unit_price)) OVER ()"
BY_TYPE = {"field": "products.type", "alias": "type"}


def _seed(db_path: str) -> None:
    seed_tables(db_path, {
        "products": ("sku VARCHAR, type VARCHAR, price DOUBLE", [("a", "jaffle", 10.0), ("b", "beverage", 5.0)]),
        "items": ("id INTEGER, sku VARCHAR, qty DOUBLE", [(1, "a", 1.0), (2, "a", 2.0), (3, "b", 3.0)]),
    })


def _items(name: str = "items", filters: Optional[list[str]] = None) -> SlayerDataset:
    return SlayerDataset(
        name=name, data_source="test", source="items", primary_key=["id"], filters=filters or [],
        relationships=[DatasetRelationship(to="products", from_columns=["sku"], to_columns=["sku"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="sku", datatype=DataType.STRING),
            DatasetField(name="qty", datatype=DataType.FLOAT),
            DatasetField(name="unit_price", expression="products.price", datatype=DataType.FLOAT),
            DatasetField(name="rev", expression="qty * products.price", datatype=DataType.FLOAT),
        ],
        metrics=[
            DatasetMetric(name="line_sales", expression="sum(unit_price)"),
            DatasetMetric(name="revenue", expression="sum(rev)"),
            DatasetMetric(name="qty_total", expression="sum(qty)"),
            DatasetMetric(name="line_share", expression="SUM(unit_price) / SUM(SUM(unit_price)) OVER ()"),
        ],
    )


def _datasets() -> list[SlayerDataset]:
    products = SlayerDataset(name="products", data_source="test", source="products", primary_key=["sku"], fields=[
        DatasetField(name="sku", datatype=DataType.STRING), DatasetField(name="type", datatype=DataType.STRING),
        DatasetField(name="price", datatype=DataType.FLOAT)])
    return [products, _items(), _items(name="big_items", filters=["qty > 1"])]


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=request.param, seed=_seed, datasets=_datasets()) as (eng, _):
        yield eng


async def _sql(engine: SlayerQueryEngine, text: str) -> SlayerResponse:
    return await engine.execute_slayer_sql(text, data_source="test")


async def _json(engine: SlayerQueryEngine, body: dict[str, Any]) -> SlayerResponse:
    return await engine.execute(SlayerQuery.model_validate(body))


def _num(v: Any) -> Any:
    return None if v is None else round(float(v), 6)


def _by(resp: SlayerResponse, *, key: str = "type", value: str = "v") -> dict[Any, Any]:
    got = {row[key]: _num(row[value]) for row in resp.data}
    assert len(got) == len(resp.data), resp.data
    return got


def _grouped(item: str, *, key: str = "products.type", tail: str = "") -> str:
    return f"SELECT {key} AS type, {item} FROM test.items GROUP BY 1{tail}"


class TestResults:
    """Task 1.1."""

    @pytest.mark.parametrize(("item", "expected"), [
        (SHARE, {"beverage": 0.2, "jaffle": 0.8}),
        ("SUM(unit_price) / SUM(SUM(unit_price)) OVER ()", {"beverage": 0.2, "jaffle": 0.8}),
        ("100 * SUM(AGG(line_sales)) OVER ()", {"beverage": 2500.0, "jaffle": 2500.0}),
        ("RANK() OVER (ORDER BY AGG(line_sales) DESC) + 0", {"beverage": 2.0, "jaffle": 1.0}),
        ("AGG(revenue) / SUM(AGG(revenue)) OVER ()", {"beverage": round(1 / 3, 6), "jaffle": round(2 / 3, 6)}),
        (f"({SHARE}) * 100 + 1", {"beverage": 21.0, "jaffle": 81.0}),
        ("AGG(qty_total) / SUM(AGG(line_sales)) OVER ()", {"beverage": 0.12, "jaffle": 0.12}),
        ("AGG(line_sales) - LAG(AGG(line_sales), 1) OVER (ORDER BY products.type)", {"beverage": None, "jaffle": 15.0}),
        ("AGG(qty_total) / SUM(AGG(qty_total)) OVER ()", {"beverage": 0.5, "jaffle": 0.5}),
    ], ids=["share", "inline-share", "scaled-window", "rank-plus-zero", "revenue-share", "nested", "local-over-joined",
            "lag-change", "regression-local"])
    async def test_a_composite_around_a_window(self, engine: SlayerQueryEngine, item: str, expected: dict) -> None:
        assert _by(await _sql(engine, _grouped(f"{item} AS v"))) == expected

    async def test_grouped_by_a_local_dimension(self, engine: SlayerQueryEngine) -> None:
        assert _by(await _sql(engine, _grouped(f"{SHARE} AS v", key="sku"))) == {"a": 0.8, "b": 0.2}

    async def test_the_metric_and_its_share_as_two_columns(self, engine: SlayerQueryEngine) -> None:
        resp = await _sql(engine, _grouped(f"AGG(line_sales) AS m, {SHARE} AS v"))
        assert _by(resp, value="m") == {"beverage": 5.0, "jaffle": 20.0}
        assert _by(resp) == {"beverage": 0.2, "jaffle": 0.8}

    async def test_ordered_by_the_share_not_selected(self, engine: SlayerQueryEngine) -> None:
        resp = await _sql(engine, _grouped("AGG(qty_total) AS q", tail=f" ORDER BY {SHARE} DESC"))
        assert [row["type"] for row in resp.data] == ["jaffle", "beverage"]
        assert set(resp.data[0]) == {"type", "q"}

    async def test_ordered_by_the_shares_alias(self, engine: SlayerQueryEngine) -> None:
        resp = await _sql(engine, _grouped(f"{SHARE} AS share", tail=" ORDER BY share DESC"))
        assert [row["type"] for row in resp.data] == ["jaffle", "beverage"]

    async def test_qualified_by_the_shares_alias(self, engine: SlayerQueryEngine) -> None:
        resp = await _sql(engine, _grouped(f"{SHARE} AS share", tail=" QUALIFY share > 0.5"))
        assert _by(resp, value="share") == {"jaffle": 0.8}

    async def test_qualified_by_the_share_not_selected(self, engine: SlayerQueryEngine) -> None:
        resp = await _sql(engine, _grouped("AGG(qty_total) AS q", tail=f" QUALIFY {SHARE} > 0.5"))
        assert _by(resp, value="q") == {"jaffle": 3.0}

    @pytest.mark.parametrize(("items", "expected"), [
        ("SUM(AGG(line_sales)) OVER () AS v", [{"v": 25.0}]),
        (f"{SHARE} AS v", [{"v": 1.0}]),
        ("AGG(line_sales) AS m, SUM(AGG(line_sales)) OVER () AS v", [{"m": 25.0, "v": 25.0}]),
    ], ids=["window", "share", "metric-and-window"])
    async def test_no_dimensions(self, engine: SlayerQueryEngine, items: str, expected: list) -> None:
        resp = await _sql(engine, f"SELECT {items} FROM test.items")
        assert [{k: _num(v) for k, v in row.items()} for row in resp.data] == expected


class TestNoDimensionGates:
    """Task 1.2: the window returns what the metric it totals returns, row for row."""

    @pytest.mark.parametrize(("source", "where"), [
        ("items", " WHERE qty > 1"), ("items", " WHERE qty > 100"), ("big_items", ""),
    ], ids=["matching-row-filter", "non-matching-row-filter", "filtered-population"])
    async def test_a_gated_window_matches_its_metric(self, engine: SlayerQueryEngine, source: str, where: str) -> None:
        metric = await _sql(engine, f"SELECT AGG(line_sales) AS v FROM test.{source}{where}")
        window = await _sql(engine, f"SELECT SUM(AGG(line_sales)) OVER () AS v FROM test.{source}{where}")
        assert [_num(r["v"]) for r in window.data] == [_num(r["v"]) for r in metric.data]


def _attached(name: str = "0__unit_price_sum") -> AttachedKey:
    return AttachedKey(attach=name)


def _plus_one(key: ValueKey) -> ArithmeticKey:
    return ArithmeticKey(op="+", operands=(key, LiteralKey(value=Decimal(1))))


def _total(key: ValueKey) -> WindowKey:
    return WindowKey(function="sum", args=(key,))


def _phase(key: ValueKey, *, position: ReadPosition, dims: frozenset = frozenset()) -> Phase:
    registry = ValueRegistry(typing=SHOP_TYPING, dims=dims)
    return registry.get(registry.intern(key=key, declared_name="x", position=position)).phase


class TestReadPositionRule:
    """Task 1.3: a slot's phase is its term's at its read position."""

    @pytest.mark.parametrize(("key", "position", "expected"), [
        (_plus_one(_attached()), AFTER, Phase.AGGREGATE),
        (_total(_attached()), AFTER, Phase.POST),
        (ArithmeticKey(op="/", operands=(_attached(), _total(_attached()))), AFTER, Phase.POST),
        (_attached(), AFTER, Phase.ROW),
        (_attached(), PER_ROW, Phase.ROW),
        (_plus_one(_attached()), PER_ROW, Phase.ROW),
    ], ids=["composite-after", "window-after", "share-after", "bare-after", "bare-per-row", "composite-per-row"])
    def test_phase_at_position(self, key: ValueKey, position: ReadPosition, expected: Phase) -> None:
        assert _phase(key, position=position) is expected

    def test_a_row_attached_dimension_as_a_window_key_stays_row_level(self) -> None:
        dim = _attached("0__dim")
        window = WindowKey(function="rank", partition=(dim,), order=(FieldKey(path=(), leaf="status"),))
        assert _phase(window, position=AFTER, dims=frozenset({dim})) is Phase.ROW
        assert _phase(window, position=AFTER) is Phase.POST

    def test_a_subtree_equal_to_a_dimension_keeps_its_own_phase(self) -> None:
        dim = _plus_one(_attached("0__dim"))
        doubled = ArithmeticKey(op="*", operands=(dim, LiteralKey(value=Decimal(2))))
        assert _phase(doubled, position=AFTER, dims=frozenset({dim})) is Phase.ROW
        assert _phase(doubled, position=AFTER) is Phase.AGGREGATE

    def test_intern_takes_no_phase(self) -> None:
        registry = ValueRegistry(typing=SHOP_TYPING)
        key = _attached()
        with pytest.raises(TypeError):
            registry.intern(key=key, declared_name="x", position=PER_ROW, phase=Phase.ROW)  # type: ignore[call-arg]

    def test_a_hidden_window_inherits_the_metrics_position(self) -> None:
        share = ArithmeticKey(op="/", operands=(_attached(), _total(_attached())))
        plan = ProjectionPlanner().plan(
            metrics=[DeclaredMetric(bound=BoundExpr(value_key=share), declared_name="s", public_name="s")],
            filters=[], filter_positions=[], order=[], typing=SHOP_TYPING)
        for key, expected in ((share, Phase.POST), (_total(_attached()), Phase.POST), (_attached(), Phase.ROW)):
            found = plan.registry.find_by_key(key)
            assert found is not None
            assert plan.registry.get(found).phase is expected

    def test_a_coordinate_edge_reads_per_row(self) -> None:
        """A transform's partition key is read at its cells, per row."""
        partition = _plus_one(_attached("0__dim"))
        ranked = TransformKey(op="rank", input=AggregateKey(source=FieldKey(path=(), leaf="amount"), agg="sum"),
                              descending=(True,), partition_keys=Grain.of([partition]))
        plan = ProjectionPlanner().plan(
            metrics=[DeclaredMetric(bound=BoundExpr(value_key=ranked), declared_name="r", public_name="r")],
            filters=[], filter_positions=[], order=[], typing=SHOP_TYPING)
        found = plan.registry.find_by_key(partition)
        assert found is not None
        assert plan.registry.get(found).phase is Phase.ROW


class _Planned(Exception):
    pass


class _Capture(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    planned: list[PlannedQuery] = []

    @property
    def root(self) -> PlannedQuery:
        return self.planned[-1]


@pytest.fixture
def capture(monkeypatch: pytest.MonkeyPatch) -> _Capture:
    """Stops each statement once planned, keeping its plans."""
    cap = _Capture()
    real = query_engine_module.plan_stages

    def spy(*, queries, bundle):
        cap.planned = list(real(queries=queries, bundle=bundle))
        raise _Planned

    monkeypatch.setattr(query_engine_module, "plan_stages", spy)
    return cap


async def _plan(engine: SlayerQueryEngine, capture: _Capture, body: dict[str, Any]) -> PlannedQuery:
    with pytest.raises(_Planned):
        await _json(engine, body)
    return capture.root


def _placement(slot: ValueSlot) -> tuple[Phase, Any]:
    assert slot.stage is not None
    return slot.phase, slot.stage.kind


def _public(plan: PlannedQuery, alias: str) -> ValueSlot:
    return next(s for s in plan.slots if alias in s.public_aliases)


def _hidden(plan: PlannedQuery, kind: type) -> Iterator[ValueSlot]:
    return (s for s in plan.slots if s.hidden and isinstance(s.key, kind))


def _twin(text: str) -> str:
    return text.replace("items.unit_price", "items.qty")


class TestPlanShape:
    """Task 1.4: the join-crossing plan places each composite and window as its local twin's plan does."""

    @pytest.mark.parametrize("metric", [JSON_SHARE, JSON_WINDOW, f"({JSON_SHARE}) * 100 + 1"],
                             ids=["share", "window", "nested"])
    async def test_a_selected_composite_or_window(self, engine: SlayerQueryEngine, capture: _Capture,
                                                  metric: str) -> None:
        plans = []
        for text in (metric, _twin(metric)):
            plans.append(await _plan(engine, capture, {
                "population": "items", "dimensions": [BY_TYPE], "metrics": [{"metric": text, "alias": "v"}]}))
        joined, local = plans
        assert _placement(_public(joined, "v")) == _placement(_public(local, "v"))
        windows = [[_placement(s) for s in p.slots if isinstance(s.key, WindowKey)] for p in plans]
        assert windows[0] == windows[1]
        assert windows[0]
        assert windows[0][0][0] is Phase.POST

    async def test_a_hidden_order_key(self, engine: SlayerQueryEngine, capture: _Capture) -> None:
        plans = []
        for text in (JSON_SHARE, _twin(JSON_SHARE)):
            plans.append(await _plan(engine, capture, {
                "population": "items", "dimensions": [BY_TYPE], "metrics": [{"metric": "sum(items.qty)", "alias": "q"}],
                "order": [{"field": text, "direction": "desc"}]}))
        joined, local = ([_placement(s) for s in _hidden(p, ArithmeticKey)] for p in plans)
        assert joined == local
        assert joined
        assert joined[0][0] is Phase.POST


class TestMeasureFilters:
    """Task 1.5: a metric-typed filter over a window, a share or an attached aggregate."""

    @pytest.mark.parametrize(("predicate", "expected"), [
        (f"{JSON_WINDOW} > 20", {"beverage", "jaffle"}),
        (f"{JSON_WINDOW} > 30", set()),
        (f"{JSON_SHARE} > 0.5", {"jaffle"}),
        ("sum(items.unit_price) > 10", {"jaffle"}),
    ], ids=["window-passes", "window-fails", "share", "attached-aggregate"])
    async def test_the_filtered_rows(self, engine: SlayerQueryEngine, predicate: str, expected: set) -> None:
        resp = await _json(engine, {"population": "items", "dimensions": [BY_TYPE],
                                    "metrics": [{"metric": "sum(items.qty)", "alias": "q"}], "filters": [predicate]})
        assert {row["type"] for row in resp.data} == expected

    @pytest.mark.parametrize(("predicate", "twin", "mask_phase", "window_phases"), [
        (f"{JSON_WINDOW} > 20", "SUM(sum(items.qty)) OVER () > 5", Phase.POST, [Phase.POST]),
        (f"{JSON_SHARE} > 0.5", "count(items.id) / SUM(count(items.id)) OVER () > 0.5", Phase.POST, [Phase.POST]),
        ("sum(items.unit_price) > 10", "count(items.id) > 1", Phase.AGGREGATE, []),
    ], ids=["window", "share", "attached-aggregate"])
    async def test_the_mask_is_placed_as_its_local_twins(
        self, engine: SlayerQueryEngine, capture: _Capture, predicate: str, twin: str, mask_phase: Phase,
        window_phases: list,
    ) -> None:
        masks = []
        for text in (predicate, twin):
            plan = await _plan(engine, capture, {
                "population": "items", "dimensions": [BY_TYPE],
                "metrics": [{"metric": "sum(items.qty)", "alias": "q"}], "filters": [text]})
            by_id = {s.id: s for s in plan.slots}
            [mask] = plan.masks
            masks.append((mask.typing, by_id[mask.slot_id].phase,
                          [s.phase for s in plan.slots if isinstance(s.key, WindowKey)]))
        assert masks[0] == masks[1]
        assert masks[0][1:] == (mask_phase, window_phases)


class TestResponseAttributes:
    """Task 1.6: a labelled share or window is reported as a metric."""

    @pytest.mark.parametrize("metric", [JSON_SHARE, JSON_WINDOW], ids=["share", "window"])
    async def test_reported_under_metrics(self, engine: SlayerQueryEngine, metric: str) -> None:
        resp = await _json(engine, {"population": "items", "dimensions": [BY_TYPE],
                                    "metrics": [{"metric": metric, "alias": "v", "label": "Value"}]})
        assert "v" in resp.attributes.metrics
        assert "v" not in resp.attributes.dimensions


class TestOtherDoors:
    """Task 1.7."""

    @pytest.mark.parametrize("metric", [JSON_SHARE, "items.line_share"], ids=["json-query", "saved-metric"])
    async def test_the_share(self, engine: SlayerQueryEngine, metric: str) -> None:
        resp = await _json(engine, {"population": "items", "dimensions": [BY_TYPE],
                                    "metrics": [{"metric": metric, "alias": "v"}]})
        assert _by(resp) == {"beverage": 0.2, "jaffle": 0.8}


ROW_ATTACHED_DIM = {"field": "sum(items.qty, partition_by=products.type)", "alias": "g"}


class TestAttachedTogether:
    """Task 1.8. The OVER spelling of a window keyed by an aggregate-valued dimension is DEV-2766."""

    async def test_a_transform_partitioned_by_a_row_attached_dimension(self, engine: SlayerQueryEngine) -> None:
        resp = await _json(engine, {"population": "items", "dimensions": [BY_TYPE, ROW_ATTACHED_DIM], "metrics": [
            {"metric": "rank(sum(items.unit_price), direction='desc', partition_by="
                       "sum(items.qty, partition_by=products.type))", "alias": "v"}]})
        assert _by(resp) == {"beverage": 2.0, "jaffle": 1.0}
        assert _by(resp, value="g") == {"beverage": 3.0, "jaffle": 3.0}

    async def test_a_share_beside_a_row_attached_dimension(self, engine: SlayerQueryEngine) -> None:
        resp = await _json(engine, {"population": "items", "dimensions": [BY_TYPE, ROW_ATTACHED_DIM],
                                    "metrics": [{"metric": JSON_SHARE, "alias": "v"}]})
        assert _by(resp) == {"beverage": 0.2, "jaffle": 0.8}

    async def test_a_measure_level_window_keeps_its_classification_across_attaching(
        self, engine: SlayerQueryEngine, capture: _Capture,
    ) -> None:
        plan = await _plan(engine, capture, {"population": "items", "dimensions": [BY_TYPE],
                                             "metrics": [{"metric": JSON_WINDOW, "alias": "v"}]})
        originals = {sub.placeholder: sub.original_key for a in plan.regroup_attach_plans for sub in a.substitutions}
        [window] = [s.key for s in plan.slots if isinstance(s.key, WindowKey)]
        assert any(isinstance(p, AttachedKey) for p in window.args)
        written = substitute_value_keys(window, originals)
        assert written != window
        assert isinstance(written, WindowKey)
        assert not written.row_level
        assert is_transform(written)
        assert written.anchor == window.anchor
