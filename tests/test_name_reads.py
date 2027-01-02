"""The record of a reference that resolved to a metric or to a metric entry's alias: written by the binder, and by
the two steps that replace a name before binding."""

from __future__ import annotations

from slayer.core.enums import DataType
from slayer.core.keys import AggregateKey, FieldKey
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import ReplacedName, SlayerQuery
from slayer.core.scope import DatasetScope
from slayer.core.semantic_model import ModelScopedMetric
from slayer.core.syntax import parse_expr
from slayer.engine.binding import QueryNames, bind_expr, bind_time_dimension, collect_name_reads
from slayer.engine.legacy_references import AnchorNames, Conversions, convert_query
from slayer.engine.model_scoped import ModelScope, expand_model_scoped
from slayer.ir.bound import NameKind, NameRead
from slayer.ir.variables import apply_variables_to_query
from slayer.ir.source_bundle import ResolvedSourceBundle


def _orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders", data_source="prod", source="orders", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="amount", datatype=DataType.FLOAT),
                DatasetField(name="status", datatype=DataType.STRING),
                DatasetField(name="created_at", datatype=DataType.DATETIME)],
        metrics=[DatasetMetric(name="revenue", expression="sum(amount)"),
                 DatasetMetric(name="doubled", expression="revenue * 2")],
    )


def _reads(text: str, *, names: QueryNames | None = None) -> list[NameRead]:
    orders = _orders()
    with collect_name_reads() as reads:
        bind_expr(parsed=parse_expr(text), scope=DatasetScope(population=orders), names=names,
                  bundle=ResolvedSourceBundle(dialect="postgres", population=orders, referenced_datasets=[]))
    return reads


def _shown(reads: list[NameRead]) -> list[tuple[str, NameKind]]:
    return [(r.spelling, r.kind) for r in reads]


def test_a_saved_metric_is_noted_as_written_with_its_key() -> None:
    [read] = _reads("orders.revenue")
    assert (read.spelling, read.kind) == ("orders.revenue", NameKind.DATASET_METRIC)
    assert isinstance(read.key, AggregateKey)
    assert read.key.agg == "sum"


def test_references_are_noted_in_written_order_and_fields_are_not() -> None:
    assert _shown(_reads('CASE WHEN "revenue" > amount THEN doubled ELSE 0 END')) == [
        ('"revenue"', NameKind.DATASET_METRIC), ("doubled", NameKind.DATASET_METRIC)]


def test_a_metric_read_inside_a_saved_metric_is_not_noted() -> None:
    assert _shown(_reads("doubled")) == [("doubled", NameKind.DATASET_METRIC)]


def test_a_written_aggregate_is_not_noted() -> None:
    assert _reads("sum(amount) + amount") == []


def test_a_metric_entrys_alias_is_noted_and_another_entrys_is_not() -> None:
    total = AggregateKey(agg="sum", source=FieldKey(leaf="amount"))
    names = QueryNames().with_entry(["total"], entry="the metric 'sum(amount)'", value=total, metric=True)
    names = names.with_entry(["s"], entry="the dimension 'status'", value=FieldKey(leaf="status"))
    reads = _reads("total + length(s)", names=names)
    assert [(r.spelling, r.kind, r.key) for r in reads] == [("total", NameKind.METRIC_ALIAS, total)]


def test_an_alias_shadowing_a_saved_metric_is_noted_as_an_alias() -> None:
    names = QueryNames().with_entry(["revenue"], entry="the metric 'count(*)'", metric=True,
                                    value=AggregateKey(agg="count", source=FieldKey(leaf="id")))
    assert _shown(_reads("revenue", names=names)) == [("revenue", NameKind.METRIC_ALIAS)]


def test_a_time_dimensions_reference_is_noted() -> None:
    orders = _orders()
    [td] = SlayerQuery.model_validate({"population": "orders", "time_dimensions": [
        {"field": "orders.revenue", "granularity": "month"}]}).time_dimensions or []
    with collect_name_reads() as reads:
        bind_time_dimension(td=td, scope=DatasetScope(population=orders),
                            bundle=ResolvedSourceBundle(dialect="postgres", population=orders, referenced_datasets=[]))
    assert _shown(reads) == [("orders.revenue", NameKind.DATASET_METRIC)]


def test_qualifying_a_root_relative_name_notes_the_spelling_it_replaced() -> None:
    query = SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["revenue", {"field": "CASE WHEN revenue > 1 THEN 1 ELSE 0 END",
                                                           "alias": "b"}, "orders.status"],
        "time_dimensions": [{"field": "created_at", "granularity": "month"}]})
    anchors = AnchorNames(names=frozenset({"orders"}), fields={"orders": frozenset({"amount", "status", "created_at"})},
                          metrics={"orders": frozenset({"revenue"})})
    converted = convert_query(query, anchors=anchors, conversions=Conversions(report=False))
    replaced = ReplacedName(written="revenue", text="orders.revenue")
    assert [d.field for d in converted.dimensions or []][:1] == ["orders.revenue"]
    assert [d.replaced for d in converted.dimensions or []] == [(replaced,), (replaced,), ()]
    assert [td.replaced for td in converted.time_dimensions or []] == [
        (ReplacedName(written="created_at", text="orders.created_at"),)]


def test_each_qualified_name_is_noted_by_its_occurrence_as_the_binder_spells_it() -> None:
    query = SlayerQuery.model_validate({"population": "orders", "dimensions": [
        {"field": "orders.revenue + revenue + AGG(revenue) + revenue", "alias": "a"}]})
    anchors = AnchorNames(names=frozenset({"orders"}), fields={"orders": frozenset({"amount"})},
                          metrics={"orders": frozenset({"revenue"})})
    [d] = convert_query(query, anchors=anchors, conversions=Conversions(report=False)).dimensions or []
    assert d.replaced == (ReplacedName(written="revenue", text="orders.revenue", occurrence=1),
                          ReplacedName(written="revenue", text="AGG(orders.revenue)"),
                          ReplacedName(written="revenue", text="orders.revenue", occurrence=2))


def test_expanding_a_model_scoped_name_notes_the_name_and_its_expression() -> None:
    scope = ModelScope([ModelScopedMetric(name="margin", semantic_model="shop", data_source="prod",
                                          expression="AGG(orders.revenue) / 2")])
    query = SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}],
        "dimensions": ["margin", {"field": "margin + 1", "alias": "m1"}, "orders.status"],
        "time_dimensions": [{"field": "margin", "granularity": "month"}]})
    expanded = expand_model_scoped(query, scope=scope)
    text = "AGG(orders.revenue) / 2"
    whole = ReplacedName(written="margin", text=text, model_metric=True, whole=True)
    assert [d.replaced for d in expanded.dimensions or []] == [
        (whole,), (whole.model_copy(update={"whole": False}),), ()]
    assert [td.replaced for td in expanded.time_dimensions or []] == [(whole,)]
    shadowed = query.model_copy(update={"metrics": [query.metrics[0].model_copy(update={"alias": "margin"})]})  # type: ignore[index]
    assert [d.replaced for d in expand_model_scoped(shadowed, scope=scope).dimensions or []][1:] == [(), ()]


def test_substituting_variables_keeps_the_names_and_reads_them_substituted() -> None:
    scope = ModelScope([ModelScopedMetric(name="scaled", semantic_model="shop", data_source="prod",
                                          expression="AGG(orders.revenue) * {scale}")])
    query = expand_model_scoped(SlayerQuery.model_validate({
        "population": "orders", "dimensions": [{"field": "scaled + 1", "alias": "s1"}],
        "time_dimensions": [{"field": "scaled", "granularity": "month", "date_range": ["{start}", "2024-12-31"]}]}),
        scope=scope)
    bound = apply_variables_to_query(query=query, variables={"scale": 2, "start": "2024-01-01"})
    text = "AGG(orders.revenue) * 2"
    assert [d.replaced for d in bound.dimensions or []] == [
        (ReplacedName(written="scaled", text=text, model_metric=True),)]
    assert [td.replaced for td in bound.time_dimensions or []] == [
        (ReplacedName(written="scaled", text=text, model_metric=True, whole=True),)]
