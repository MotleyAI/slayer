"""Facts the statement memo serves: built once inside a scope, never outside one, never for a copied dataset, and
equal to a fresh computation, records included."""

from __future__ import annotations

import sys
import uuid
from collections import Counter
from collections.abc import Callable
from typing import Any

import pytest

from slayer.core import models, source_names
from slayer.core import relationship_walker as rw
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import VariableError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine import plan, reference_closure
from slayer.engine.reference_closure import _definition_fragments, _fragment_paths
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql import naming, zoned_reads
from slayer.sql.minted_columns import collecting_minted

LAYERS = {"as_of": "2025-06-30"}


def _wide() -> SlayerDataset:
    return SlayerDataset(
        name="wide", source="wide", data_source="ds", primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="seen", datatype=DataType.DATE),
            DatasetField(name="tags", datatype=DataType.ARRAY, element_type=DataType.STRING),
            DatasetField(name="c0", datatype=DataType.FLOAT, expression="raw_c0"),
            DatasetField(name="run0", datatype=DataType.FLOAT, expression="sum(c0) OVER (ORDER BY seen)"),
            DatasetField(name="run1", datatype=DataType.FLOAT, expression="sum(id) OVER (ORDER BY seen)"),
        ],
    )


def _count_reads(monkeypatch: pytest.MonkeyPatch, cls: type, name: str) -> Counter[str]:
    out: Counter[str] = Counter()
    prop = getattr(cls, name)

    def getter(obj: Any) -> Any:
        out[name] += 1
        return prop.fget(obj)
    monkeypatch.setattr(cls, name, property(getter))
    return out


def _calls(monkeypatch: pytest.MonkeyPatch, module: Any, name: str) -> Counter[str]:
    """Counts calls of ``module.name`` through every ``slayer`` module's binding of it."""
    out: Counter[str] = Counter()
    original = getattr(module, name)

    def counting(*args: Any, **kwargs: Any) -> Any:
        out[name] += 1
        return original(*args, **kwargs)
    for mod_name, mod in list(sys.modules.items()):
        if mod_name.startswith("slayer") and mod is not None:
            for attr, value in list(vars(mod).items()):
                if value is original:
                    monkeypatch.setattr(mod, attr, counting)
    return out


# --------------------------------------------------------------------------- the dataset map


def test_datasets_by_name_is_fresh_and_built_once_in_scope(monkeypatch: pytest.MonkeyPatch) -> None:
    wide = _wide()
    bundle = ResolvedSourceBundle(dialect="duckdb", population=wide, referenced_datasets=[wide])
    expected = bundle.datasets_by_name
    builds = _calls(monkeypatch, rw, "with_list_children")
    with rw.relationship_graph_memo():
        first = bundle.datasets_by_name
        first.clear()
        second = bundle.datasets_by_name
        third = bundle.datasets_by_name
    assert second is not third
    assert list(second) == list(expected)
    assert all(a is b for a, b in zip(second.values(), third.values(), strict=True))
    assert builds["with_list_children"] == 1


def test_datasets_by_name_unmemoised_outside_a_scope(monkeypatch: pytest.MonkeyPatch) -> None:
    wide = _wide()
    bundle = ResolvedSourceBundle(dialect="duckdb", population=wide, referenced_datasets=[wide])
    builds = _calls(monkeypatch, rw, "with_list_children")
    bundle.datasets_by_name
    bundle.datasets_by_name
    assert builds["with_list_children"] == 2


def test_list_children_index_their_universe_once(monkeypatch: pytest.MonkeyPatch) -> None:
    lists = SlayerDataset(
        name="lists", source="lists", data_source="ds", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), *(
            DatasetField(name=f"l{i}", datatype=DataType.ARRAY, element_type=DataType.STRING) for i in range(3))],
    )
    indexes = _calls(monkeypatch, rw, "_held_children")
    with rw.relationship_graph_memo():
        universe = rw.list_universe({"lists": lists})
    assert len(universe) == 4
    assert indexes["_held_children"] == 1


def test_a_rerooted_bundle_misses() -> None:
    wide = _wide()
    other = SlayerDataset(name="other", source="other", data_source="ds",
                          fields=[DatasetField(name="id", datatype=DataType.INTEGER)])
    bundle = ResolvedSourceBundle(dialect="duckdb", population=wide, referenced_datasets=[wide])
    with rw.relationship_graph_memo():
        assert "other" not in bundle.datasets_by_name
        assert "other" in bundle.rerooted(other).datasets_by_name


# --------------------------------------------------------------------------- field indexes


FieldFact = Callable[[SlayerDataset], Any]

_FACTS: dict[str, FieldFact] = {
    "declared_columns": models.declared_columns,
    "field_for_column": lambda d: zoned_reads.field_for_column(d, "raw_c0"),
    "default_time_dimension": lambda d: d.effective_default_time_dimension,
}


@pytest.mark.parametrize("fact", sorted(_FACTS))
def test_a_field_fact_scans_once_in_scope(monkeypatch: pytest.MonkeyPatch, fact: str) -> None:
    wide = _wide()
    reads = _count_reads(monkeypatch, DatasetField, "is_base")
    axis = _count_reads(monkeypatch, DatasetField, "axis_candidate")
    with rw.relationship_graph_memo():
        results = [_FACTS[fact](wide) for _ in range(4)]
    assert reads["is_base"] + axis["axis_candidate"] <= len(wide.fields)
    assert all(r == results[0] for r in results)


@pytest.mark.parametrize("fact", sorted(_FACTS))
def test_a_field_fact_equals_a_fresh_one(fact: str) -> None:
    wide = _wide()
    fresh = _FACTS[fact](wide)
    with rw.relationship_graph_memo():
        _FACTS[fact](wide)
        assert _FACTS[fact](wide) == fresh


@pytest.mark.parametrize("fact", sorted(_FACTS))
def test_a_field_fact_unmemoised_outside_a_scope(monkeypatch: pytest.MonkeyPatch, fact: str) -> None:
    wide = _wide()
    _FACTS[fact](wide)
    reads = _count_reads(monkeypatch, DatasetField, "is_base")
    axis = _count_reads(monkeypatch, DatasetField, "axis_candidate")
    _FACTS[fact](wide)
    _FACTS[fact](wide)
    once = reads["is_base"] + axis["axis_candidate"]
    assert once > 0
    reads.clear()
    axis.clear()
    _FACTS[fact](wide)
    assert 2 * (reads["is_base"] + axis["axis_candidate"]) == once


def test_a_copied_dataset_misses() -> None:
    wide = _wide()
    copied = wide.model_copy(update={"fields": [*wide.fields, DatasetField(name="later", datatype=DataType.DATE),
                                                DatasetField(name="c1", datatype=DataType.FLOAT, expression="raw_c0")]})
    with rw.relationship_graph_memo():
        before = (models.declared_columns(wide), wide.effective_default_time_dimension)
        after = (models.declared_columns(copied), copied.effective_default_time_dimension)
    assert before == ({"id", "seen", "tags", "c0", "raw_c0", "run0", "run1"}, "seen")
    assert after[0] == before[0] | {"later", "c1"}
    assert after[1] is None


def test_an_edited_declared_columns_does_not_reach_the_next_read() -> None:
    wide = _wide()
    with rw.relationship_graph_memo():
        models.declared_columns(wide).add("intruder")
        assert "intruder" not in models.declared_columns(wide)


def test_a_windowed_name_hit_records_its_mint(monkeypatch: pytest.MonkeyPatch) -> None:
    plain = _wide()
    wide = plain.model_copy(update={"fields": [
        f.with_native(f"SUM({f.name}) OVER (ORDER BY seen)", windowed=True) if f.name in {"run0", "run1"} else f
        for f in plain.fields]})
    assert [f.name for f in wide.fields if f.windowed] == ["run0", "run1"]
    with collecting_minted() as fresh:
        expected = naming.windowed_column("run1", dataset=wide)
    mints = _calls(monkeypatch, naming, "_windowed_name")
    with rw.relationship_graph_memo():
        with collecting_minted() as first:
            assert naming.windowed_column("run1", dataset=wide) == expected
        with collecting_minted() as second:
            assert naming.windowed_column("run1", dataset=wide) == expected
            assert naming.windowed_column("run0", dataset=wide) != expected
    assert set(first) == set(fresh) == {expected}
    assert expected in second
    assert mints["_windowed_name"] <= 2


# --------------------------------------------------------------------------- source text scans


def _query_text() -> str:
    tag = uuid.uuid4().hex
    return f"SELECT \"a {tag}\" FROM t WHERE x = 'b {tag}'"


def test_outside_quotes_hit_skips_the_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    text = _query_text()
    expected = source_names.outside_quotes(text, read="duckdb")
    spans = _calls(monkeypatch, source_names, "_span_end")
    assert source_names.outside_quotes(text, read="duckdb") == expected
    assert spans["_span_end"] == 0


def test_outside_quotes_keys_on_strings_and_dialect() -> None:
    text = _query_text()
    keep = source_names.outside_quotes(text, read="duckdb")
    drop = source_names.outside_quotes(text, read="duckdb", strings=True)
    assert keep != drop
    assert source_names.outside_quotes(text, read="duckdb") == keep
    assert source_names.outside_quotes(text, read="duckdb", strings=True) == drop
    backticked = f"SELECT `a {uuid.uuid4().hex}` FROM t"
    assert source_names.outside_quotes(backticked, read="duckdb") != source_names.outside_quotes(backticked, read="mysql")


@pytest.mark.parametrize(("others", "rescans"), [(15, False), (16, True)])
def test_outside_quotes_keeps_sixteen_texts(monkeypatch: pytest.MonkeyPatch, others: int, rescans: bool) -> None:
    text = _query_text()
    source_names.outside_quotes(text, read="duckdb")
    for _ in range(others):
        source_names.outside_quotes(_query_text(), read="duckdb")
    spans = _calls(monkeypatch, source_names, "_span_end")
    source_names.outside_quotes(text, read="duckdb")
    assert (spans["_span_end"] > 0) is rescans


def test_looks_like_query_hit_skips_the_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    text = _query_text()
    expected = source_names.looks_like_query(text, read="duckdb")
    spans = _calls(monkeypatch, source_names, "_span_end")
    assert source_names.looks_like_query(text, read="duckdb") is expected
    assert spans["_span_end"] == 0


def test_looks_like_query_keys_on_dialect() -> None:
    name = f"`My {uuid.uuid4().hex}`"
    assert source_names.looks_like_query(name, read="mysql") is False
    assert source_names.looks_like_query(name, read="duckdb") is True
    assert source_names.looks_like_query(name, read="mysql") is False


# --------------------------------------------------------------------------- binding


def _bindable() -> SlayerDataset:
    return SlayerDataset(
        name="b", data_source="ds", source="SELECT * FROM t WHERE d <= '{as_of}'",
        fields=[DatasetField(name="c", datatype=DataType.FLOAT),
                DatasetField(name="x", datatype=DataType.FLOAT, expression="c * {k}")],
    )


def _bundle(dataset: SlayerDataset, *, ds_type: str, dialect: str) -> ResolvedSourceBundle:
    return ResolvedSourceBundle(dialect=dialect, datasource_type=ds_type, referenced_datasets=[dataset])


@pytest.fixture
def binds(monkeypatch: pytest.MonkeyPatch) -> Counter[str]:
    return _calls(monkeypatch, plan, "substitute_dataset_sql_surfaces")


def test_a_rebind_in_scope_hits_across_bundle_copies(binds: Counter[str]) -> None:
    dataset = _bindable()
    bundle = _bundle(dataset, ds_type="duckdb", dialect="duckdb")
    fresh = plan.bind_dataset(dataset, layers=LAYERS, bundle=bundle, strict_mode_b=False)
    binds.clear()
    with rw.relationship_graph_memo():
        first = plan.bind_dataset(dataset, layers=LAYERS, bundle=bundle, strict_mode_b=False)
        again = plan.bind_dataset(dataset, layers=dict(LAYERS), bundle=bundle.model_copy(update={"time_zone": "UTC"}),
                                  strict_mode_b=False)
    assert binds["substitute_dataset_sql_surfaces"] == 1
    assert first.model_dump() == again.model_dump() == fresh.model_dump()


def test_strict_and_lenient_binds_do_not_share_an_entry() -> None:
    dataset = _bindable()
    bundle = _bundle(dataset, ds_type="duckdb", dialect="duckdb")
    with rw.relationship_graph_memo():
        lenient = plan.bind_dataset(dataset, layers=LAYERS, bundle=bundle, strict_mode_b=False)
        with pytest.raises(VariableError):
            plan.bind_dataset(dataset, layers=LAYERS, bundle=bundle, strict_mode_b=True)
    assert lenient.get_field("x") is not None


def test_other_layers_do_not_share_an_entry() -> None:
    dataset = _bindable()
    bundle = _bundle(dataset, ds_type="duckdb", dialect="duckdb")
    with rw.relationship_graph_memo():
        june = plan.bind_dataset(dataset, layers=LAYERS, bundle=bundle, strict_mode_b=False)
        july = plan.bind_dataset(dataset, layers={"as_of": "2025-07-31"}, bundle=bundle, strict_mode_b=False)
    assert "2025-06-30" in (june.source or "")
    assert "2025-07-31" in (july.source or "")


@pytest.mark.parametrize(("one", "other"), [
    (("duckdb", "duckdb"), ("postgres", "postgres")),
    (("mysql", "mysql"), ("mariadb", "mysql")),
])
def test_datasource_types_do_not_share_an_entry(
    binds: Counter[str], one: tuple[str, str], other: tuple[str, str],
) -> None:
    dataset = _bindable()
    first = _bundle(dataset, ds_type=one[0], dialect=one[1])
    second = _bundle(dataset, ds_type=other[0], dialect=other[1])
    with rw.relationship_graph_memo():
        plan.bind_dataset(dataset, layers=LAYERS, bundle=first, strict_mode_b=False)
        plan.bind_dataset(dataset, layers=LAYERS, bundle=second, strict_mode_b=False)
        plan.bind_dataset(dataset, layers=LAYERS, bundle=first, strict_mode_b=False)
    assert binds["substitute_dataset_sql_surfaces"] == 2


# --------------------------------------------------------------------------- derived-reference expansion


def _closure_bundle() -> tuple[SlayerDataset, ResolvedSourceBundle]:
    customers = SlayerDataset(
        name="customers", source="customers", data_source="ds", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="region", datatype=DataType.STRING)],
    )
    orders = SlayerDataset(
        name="orders", source="orders", data_source="ds", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="cust_region", datatype=DataType.STRING, expression="customers.region"),
                DatasetField(name="east_region", datatype=DataType.STRING, expression="customers.region",
                             filter="customers.region = 'EAST'")],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)],
    )
    return orders, ResolvedSourceBundle(dialect="postgres", population=orders, referenced_datasets=[orders, customers])


def _paths(orders: SlayerDataset, bundle: ResolvedSourceBundle, *, sql: str = "orders.cust_region",
           owner_path: tuple[str, ...] = ()) -> Any:
    return _fragment_paths(sql=sql, dataset=orders, owner_path=owner_path, anchor_relation="orders", bundle=bundle,
                           cache=None)


@pytest.fixture
def expansions(monkeypatch: pytest.MonkeyPatch) -> Counter[str]:
    return _calls(monkeypatch, reference_closure, "expand_derived_refs_sync")


def test_an_expansion_hit_replays_its_paths_and_traversals(expansions: Counter[str]) -> None:
    orders, bundle = _closure_bundle()
    with rw.observe_traversals() as fresh_sink:
        fresh = _paths(orders, bundle)
    assert fresh is not None
    assert fresh[0]
    expansions.clear()
    with rw.relationship_graph_memo():
        _paths(orders, bundle)
        with rw.observe_traversals() as hit_sink:
            hit = _paths(orders, bundle)
    assert expansions["expand_derived_refs_sync"] == 1
    assert hit == fresh
    assert dict(hit_sink) == dict(fresh_sink)


def test_two_owner_paths_do_not_share_an_expansion(expansions: Counter[str]) -> None:
    orders, bundle = _closure_bundle()
    with rw.relationship_graph_memo():
        local = _paths(orders, bundle)
        prefixed = _paths(orders, bundle, owner_path=("orders_hop",))
    assert expansions["expand_derived_refs_sync"] == 2
    assert local != prefixed


def test_a_filter_and_a_definition_do_not_share_an_expansion(expansions: Counter[str]) -> None:
    orders, bundle = _closure_bundle()
    field = orders.get_field("east_region")
    assert field is not None
    fragments = _definition_fragments(field)
    assert len(fragments) == 2
    fresh = [_paths(orders, bundle, sql=f) for f in fragments]
    expansions.clear()
    with rw.relationship_graph_memo():
        first = [_paths(orders, bundle, sql=f) for f in fragments]
        again = [_paths(orders, bundle, sql=f) for f in fragments]
    assert expansions["expand_derived_refs_sync"] == 2
    assert first == again == fresh


def test_no_expansion_memo_outside_a_scope(expansions: Counter[str]) -> None:
    orders, bundle = _closure_bundle()
    _paths(orders, bundle)
    _paths(orders, bundle)
    assert expansions["expand_derived_refs_sync"] == 2
