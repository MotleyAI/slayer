"""Save-time arity of derived fields / field filters.

A derived ``DatasetField.sql`` / ``DatasetField.filter`` reference that provably crosses a
fanning hop from its declaring dataset is rejected at save time
(``DerivedFieldFanningError``); an unproven hop warns and defers to the
query-time backstop; a provably to-one hop is silent; an unloaded
target is skipped (best-effort); an ambiguous one is rejected.

The query-time backstop for an aggregated unproven-hop field is pinned by
``tests/_duckdb_family_suite.py::SiblingProtectionChecks``
(unchanged by this change) — the remaining ADDED-requirement scenario.
"""
import warnings

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import DerivedFieldAmbiguousError, DerivedFieldFanningError, SlayerError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.cardinality import relationship_safety
from slayer.engine.field_dependency import validate_derived_fields
from slayer.engine.cardinality.relationship_safety import provably_fans
from slayer.storage.yaml_storage import YAMLStorage

from tests import _conditioned_fixtures as cf

DS = "ds"


def _storage(tmp_path) -> YAMLStorage:
    return YAMLStorage(base_dir=str(tmp_path))


def _line_items(*, extra: tuple[DatasetField, ...] = ()) -> SlayerDataset:
    """Target dataset: PK ``id``, non-unique ``order_id``, base ``qty``."""
    return SlayerDataset(
        name="line_items", data_source=DS, source="line_items",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="order_id", expression="order_id", datatype=DataType.INTEGER),
            DatasetField(name="qty", expression="qty", datatype=DataType.FLOAT),
            *extra,
        ], primary_key=['id'],
    )


def _orders(*, li_field: DatasetField, relationships: list[DatasetRelationship]) -> SlayerDataset:
    """Declaring dataset with a per-test derived field and relationship set."""
    return SlayerDataset(
        name="orders", data_source=DS, source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            li_field,
        ], primary_key=['id'],
        relationships=relationships,
    )


def _fanning_warnings(rec, *, field: str) -> list:
    """Recorded warnings whose message names ``field`` (the arity channel)."""
    return [w for w in rec if field in str(w.message)]


def _hop_warnings(rec, *, field: str, hop: str) -> list:
    """Recorded warnings naming both the field and the hop (the contract)."""
    return [w for w in rec if field in str(w.message) and hop in str(w.message)]


# --------------------------------------------------------------------------- #
# 1. provably_fans predicate (join_safety) — task 1.1.
# --------------------------------------------------------------------------- #


class TestProvablyFans:
    def test_declared_one_to_many_on_non_unique_target_fans(self) -> None:
        target = SlayerDataset(
            name="b", data_source=DS, source="b",
            fields=[DatasetField(name="grp", expression="grp", datatype=DataType.INTEGER)],
        )
        edge = DatasetRelationship(
            to="b", from_columns=["b_grp"], to_columns=["grp"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )
        assert provably_fans(edge=edge, target_dataset=target) is True

    def test_declared_many_to_many_fans(self) -> None:
        target = SlayerDataset(
            name="b", data_source=DS, source="b",
            fields=[DatasetField(name="grp", expression="grp", datatype=DataType.INTEGER)],
        )
        edge = DatasetRelationship(
            to="b", from_columns=["b_grp"], to_columns=["grp"],
            cardinality=RelationshipCardinality.MANY_TO_MANY,
        )
        assert provably_fans(edge=edge, target_dataset=target) is True

    def test_undeclared_hop_does_not_fan(self) -> None:
        # cardinality None (reverse-PK-covered forward hop): unproven, not fanning.
        target = _line_items()
        edge = DatasetRelationship(to="line_items", from_columns=["id"], to_columns=["order_id"])
        assert provably_fans(edge=edge, target_dataset=target) is False

    def test_declared_to_many_but_covers_unique_key_does_not_fan(self) -> None:
        # Proof beats a contradictory to-many declaration.
        target = _line_items()
        edge = DatasetRelationship(
            to="line_items", from_columns=["li_id"], to_columns=["id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )
        assert provably_fans(edge=edge, target_dataset=target) is False

    def test_many_to_one_does_not_fan(self) -> None:
        target = _line_items()
        edge = DatasetRelationship(
            to="line_items", from_columns=["li_id"], to_columns=["order_id"],
            cardinality=RelationshipCardinality.MANY_TO_ONE,
        )
        assert provably_fans(edge=edge, target_dataset=target) is False

    def test_exported_in_all(self) -> None:
        assert "provably_fans" in relationship_safety.__all__


# --------------------------------------------------------------------------- #
# 2. Provably fanning -> save-time rejection (ADDED requirement 1).
# --------------------------------------------------------------------------- #


async def test_sql_across_declared_one_to_many_rejected(tmp_path) -> None:
    storage = _storage(tmp_path)
    await storage.save_dataset(_line_items())
    orders = _orders(
        li_field=DatasetField(name="li_qty", expression="line_items.qty", datatype=DataType.FLOAT),
        relationships=[DatasetRelationship(
            to="line_items", from_columns=["id"], to_columns=["order_id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )],
    )
    with pytest.raises(DerivedFieldFanningError) as ei:
        await storage.save_dataset(orders)
    exc = ei.value
    assert isinstance(exc, ValueError)
    assert isinstance(exc, SlayerError)
    assert exc.field == "li_qty"
    assert exc.dataset == "orders"
    assert exc.hop == "line_items"
    assert exc.reference == "line_items.qty"
    msg = str(exc)
    assert "li_qty" in msg
    assert "line_items" in msg
    assert "line_items.qty" in msg  # the cross-dataset aggregate remedy spelling
    # The three remedy components the spec requires: aggregate, filter, or
    # declare a to-one cardinality / covering unique key.
    assert "aggregat" in msg.lower()
    assert "filter" in msg.lower()
    assert any(w in msg.lower() for w in ("cardinality", "unique"))


async def test_filter_across_declared_one_to_many_rejected(tmp_path) -> None:
    storage = _storage(tmp_path)
    await storage.save_dataset(_line_items())
    # Value SQL is host-local; only the filter crosses the fanning hop.
    orders = _orders(
        li_field=DatasetField(
            name="big_item", expression="amount", datatype=DataType.FLOAT,
            filter="line_items.qty >= 2",
        ),
        relationships=[DatasetRelationship(
            to="line_items", from_columns=["id"], to_columns=["order_id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )],
    )
    with pytest.raises(DerivedFieldFanningError) as ei:
        await storage.save_dataset(orders)
    exc = ei.value
    assert exc.field == "big_item"
    assert exc.hop == "line_items"
    assert exc.reference == "line_items.qty"
    msg = str(exc)
    assert "big_item" in msg
    assert "line_items" in msg
    assert "aggregat" in msg.lower()


async def test_host_prefixed_reference_rejected(tmp_path) -> None:
    storage = _storage(tmp_path)
    await storage.save_dataset(_line_items())
    orders = _orders(
        li_field=DatasetField(
            name="li_qty", expression="orders.line_items.qty", datatype=DataType.FLOAT,
        ),
        relationships=[DatasetRelationship(
            to="line_items", from_columns=["id"], to_columns=["order_id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )],
    )
    with pytest.raises(DerivedFieldFanningError) as ei:
        await storage.save_dataset(orders)
    assert ei.value.hop == "line_items"
    assert ei.value.reference == "orders.line_items.qty"


async def test_join_declared_on_peer_side_rejected(tmp_path) -> None:
    """The fanning edge is declared on the target as ``many_to_one``; from
    ``orders`` its reverse orientation is ``one_to_many``."""
    storage = _storage(tmp_path)
    line_items = SlayerDataset(
        name="line_items", data_source=DS, source="line_items",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="order_id", expression="order_id", datatype=DataType.INTEGER),
            DatasetField(name="qty", expression="qty", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(
            to="orders", from_columns=["order_id"], to_columns=["id"],
            cardinality=RelationshipCardinality.MANY_TO_ONE,
        )],
    )
    await storage.save_dataset(line_items)
    orders = _orders(
        li_field=DatasetField(name="li_qty", expression="line_items.qty", datatype=DataType.FLOAT),
        relationships=[],  # no relationship declared on orders — it resolves over the reverse edge
    )
    with pytest.raises(DerivedFieldFanningError) as ei:
        await storage.save_dataset(orders)
    assert ei.value.hop == "line_items"


async def test_multihop_fanning_then_unproven_rejected(tmp_path) -> None:
    storage = _storage(tmp_path)
    parts = SlayerDataset(
        name="parts", data_source=DS, source="parts",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="code", expression="code", datatype=DataType.STRING),  # non-unique
            DatasetField(name="pval", expression="pval", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    await storage.save_dataset(parts)
    # orders -> line_items fans; line_items -> parts is undeclared on a
    # non-unique target field (unproven). The fanning hop is first.
    line_items = _line_items(
        extra=(DatasetField(name="part_code", expression="part_code", datatype=DataType.STRING),),
    )
    line_items = line_items.model_copy(update={
        "relationships": [DatasetRelationship(
            to="parts", from_columns=["part_code"], to_columns=["code"],
        )],
    })
    await storage.save_dataset(line_items)
    orders = _orders(
        li_field=DatasetField(name="pv", expression="line_items.parts.pval", datatype=DataType.FLOAT),
        relationships=[DatasetRelationship(
            to="line_items", from_columns=["id"], to_columns=["order_id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )],
    )
    with pytest.raises(DerivedFieldFanningError) as ei:
        await storage.save_dataset(orders)
    assert ei.value.hop == "line_items"  # first fanning hop on the path


async def test_multihop_unproven_then_fanning_rejected(tmp_path) -> None:
    storage = _storage(tmp_path)
    addresses = SlayerDataset(
        name="addresses", data_source=DS, source="addresses",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="street", expression="street", datatype=DataType.STRING),
        ], primary_key=['id'],
    )
    await storage.save_dataset(addresses)
    # customers -> addresses fans; orders -> customers is unproven (region=region).
    customers = SlayerDataset(
        name="customers", data_source=DS, source="customers",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(
            to="addresses", from_columns=["id"], to_columns=["customer_id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )],
    )
    await storage.save_dataset(customers)
    orders = SlayerDataset(
        name="orders", data_source=DS, source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
            DatasetField(name="astreet", expression="customers.addresses.street", datatype=DataType.STRING),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="customers", from_columns=["region"], to_columns=["region"])],
    )
    with pytest.raises(DerivedFieldFanningError) as ei:
        await storage.save_dataset(orders)
    assert ei.value.hop == "addresses"  # first fanning hop on the path


# --------------------------------------------------------------------------- #
# 3. Provably to-one -> accepted silently (ADDED requirement 1).
# --------------------------------------------------------------------------- #


async def test_declared_many_to_one_accepted_silently(tmp_path) -> None:
    storage = _storage(tmp_path)
    customers = SlayerDataset(
        name="customers", data_source=DS, source="customers",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
        ], primary_key=['id'],
    )
    await storage.save_dataset(customers)
    orders = SlayerDataset(
        name="orders", data_source=DS, source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="cust_id", expression="cust_id", datatype=DataType.INTEGER),
            DatasetField(name="cust_region", expression="customers.region", datatype=DataType.STRING),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(
            to="customers", from_columns=["cust_id"], to_columns=["id"],
            cardinality=RelationshipCardinality.MANY_TO_ONE,
        )],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(orders)
    assert _fanning_warnings(rec, field="cust_region") == []
    assert await storage.get_dataset("orders", data_source=DS) is not None


async def test_proof_beats_contradictory_to_many_declaration(tmp_path) -> None:
    """Declared ``one_to_many`` but the target-side field covers the PK →
    provably to-one → accepted silently."""
    storage = _storage(tmp_path)
    await storage.save_dataset(_line_items())
    orders = SlayerDataset(
        name="orders", data_source=DS, source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="li_id", expression="li_id", datatype=DataType.INTEGER),
            DatasetField(name="item_qty", expression="line_items.qty", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(
            to="line_items", from_columns=["li_id"], to_columns=["id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(orders)  # must not raise
    assert _fanning_warnings(rec, field="item_qty") == []


# --------------------------------------------------------------------------- #
# 4. Unproven -> warn + save (ADDED requirement 2).
# --------------------------------------------------------------------------- #


async def test_reverse_pk_undeclared_hop_warns_and_saves(tmp_path) -> None:
    """Undeclared ``orders -> line_items`` whose reverse
    orientation covers ``orders``'s PK. Forward is unproven → warn."""
    storage = _storage(tmp_path)
    await storage.save_dataset(_line_items())
    orders = _orders(
        li_field=DatasetField(name="li_qty", expression="line_items.qty", datatype=DataType.FLOAT),
        relationships=[DatasetRelationship(to="line_items", from_columns=["id"], to_columns=["order_id"])],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(orders)
    assert _hop_warnings(rec, field="li_qty", hop="line_items")
    assert await storage.get_dataset("orders", data_source=DS) is not None


async def test_fully_undeclared_hop_warns_and_saves(tmp_path) -> None:
    storage = _storage(tmp_path)
    widgets = SlayerDataset(
        name="widgets", data_source=DS, source="widgets",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
            DatasetField(name="w", expression="w", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    await storage.save_dataset(widgets)
    orders = SlayerDataset(
        name="orders", data_source=DS, source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
            DatasetField(name="wsum", expression="widgets.w", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="widgets", from_columns=["region"], to_columns=["region"])],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(orders)
    assert _hop_warnings(rec, field="wsum", hop="widgets")
    assert await storage.get_dataset("orders", data_source=DS) is not None


async def test_filter_across_unproven_hop_warns_and_saves(tmp_path) -> None:
    """A ``DatasetField.filter`` across an unproven hop warns like an ``sql`` ref."""
    storage = _storage(tmp_path)
    await storage.save_dataset(_line_items())
    orders = _orders(
        li_field=DatasetField(
            name="big_item", expression="amount", datatype=DataType.FLOAT,
            filter="line_items.qty >= 2",
        ),
        relationships=[DatasetRelationship(to="line_items", from_columns=["id"], to_columns=["order_id"])],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(orders)
    assert _hop_warnings(rec, field="big_item", hop="line_items")
    assert await storage.get_dataset("orders", data_source=DS) is not None


async def test_unproven_warning_deduplicated_per_hop(tmp_path) -> None:
    """One field referencing the same unproven hop twice warns exactly once."""
    storage = _storage(tmp_path)
    await storage.save_dataset(_line_items())
    orders = _orders(
        li_field=DatasetField(
            name="qtysum", expression="line_items.qty + line_items.order_id",
            datatype=DataType.FLOAT,
        ),
        relationships=[DatasetRelationship(to="line_items", from_columns=["id"], to_columns=["order_id"])],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(orders)
    assert len(_hop_warnings(rec, field="qtysum", hop="line_items")) == 1


# --------------------------------------------------------------------------- #
# 5. Skipped (unloaded / ambiguous) — best-effort (ADDED requirement 2).
# --------------------------------------------------------------------------- #


async def test_unloaded_target_skipped(tmp_path) -> None:
    """Same fanning-declared orders dataset, but ``line_items`` is not saved:
    the hop's target is unloaded → skipped (no error, no warning)."""
    storage = _storage(tmp_path)
    orders = _orders(
        li_field=DatasetField(name="li_qty", expression="line_items.qty", datatype=DataType.FLOAT),
        relationships=[DatasetRelationship(
            to="line_items", from_columns=["id"], to_columns=["order_id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(orders)  # must not raise
    assert _fanning_warnings(rec, field="li_qty") == []
    assert await storage.get_dataset("orders", data_source=DS) is not None


async def test_unresolvable_reference_skipped(tmp_path) -> None:
    """A qualifier that names no relationship hop from the host resolves to nothing →
    skipped at save time (no error, no warning), like the cycle walk."""
    storage = _storage(tmp_path)
    orders = SlayerDataset(
        name="orders", data_source=DS, source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="ghost", expression="nowhere.value", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(orders)  # must not raise
    assert _fanning_warnings(rec, field="ghost") == []
    assert await storage.get_dataset("orders", data_source=DS) is not None


async def test_ambiguous_parallel_edge_rejected(tmp_path) -> None:
    """A bare dataset-name token spanning two parallel named edges is ambiguous
    → rejected as ambiguous, never as fanning, even when one edge is fanning-declared."""
    storage = _storage(tmp_path)
    widgets = SlayerDataset(
        name="widgets", data_source=DS, source="widgets",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="w", expression="w", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    await storage.save_dataset(widgets)
    orders = SlayerDataset(
        name="orders", data_source=DS, source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="w1", expression="w1", datatype=DataType.INTEGER),
            DatasetField(name="w2", expression="w2", datatype=DataType.INTEGER),
            DatasetField(name="wsum", expression="widgets.w", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(
                to="widgets", from_columns=["w1"], to_columns=["id"], name="e1",
                cardinality=RelationshipCardinality.ONE_TO_MANY,
            ),
            DatasetRelationship(to="widgets", from_columns=["w2"], to_columns=["id"], name="e2"),
        ],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        with pytest.raises(DerivedFieldAmbiguousError) as ei:
            await storage.save_dataset(orders)
    assert not isinstance(ei.value, DerivedFieldFanningError)
    assert ei.value.field == "wsum"
    assert _fanning_warnings(rec, field="wsum") == []
    assert await storage.get_dataset("orders", data_source=DS) is None


async def test_peer_save_does_not_reclassify_stored_column(tmp_path) -> None:
    """Best-effort scope: arity is classified for the dataset being saved only.
    A stored fanning field (persisted via ``_validate=False``) is not
    re-rejected or re-warned when an unrelated peer is later saved."""
    storage = _storage(tmp_path)
    await storage.save_dataset(_line_items())
    fanning = _orders(
        li_field=DatasetField(name="li_qty", expression="line_items.qty", datatype=DataType.FLOAT),
        relationships=[DatasetRelationship(
            to="line_items", from_columns=["id"], to_columns=["order_id"],
            cardinality=RelationshipCardinality.ONE_TO_MANY,
        )],
    )
    await storage.save_dataset(fanning, _validate=False)  # persist the ill-formed dataset
    peer = SlayerDataset(
        name="widgets", data_source=DS, source="widgets",
        fields=[DatasetField(name="id", expression="id", datatype=DataType.INTEGER)], primary_key=['id'],
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(peer)  # must not raise about orders.li_qty
    assert _fanning_warnings(rec, field="li_qty") == []


# --------------------------------------------------------------------------- #
# 6. Entry-point rename (task 3.3).
# --------------------------------------------------------------------------- #


def test_validate_derived_columns_entry_point_exists() -> None:
    assert callable(validate_derived_fields)


# --------------------------------------------------------------------------- #
# A derived field across a conditioned hop is judged by the hop's proof (spec: models/relationship-conditions › A
# conditioned hop's cardinality is proven, declared or unproven)
# --------------------------------------------------------------------------- #
def _with_field(dataset: SlayerDataset, name: str, expression: str) -> SlayerDataset:
    field = DatasetField(name=name, expression=expression, datatype=DataType.STRING)
    return dataset.model_copy(update={"fields": [*dataset.fields, field]})


async def _save_recording(storage: YAMLStorage, dataset: SlayerDataset) -> list:
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        await storage.save_dataset(dataset)
    return rec


async def test_a_field_across_an_interval_hop_is_accepted_silently(tmp_path) -> None:
    storage = _storage(tmp_path)
    await storage.save_dataset(cf.tier_history_dataset(relationships=[]))
    orders = _with_field(cf.orders_dataset(relationships=[cf.tier_at_sale()]), "tier_at_order", "tier_at_sale.tier")
    rec = await _save_recording(storage, orders)
    assert _fanning_warnings(rec, field="tier_at_order") == []


async def test_a_field_across_a_band_hop_is_accepted_silently(tmp_path) -> None:
    storage = _storage(tmp_path)
    await storage.save_dataset(cf.salgrade_dataset())
    emp = _with_field(cf.emp_dataset(), "grade_no", "grade.grade")
    rec = await _save_recording(storage, emp)
    assert _fanning_warnings(rec, field="grade_no") == []


async def test_a_field_across_an_unproven_condition_warns_and_saves(tmp_path) -> None:
    storage = _storage(tmp_path)
    await storage.save_dataset(cf.returns_dataset())
    orders = _with_field(cf.orders_dataset(relationships=[cf.later_returns()]), "later_reason", "later_returns.reason")
    rec = await _save_recording(storage, orders)
    assert _hop_warnings(rec, field="later_reason", hop="returns"), [str(w.message) for w in rec]
    assert await storage.get_dataset("orders", data_source=cf.DS) is not None
