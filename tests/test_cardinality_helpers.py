"""Pure, DB-free cardinality-inference helpers."""

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset, is_key_set_unique
from slayer.core.relationship_walker import provably_to_one
from slayer.engine.cardinality.inference import (
    classify_cardinality,
    declares_solo_unique,
    infer_structural_cardinality,
)


# ---------------------------------------------------------------------------
# is_key_set_unique — subset, not exact/superset
# ---------------------------------------------------------------------------


def test_single_column_exact_match_is_unique() -> None:
    assert is_key_set_unique(key_fields=["id"], unique_key_sets=[["id"]]) is True


def test_composite_key_with_subset_constraint_is_unique() -> None:
    # (org_id) unique => (org_id, code) unique.
    assert (
        is_key_set_unique(
            key_fields=["org_id", "code"], unique_key_sets=[["org_id"]]
        )
        is True
    )


def test_composite_constraint_exactly_covering_is_unique() -> None:
    assert (
        is_key_set_unique(
            key_fields=["org_id", "code"], unique_key_sets=[["org_id", "code"]]
        )
        is True
    )


def test_superset_constraint_does_not_imply_unique() -> None:
    # A unique constraint on (org_id, code) does NOT make (org_id) alone unique.
    assert (
        is_key_set_unique(key_fields=["org_id"], unique_key_sets=[["org_id", "code"]])
        is False
    )


def test_unrelated_constraint_is_not_unique() -> None:
    assert is_key_set_unique(key_fields=["a", "b"], unique_key_sets=[["c"]]) is False


def test_no_constraints_is_not_unique() -> None:
    assert is_key_set_unique(key_fields=["a"], unique_key_sets=[]) is False


def test_subset_match_is_order_independent() -> None:
    assert (
        is_key_set_unique(
            key_fields=["code", "org_id"], unique_key_sets=[["org_id"]]
        )
        is True
    )


# ---------------------------------------------------------------------------
# classify_cardinality — total, data-profiling classification
# ---------------------------------------------------------------------------


def test_classify_both_unique_is_one_to_one() -> None:
    assert (
        classify_cardinality(source_unique=True, target_unique=True)
        is RelationshipCardinality.ONE_TO_ONE
    )


def test_classify_target_unique_source_not_is_many_to_one() -> None:
    assert (
        classify_cardinality(source_unique=False, target_unique=True)
        is RelationshipCardinality.MANY_TO_ONE
    )


def test_classify_source_unique_target_not_is_one_to_many() -> None:
    assert (
        classify_cardinality(source_unique=True, target_unique=False)
        is RelationshipCardinality.ONE_TO_MANY
    )


def test_classify_neither_unique_is_many_to_many() -> None:
    assert (
        classify_cardinality(source_unique=False, target_unique=False)
        is RelationshipCardinality.MANY_TO_MANY
    )


# ---------------------------------------------------------------------------
# infer_structural_cardinality — honest ingest-time guess
# ---------------------------------------------------------------------------


def test_structural_target_verified_unique_source_not_is_many_to_one() -> None:
    assert (
        infer_structural_cardinality(source_unique=False, target_verified_unique=True)
        is RelationshipCardinality.MANY_TO_ONE
    )


def test_structural_both_unique_is_one_to_one() -> None:
    assert (
        infer_structural_cardinality(source_unique=True, target_verified_unique=True)
        is RelationshipCardinality.ONE_TO_ONE
    )


def test_structural_target_not_verified_returns_none() -> None:
    # Declared relationship with no known PK/unique on the target: undetermined.
    assert (
        infer_structural_cardinality(source_unique=True, target_verified_unique=False)
        is None
    )
    assert (
        infer_structural_cardinality(source_unique=False, target_verified_unique=False)
        is None
    )


# ---------------------------------------------------------------------------
# declares_solo_unique — a composite-PK member claims nothing on its own
# ---------------------------------------------------------------------------


def _c(name: str) -> DatasetField:
    return DatasetField(name=name, datatype=DataType.INTEGER)


def _items(*names: str, primary_key: list[str], unique_keys: list[list[str]] | None = None) -> SlayerDataset:
    return SlayerDataset(name="items", data_source="ds", source="items", fields=[_c(n) for n in names],
                         primary_key=primary_key, unique_keys=unique_keys or [])


def test_solo_pk_column_declares_uniqueness() -> None:
    dataset = _items("id", "amount", primary_key=["id"])
    assert declares_solo_unique(dataset=dataset, field=dataset.fields[0]) is True


def _unique_by_keys(dataset: SlayerDataset, field: str) -> bool:
    """Does an undeclared-cardinality hop onto ``field`` alone reach one row of ``dataset``?"""
    return provably_to_one(edge=DatasetRelationship(to=dataset.name, from_columns=["k"], to_columns=[field]),
                           target_dataset=dataset)


def test_composite_pk_member_does_not_declare_uniqueness() -> None:
    # PK (id, sku): neither member is unique alone.
    dataset = _items("id", "sku", "cost", primary_key=["id", "sku"])
    assert _unique_by_keys(dataset, "id") is False
    assert _unique_by_keys(dataset, "sku") is False


def test_one_field_unique_key_declares_uniqueness_even_with_composite_pk() -> None:
    dataset = _items("id", "sku", "email", primary_key=["id", "sku"], unique_keys=[["email"]])
    assert _unique_by_keys(dataset, "email") is True


def test_plain_column_declares_nothing() -> None:
    dataset = _items("id", "amount", primary_key=["id"])
    assert declares_solo_unique(dataset=dataset, field=dataset.fields[1]) is False
