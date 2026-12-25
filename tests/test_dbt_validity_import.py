"""dbt validity windows import as range keys and interval relationships (spec: importers/dbt-import › dbt validity
windows import as range keys and interval relationships).

Fixture project: ``tests/fixtures/dbt_validity``.
"""

from __future__ import annotations

import copy
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.field_expression import portable_text
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.relationship_walker import provably_to_one
from slayer.dbt.converter import DbtToSlayerConverter
from slayer.dbt.parser import parse_dbt_project
from slayer.ingest_report import ConversionResult, ConversionWarning
from tests._dev2171_fixtures import DS, collect_over_db, datasets_of, import_dbt, rows, seed

PROJECT = Path(__file__).parent / "fixtures" / "dbt_validity"
AGG_TIME = re.compile(r"agg(regation)?[_ ]time[_ ]dimension", re.IGNORECASE)

#: Order 2 is dated at customer 7's change, order 3 after its open-ended last version, order 4 before customer 8's
#: first version.
SEED = (
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, order_date DATE, shipped_date DATE, "
    "amount INTEGER)",
    "INSERT INTO orders VALUES (1, 7, '2024-06-01', '2024-06-03', 100), (2, 7, '2025-01-01', '2025-01-02', 200), "
    "(3, 7, '2025-03-01', '2025-03-02', 300), (4, 8, '2024-01-01', '2024-01-05', 40), "
    "(5, 8, '2024-07-01', '2024-07-02', 50)",
    "CREATE TABLE tier_history (customer_id INTEGER, tier VARCHAR, valid_from DATE, valid_to DATE)",
    "INSERT INTO tier_history VALUES (7, 'silver', '2023-01-01', '2025-01-01'), (7, 'gold', '2025-01-01', NULL), "
    "(8, 'bronze', '2024-06-01', NULL)",
)


def _semantic_models() -> list[dict[str, Any]]:
    data = yaml.safe_load((PROJECT / "models" / "semantic_models.yml").read_text(encoding="utf-8"))
    return copy.deepcopy(data["semantic_models"])


def _models(**edits: Any) -> list[dict[str, Any]]:
    """The fixture's semantic models, each named in ``edits`` replaced by ``edits[name](model)``."""
    return [edits[m["name"]](m) if m["name"] in edits else m for m in _semantic_models()]


def _range_keys(dataset: SlayerDataset) -> list[dict[str, Any]]:
    return [k.model_dump(mode="json") for k in getattr(dataset, "range_keys", None) or []]


def _to_history(dataset: SlayerDataset) -> list[DatasetRelationship]:
    return [r for r in dataset.relationships if r.to == "tier_history"]


def _naming(result: ConversionResult, *names: str) -> list[ConversionWarning]:
    return [e for e in result.entries if all(n in e.message or n in (e.dataset_name, e.metric_name) for n in names)]


@pytest.fixture
def db(tmp_path: Path) -> Path:
    return seed(tmp_path, SEED)


@pytest.fixture
def imported(db: Path) -> ConversionResult:
    """The fixture project parsed from disk and converted against ``db``."""
    converter = DbtToSlayerConverter(project=parse_dbt_project(str(PROJECT)), data_source=DS, target_dialect="duckdb")
    collect_over_db(lambda client: converter.collect_metadata(client=client), db=db)
    return converter.convert()


class TestAValidityWindowAndAReferringModel:
    def test_the_versioned_model_imports_with_a_range_key(self, imported: ConversionResult) -> None:
        history = datasets_of(imported)["tier_history"]
        assert _range_keys(history) == [{"key": ["customer_id"], "start": "valid_from", "end": "valid_to",
                                         "end_inclusive": False, "contiguous": False}]
        assert history.get_field("valid_from") is not None
        assert history.get_field("valid_to") is not None

    def test_the_referring_model_imports_an_interval_relationship(self, imported: ConversionResult) -> None:
        found = datasets_of(imported)
        (relationship,) = _to_history(found["orders"])
        assert relationship.column_pairs == [("customer_id", "customer_id")]
        condition = portable_text(getattr(relationship, "condition", None))
        assert condition is not None
        assert {"order_date", "valid_from", "valid_to"} <= set(re.findall(r"\w+", condition))
        assert provably_to_one(edge=relationship, target_dataset=found["tier_history"])
        assert not relationship.trusted

    async def test_revenue_by_tier_counts_each_order_under_its_tier_at_the_order_date(
            self, imported: ConversionResult, db: Path) -> None:
        out = await rows(datasets=imported.datasets, db=db, payload={
            "population": "orders", "dimensions": ["orders.tier_history.tier"],
            "metrics": [{"metric": "orders.revenue", "alias": "revenue"}]})
        assert {r["orders.tier_history.tier"]: r["revenue"] for r in out} == {
            "silver": 100, "gold": 500, "bronze": 50, None: 40}

    def test_nothing_about_the_window_is_reported_dropped(self, imported: ConversionResult) -> None:
        assert not [e for e in imported.entries if re.search(r"validity", e.message, re.IGNORECASE)]


def _no_defaults(model: dict[str, Any]) -> dict[str, Any]:
    model.pop("defaults", None)
    return model


def _two_agg_times(*, keep_default: bool) -> Any:
    def edit(model: dict[str, Any]) -> dict[str, Any]:
        if not keep_default:
            model.pop("defaults", None)
        model["measures"] = [
            {"name": "revenue", "agg": "sum", "expr": "amount", "agg_time_dimension": "order_date"},
            {"name": "shipped_revenue", "agg": "sum", "expr": "amount", "agg_time_dimension": "shipped_date"}]
        return model
    return edit


class TestNoUsableAggregationTimeDimension:
    def test_no_aggregation_time_dimension(self, db: Path) -> None:
        result = import_dbt(_models(orders=_no_defaults), db=db)
        found = datasets_of(result)
        assert _to_history(found["orders"]) == []
        assert _naming(result, "orders", "customer")
        assert any(AGG_TIME.search(e.message) for e in _naming(result, "orders", "customer"))
        assert _range_keys(found["tier_history"]) != []

    @pytest.mark.parametrize("keep_default", [False, True], ids=["per measure", "a measure overriding the default"])
    def test_measures_with_different_aggregation_time_dimensions(self, db: Path, keep_default: bool) -> None:
        result = import_dbt(_models(orders=_two_agg_times(keep_default=keep_default)), db=db)
        found = datasets_of(result)
        assert _to_history(found["orders"]) == []
        assert _naming(result, "orders", "customer", "order_date", "shipped_date")
        assert _range_keys(found["tier_history"]) != []


def _no_natural_entity(model: dict[str, Any]) -> dict[str, Any]:
    model["entities"] = []
    return model


def test_validity_dimensions_without_a_natural_entity(db: Path) -> None:
    result = import_dbt(_models(tier_history=_no_natural_entity), db=db)
    history = datasets_of(result)["tier_history"]
    assert history.get_field("valid_from") is not None
    assert history.get_field("valid_to") is not None
    assert _range_keys(history) == []
    assert [e for e in _naming(result, "tier_history") if re.search(r"validity|window", e.message, re.IGNORECASE)]


def _unread_dimension(name: str) -> Any:
    """The model with dimension ``name``'s SQL unparseable, so the import drops it."""
    def edit(model: dict[str, Any]) -> dict[str, Any]:
        model["dimensions"] = [{**d, "expr": f"{name} +"} if d["name"] == name else d
                               for d in model["dimensions"]]
        return model
    return edit


def test_a_dropped_instant_drops_the_relationship_with_a_report(db: Path) -> None:
    result = import_dbt(_models(orders=_unread_dimension("order_date")), db=db)
    found = datasets_of(result)
    assert found["orders"].get_field("order_date") is None
    assert _to_history(found["orders"]) == []
    assert [e for e in _naming(result, "orders", "order_date") if re.search(r"validity|version", e.message,
                                                                             re.IGNORECASE)], result.entries


def test_a_dropped_window_bound_drops_the_range_key_and_the_relationship_with_a_report(db: Path) -> None:
    result = import_dbt(_models(tier_history=_unread_dimension("valid_to")), db=db)
    found = datasets_of(result)
    assert found["tier_history"].get_field("valid_to") is None
    assert _range_keys(found["tier_history"]) == []
    assert _to_history(found["orders"]) == []
    assert [e for e in _naming(result, "tier_history", "valid_to") if re.search(r"validity|window", e.message,
                                                                                 re.IGNORECASE)], result.entries
    assert [e for e in _naming(result, "orders", "valid_to") if re.search(r"validity|version", e.message,
                                                                          re.IGNORECASE)], result.entries
