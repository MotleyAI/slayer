"""Tests for the dbt-to-SLayer converter."""

import argparse
import textwrap
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from slayer.async_utils import run_sync
from slayer.cli import _run_import_dbt
from slayer.core.enums import DataType
from slayer.core.format import NumberFormatType
from slayer.core.relationship_walker import edges_between
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.dbt import converter as converter_module
from slayer.dbt.converter import DbtConversionError, DbtToSlayerConverter
from slayer.dbt.models import (
    DbtColumnMeta,
    DbtConfig,
    DbtDefaults,
    DbtDimension,
    DbtEntity,
    DbtMeasure,
    DbtMetric,
    DbtMetricInput,
    DbtMetricTypeParams,
    DbtProject,
    DbtRegularModel,
    DbtSemanticModel,
)
from slayer.dbt.parser import parse_dbt_project
from slayer.ingest_report import ConversionResult
from slayer.database.client import SqlClient
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1902_fixtures import AMOUNT_BY_CUSTOMER, cells, make_exec_engine


@pytest.fixture
def aov_ratio_project() -> DbtProject:
    """Minimal dbt project: an ``orders`` semantic model with two measures
    and a single ratio metric ``aov = total_amount / order_count``.

    Shared between the ratio-becomes-DatasetMetric and the
    _find_metric_source_model regression tests, which previously copy-pasted
    this same project literal.
    """
    return DbtProject(
        semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                measures=[
                    DbtMeasure(name="total_amount", agg="sum", expr="amount"),
                    DbtMeasure(name="order_count", agg="count", expr="id"),
                ],
            ),
        ],
        metrics=[
            DbtMetric(
                name="aov",
                type="ratio",
                type_params=DbtMetricTypeParams(
                    numerator=DbtMetricInput(name="total_amount"),
                    denominator=DbtMetricInput(name="order_count"),
                ),
            ),
        ],
    )


def _make_simple_project():
    """Create a minimal dbt project for testing."""
    return DbtProject(
        semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                description="Order data",
                defaults=DbtDefaults(agg_time_dimension="order_date"),
                entities=[
                    DbtEntity(name="order_id", type="primary", expr="id"),
                    DbtEntity(name="customer_id", type="foreign"),
                ],
                dimensions=[
                    DbtDimension(name="status", type="categorical"),
                    DbtDimension(name="order_date", type="time"),
                ],
                measures=[

                    DbtMeasure(name="total_amount", agg="sum", expr="amount"),
                    DbtMeasure(name="order_count", agg="count", expr="id"),
                ],
            ),
            DbtSemanticModel(
                name="customers",
                model="customers",
                entities=[
                    DbtEntity(name="customer_id", type="primary", expr="id"),
                ],
                dimensions=[
                    DbtDimension(name="name", type="categorical"),
                    DbtDimension(name="region", type="categorical"),
                ],
            ),
        ],
        metrics=[],
    )


class TestBasicConversion:
    def test_model_count(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        assert len(result.datasets) == 2

    def test_model_fields(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        assert orders.name == "orders"
        assert orders.source_table() == "orders"
        assert orders.data_source == "test_db"
        assert orders.description == "Order data"
        assert orders.default_time_dimension == "order_date"

    def test_dimensions(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        dim_names = [d.name for d in orders.fields]
        assert "status" in dim_names
        assert "order_date" in dim_names

    def test_dimension_types(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        status = next(d for d in orders.fields if d.name == "status")
        order_date = next(d for d in orders.fields if d.name == "order_date")
        assert status.datatype == DataType.STRING
        assert order_date.datatype == DataType.DATETIME

    def test_measures(self) -> None:
        """v2 dbt converter splits dbt measures: a field per unique expr,
        a DatasetMetric per dbt measure carrying the agg as colon syntax.
        """
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")

        col_names = {c.name for c in orders.fields}
        # Bare-identifier exprs become field names directly (Q-1 / Q-I).
        assert "amount" in col_names
        # ``order_count`` had ``expr=id`` but ``id`` is the entity PK already on the
        # dataset, so the measure-derived field gets a ``_col`` suffix (Q-2 / Q-I).
        assert "id_col" in col_names

        amount = next(c for c in orders.fields if c.name == "amount")
        assert amount.allowed_aggregations is None
        assert amount.format is not None
        assert amount.format.type == NumberFormatType.FLOAT
        assert amount.hidden is False  # Q-A

        # DatasetMetrics carry the agg + the dbt name.
        measures_by_name = {m.name: m for m in orders.metrics}
        assert "total_amount" in measures_by_name
        assert measures_by_name["total_amount"].expression == "sum(amount)"
        assert "order_count" in measures_by_name
        assert measures_by_name["order_count"].expression == "count(id_col)"

    def test_primary_key_dimension(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        pk_dims = [d for d in orders.fields if d.name in orders.primary_key]
        assert len(pk_dims) >= 1
        assert any(d.name == "id" for d in pk_dims)

    def test_joins_from_entities(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        assert len(orders.relationships) == 1
        assert orders.relationships[0].to == "customers"
        assert orders.relationships[0].column_pairs == [("customer_id", "id")]


    def test_peer_joins_from_shared_primary_entity(self) -> None:
        """Shared primary entity → one declared edge (smaller name); reverse
        traversal is automatic."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="claim",
                model="claim",
                entities=[DbtEntity(name="claim_identifier", type="primary")],
                dimensions=[DbtDimension(name="status", type="categorical"),
                ],
                measures=[
DbtMeasure(name="count", agg="count", expr="1")
                ,
                ],
            ),
            DbtSemanticModel(
                name="claim_coverage",
                model="claim_coverage",
                entities=[
                    DbtEntity(name="claim_identifier", type="primary"),
                    DbtEntity(name="policy_coverage_detail", type="foreign", expr="policy_coverage_detail_identifier"),
                ],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        claim = next(m for m in result.datasets if m.name == "claim")
        claim_cov = next(m for m in result.datasets if m.name == "claim_coverage")

        # claim (smaller name) declares the edge; claim_coverage does not.
        assert any(j.to == "claim_coverage" for j in claim.relationships)
        assert not any(j.to == "claim" for j in claim_cov.relationships)
        claim_to_cov = next(j for j in claim.relationships if j.to == "claim_coverage")
        assert claim_to_cov.column_pairs == [("claim_identifier", "claim_identifier")]

    def test_peer_join_with_aliased_entity(self) -> None:
        """Peer relationship works when entity expr differs from name."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="agreement_party_role",
                model="agreement_party_role",
                entities=[DbtEntity(name="policy", type="primary", expr="agreement_identifier")],
                dimensions=[DbtDimension(name="party_role_code", type="categorical"),
                ],
            ),
            DbtSemanticModel(
                name="policy",
                model="policy",
                entities=[DbtEntity(name="policy", type="primary", expr="Policy_Identifier")],
                dimensions=[DbtDimension(name="policy_number", type="categorical"),
                ],
                measures=[
DbtMeasure(name="number_of_policies", agg="sum", expr="1")
                ,
                ],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test", target_dialect="duckdb").convert()
        apr = next(m for m in result.datasets if m.name == "agreement_party_role")
        policy = next(m for m in result.datasets if m.name == "policy")

        apr_to_policy = next(j for j in apr.relationships if j.to == "policy")
        assert apr_to_policy.column_pairs == [("agreement_identifier", "Policy_Identifier")]
        # No reverse declaration on the larger-named peer.
        assert not any(j.to == "agreement_party_role" for j in policy.relationships)

    def test_peer_join_not_duplicated_with_foreign(self) -> None:
        """Foreign entity relationship is not duplicated by the peer pass."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[
                    DbtEntity(name="order_id", type="primary"),
                    DbtEntity(name="customer_id", type="foreign"),
                ],
            ),
            DbtSemanticModel(
                name="customers",
                model="customers",
                entities=[DbtEntity(name="customer_id", type="primary", expr="id")],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        customer_joins = [j for j in orders.relationships if j.to == "customers"]
        assert len(customer_joins) == 1

    def test_three_model_peer_group(self) -> None:
        """Peer-group edges declared once per pair, smaller name first."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="a", model="a",
                entities=[DbtEntity(name="shared_id", type="primary")],
            ),
            DbtSemanticModel(
                name="b", model="b",
                entities=[DbtEntity(name="shared_id", type="primary")],
            ),
            DbtSemanticModel(
                name="c", model="c",
                entities=[DbtEntity(name="shared_id", type="primary")],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        a = next(m for m in result.datasets if m.name == "a")
        b = next(m for m in result.datasets if m.name == "b")
        c = next(m for m in result.datasets if m.name == "c")
        assert {j.to for j in a.relationships} == {"b", "c"}
        assert {j.to for j in b.relationships} == {"c"}
        assert {j.to for j in c.relationships} == set()


class TestMeasureConsolidation:
    def test_same_expr_consolidated(self) -> None:
        """Measures with same expr collapse into one SLayer field; one DatasetMetric per dbt measure."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                measures=[
                    DbtMeasure(name="revenue_sum", agg="sum", expr="amount"),
                    DbtMeasure(name="revenue_avg", agg="average", expr="amount"),
                ],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = result.datasets[0]

        # One field for the shared expr; consolidation description (Q-C) dropped.
        amount_cols = [c for c in orders.fields if c.name == "amount"]
        assert len(amount_cols) == 1
        assert amount_cols[0].description in (None, "")
        assert amount_cols[0].allowed_aggregations is None

        # One DatasetMetric per dbt measure, expression carries the agg.
        by_name = {m.name: m for m in orders.metrics}
        assert by_name["revenue_sum"].expression == "sum(amount)"
        assert by_name["revenue_avg"].expression == "avg(amount)"

    def test_different_expr_not_consolidated(self) -> None:
        """Measures with different exprs stay separate fields."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                measures=[
                    DbtMeasure(name="revenue", agg="sum", expr="amount"),
                    DbtMeasure(name="quantity", agg="sum", expr="qty"),
                ],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = result.datasets[0]
        col_names = {c.name for c in orders.fields}
        # Bare-identifier exprs become the field names.
        assert "amount" in col_names
        assert "qty" in col_names

        measures_by_name = {m.name: m for m in orders.metrics}
        assert measures_by_name["revenue"].expression == "sum(amount)"
        assert measures_by_name["quantity"].expression == "sum(qty)"

    def test_a_column_named_like_a_measure_in_another_case_is_renamed(self) -> None:
        """Fields and metrics share one case-insensitive namespace, so ``Premium`` beside ``premium`` is renamed."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="fire_claim",
                model="fire_claim",
                entities=[DbtEntity(name="policy", type="primary", expr="PolicyNo")],
                measures=[DbtMeasure(name="premium", agg="sum", expr="Premium")],
            ),
        ])
        fire_claim = DbtToSlayerConverter(project=project, data_source="test", target_dialect="duckdb").convert().datasets[0]
        column = next(c for c in fire_claim.fields if c.expression == "Premium")
        assert column.name == "Premium_col"
        assert [m.expression for m in fire_claim.metrics if m.name == "premium"] == ["sum(Premium_col)"]

    def test_a_filtered_metric_column_avoids_a_name_in_another_case(self) -> None:
        model = SlayerDataset(name="m", source="m", data_source="test",
                            fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'],
                            metrics=[DatasetMetric(name="premium_filtered", expression="count(*)")])
        assert DbtToSlayerConverter._alloc_field_name(model, "Premium_filtered") == "Premium_filtered_col"

    def test_primary_entity_does_not_duplicate_pk_column(self) -> None:
        """When primary_entity resolves to the same field the entity loop already
        appended, the shorthand block must not append it a second time."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                primary_entity="order_id",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        id_cols = [c for c in result.datasets[0].fields if c.name == "id"]
        assert len(id_cols) == 1
        assert id_cols[0].name in result.datasets[0].primary_key


class TestSimpleMetricConversion:
    def test_filtered_metric_becomes_measure(self) -> None:
        """Simple metric with filter → filtered metric on the base dataset."""
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    dimensions=[DbtDimension(name="status", type="categorical"),
                    ],
                    measures=[
DbtMeasure(name="total_amount", agg="sum", expr="amount")
                    ,
                    ],
                ),
            ],
            metrics=[
                DbtMetric(
                    name="completed_amount",
                    type="simple",
                    label="Completed Amount",
                    type_params=DbtMetricTypeParams(measure="total_amount"),
                    filter="{{Dimension('order_id__status')}} = 'completed'",
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = result.datasets[0]
        # Filtered simple metric: a field carries the WHERE filter (no
        # allowed_aggregations whitelist), and a DatasetMetric points at it
        # using the dbt measure's aggregation.
        filtered_cols = [c for c in orders.fields if c.filter is not None and "completed" in c.filter]
        assert len(filtered_cols) == 1
        assert filtered_cols[0].allowed_aggregations is None

        completed = next(m for m in orders.metrics if m.name == "completed_amount")
        assert completed.label == "Completed Amount"
        # Expression references the filter-bearing field with the dbt agg.
        assert completed.expression == f"sum({filtered_cols[0].name})"

    def test_filtered_metric_collision_with_existing_column_skipped(self) -> None:
        """Filtered metric whose name collides with an existing field on the dataset
        must NOT silently produce a duplicate field. Skip + emit a warning instead."""
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    dimensions=[
                        # A dimension named "status" — becomes a field on the slayer dataset.
                        DbtDimension(name="status", type="categorical"),
                    ],
                    measures=[
                        DbtMeasure(name="total_amount", agg="sum", expr="amount"),
                    ],
                ),
            ],
            metrics=[
                DbtMetric(
                    # Collides with the existing "status" dimension field.
                    name="status",
                    type="simple",
                    type_params=DbtMetricTypeParams(measure="total_amount"),
                    filter="{{Dimension('order_id__status')}} = 'completed'",
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        # Exactly one field named "status" — no duplicate appended.
        assert [c.name for c in orders.fields].count("status") == 1
        # No DatasetMetric with the colliding name was added either.
        assert not any(m.name == "status" for m in orders.metrics)
        warning_msgs = [w.message for w in result.warnings]
        assert any("status" in m and "collide" in m.lower() for m in warning_msgs), (
            f"Expected collision warning, got: {warning_msgs}"
        )

    def test_unfiltered_simple_metric_no_extra_measure(self) -> None:
        """Simple metric without filter doesn't add anything — the underlying
        DatasetMetric is already addressable on its own dataset."""
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[
DbtMeasure(name="total_amount", agg="sum", expr="amount")
                    ,
                    ],
                ),
            ],
            metrics=[
                DbtMetric(
                    name="total_amount",
                    type="simple",
                    type_params=DbtMetricTypeParams(measure="total_amount"),
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = result.datasets[0]
        # No extra field added — only the original "amount" expr field.
        amount_cols = [c for c in orders.fields if c.name == "amount"]
        assert len(amount_cols) == 1
        # Exactly one DatasetMetric named total_amount.
        assert [m.name for m in orders.metrics].count("total_amount") == 1


class TestDerivedMetricConversion:
    def test_derived_metric_ref_replacement_is_token_aware(self) -> None:
        """Regression for CodeRabbit #3 — when a metric named 'total' is referenced
        inside a derived expression that also mentions 'subtotal' or 'total_orders',
        only the standalone 'total' token must be replaced. Plain str.replace
        previously mutated the substring inside the other identifiers."""
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[

                        DbtMeasure(name="total", agg="sum", expr="amount"),
                        DbtMeasure(name="subtotal", agg="sum", expr="subtotal"),
                        DbtMeasure(name="total_orders", agg="count", expr="id"),
                    ],
                ),
            ],
            metrics=[
                DbtMetric(name="total", type="simple",
                          type_params=DbtMetricTypeParams(measure="total")),
                DbtMetric(name="subtotal", type="simple",
                          type_params=DbtMetricTypeParams(measure="subtotal")),
                DbtMetric(name="total_orders", type="simple",
                          type_params=DbtMetricTypeParams(measure="total_orders")),
                DbtMetric(
                    name="weird_ratio",
                    type="derived",
                    type_params=DbtMetricTypeParams(
                        expr="(subtotal + total) / total_orders",
                        metrics=[
                            DbtMetricInput(name="total"),
                            DbtMetricInput(name="subtotal"),
                            DbtMetricInput(name="total_orders"),
                        ],
                    ),
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        # Derived metric is a DatasetMetric on the orders dataset; bare-name refs
        # (Q-5) — the expression references each input metric by its name, no
        # inlined aggregation.
        orders = next(m for m in result.datasets if m.name == "orders")
        weird = next(m for m in orders.metrics if m.name == "weird_ratio")
        formula = weird.text
        # All three input names appear as complete tokens.
        assert "total" in formula
        assert "subtotal" in formula
        assert "total_orders" in formula
        # Token-aware substitution didn't mangle "subtotal" or "total_orders".
        assert "sum(subtotal)" not in formula
        assert "sum(total)_orders" not in formula

    def test_derived_metric_becomes_model_measure(self) -> None:
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[

                        DbtMeasure(name="total_amount", agg="sum", expr="amount"),
                        DbtMeasure(name="order_count", agg="count", expr="id"),
                    ],
                ),
            ],
            metrics=[
                DbtMetric(
                    name="total_amount_metric",
                    type="simple",
                    type_params=DbtMetricTypeParams(measure="total_amount"),
                ),
                DbtMetric(
                    name="order_count_metric",
                    type="simple",
                    type_params=DbtMetricTypeParams(measure="order_count"),
                ),
                DbtMetric(
                    name="avg_order_value",
                    type="derived",
                    description="Average order value",
                    type_params=DbtMetricTypeParams(
                        expr="total_amount_metric / order_count_metric",
                        metrics=[
                            DbtMetricInput(name="total_amount_metric"),
                            DbtMetricInput(name="order_count_metric"),
                        ],
                    ),
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        # Derived metric folded into a DatasetMetric on the source dataset — no
        # SlayerQuery dicts are produced. The two referenced metrics are
        # *unfiltered* simple metrics so they were never materialized as
        # DatasetMetrics; the expression must point at the backing dbt measures
        # (which are the actual DatasetMetric names on the dataset).
        orders = next(m for m in result.datasets if m.name == "orders")
        m = next(mm for mm in orders.metrics if mm.name == "avg_order_value")
        assert m.expression == "total_amount / order_count"
        assert m.description == "Average order value"


class TestConversionWarnings:
    def test_conversion_metric_routed_to_unconverted(self) -> None:
        project = DbtProject(
            semantic_models=[],
            metrics=[
                DbtMetric(name="visit_to_buy", type="conversion"),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        assert len(result.unconverted_metrics) == 1
        assert "not supported" in result.unconverted_metrics[0].message.lower()

    def test_unknown_metric_type_routed_to_unconverted(self) -> None:
        project = DbtProject(
            semantic_models=[],
            metrics=[
                DbtMetric(name="weird", type="unknown_type"),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        assert len(result.unconverted_metrics) == 1


class TestImportDbtCli:
    """End-to-end regression tests for slayer import-dbt (`_run_import_dbt`)."""

    def test_models_are_persisted_to_storage(self, tmp_path) -> None:
        """Regression for CodeRabbit B6-1 — _run_import_dbt must wrap the async
        storage.save_dataset with run_sync. Without that wrapper, save_dataset returns
        a coroutine that's silently discarded and the dataset is never written.

        End-to-end: build a minimal dbt project on disk, run the CLI handler,
        and assert the dataset is actually retrievable from storage afterwards."""
        # Minimal dbt project with one semantic model + one measure
        project_dir = tmp_path / "dbt_project"
        models_dir = project_dir / "models"
        models_dir.mkdir(parents=True)
        (models_dir / "orders.yaml").write_text(textwrap.dedent("""\
            semantic_models:
              - name: orders
                model: ref('orders')
                entities:
                  - name: order_id
                    type: primary
                    expr: id
                dimensions:
                  - name: status
                    type: categorical
                measures:
                  - name: total
                    agg: sum
                    expr: amount
        """))

        storage_dir = tmp_path / "slayer_data"
        storage_dir.mkdir()

        args = argparse.Namespace(
            dbt_project_path=str(project_dir),
            datasource="test_db",
            storage=str(storage_dir),
            include_hidden_datasets=False,
        )

        _run_import_dbt(args)

        # The persisted dataset should be retrievable. If save_dataset's coroutine
        # was discarded (the bug), get_dataset returns None and this assertion fails.
        storage = YAMLStorage(base_dir=str(storage_dir))
        persisted = run_sync(storage.get_dataset("orders"))
        assert persisted is not None, (
            "orders dataset was not persisted — storage.save_dataset coroutine "
            "was likely discarded without run_sync"
        )
        assert persisted.name == "orders"
        # The dbt measure 'total' becomes a DatasetMetric (not a field) under v2.
        assert any(m.name == "total" for m in persisted.metrics)


class TestParserRoundTrip:
    """Test parsing YAML → converting → verifying output."""

    def test_roundtrip(self, tmp_path) -> None:
        models_dir = tmp_path / "models"
        models_dir.mkdir()

        (models_dir / "orders.yaml").write_text(textwrap.dedent("""\
            semantic_models:
              - name: orders
                model: ref('orders')
                defaults:
                  agg_time_dimension: order_date
                entities:
                  - name: order_id
                    type: primary
                    expr: id
                dimensions:
                  - name: status
                    type: categorical
                    label: Order Status
                  - name: order_date
                    type: time
                    type_params:
                      time_granularity: day
                measures:
                  - name: revenue
                    agg: sum
                    expr: amount
                    label: Revenue
        """))

        project = parse_dbt_project(str(tmp_path))
        result = DbtToSlayerConverter(project=project, data_source="mydb").convert()

        assert len(result.datasets) == 1
        m = result.datasets[0]
        assert m.name == "orders"
        assert m.source_table() == "orders"
        assert m.data_source == "mydb"
        assert m.default_time_dimension == "order_date"

        # Dimension labels preserved on fields.
        status_dim = next(d for d in m.fields if d.name == "status")
        assert status_dim.label == "Order Status"

        # Measure labels live on the DatasetMetric (Q-D); the dbt measure
        # 'revenue' has expr=amount so it lowers into a field 'amount' and
        # a DatasetMetric 'revenue' carrying the agg + label.
        rev_measure = next(me for me in m.metrics if me.name == "revenue")
        assert rev_measure.label == "Revenue"
        assert rev_measure.expression == "sum(amount)"


def _sample_slayer_dataset(name: str = "raw_events") -> SlayerDataset:
    """A realistic result of introspecting a regular dbt model."""
    return SlayerDataset(
        name=name,
        source="staging.raw_events",
        data_source="test_db",
        fields=[
            DatasetField(name="event_id", expression="event_id", datatype=DataType.FLOAT),
            DatasetField(name="event_type", expression="event_type", datatype=DataType.STRING),
        ], primary_key=['event_id'],
    )


def _project_with_orphan(
    *,
    with_semantic: bool = True,
    orphan_name: str = "raw_events",
    extra_column_descriptions: bool = True,
) -> DbtProject:
    semantic_models = []
    if with_semantic:
        semantic_models.append(
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                dimensions=[DbtDimension(name="status", type="categorical"),
                ],
                measures=[
DbtMeasure(name="total", agg="sum", expr="amount")
                ,
                ],
            )
        )
    columns = []
    if extra_column_descriptions:
        columns = [
            DbtColumnMeta(name="event_id", description="Unique event identifier"),
            DbtColumnMeta(name="event_type", description="Category of event"),
        ]
    return DbtProject(
        semantic_models=semantic_models,
        metrics=[],
        regular_models=[
            DbtRegularModel(
                name=orphan_name,
                schema_name="staging",
                alias=orphan_name,
                description="Raw event log",
                columns=columns,
            ),
        ],
    )


def _convert_hidden(project: DbtProject) -> ConversionResult:
    """Collect the hidden regular models' metadata through a stand-in client, then convert."""
    converter = DbtToSlayerConverter(project=project, data_source="test_db", include_hidden_datasets=True)
    run_sync(converter.collect_metadata(client=MagicMock(spec=SqlClient)))
    return converter.convert()


class TestRegularModelConversion:
    """Hidden-dataset import from regular dbt models."""

    def test_default_off_skips_regular_models(self) -> None:
        project = _project_with_orphan()
        # No client, no flag — hidden-dataset pass must be a no-op.
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        assert all(not m.hidden for m in result.datasets)
        assert [m.name for m in result.datasets] == ["orders"]

    def test_opt_in_without_engine_warns_and_skips(self) -> None:
        project = _project_with_orphan()
        result = DbtToSlayerConverter(
            project=project, data_source="test_db", include_hidden_datasets=True,
        ).convert()
        assert [m.name for m in result.datasets] == ["orders"]
        assert any("no table metadata was collected" in w.message for w in result.warnings)

    def test_opt_in_with_engine_produces_hidden_model(self) -> None:
        project = _project_with_orphan()
        fake_model = _sample_slayer_dataset(name="raw_events")

        with patch.object(converter_module, "introspect_table_to_dataset", new=AsyncMock(return_value=fake_model)):
            result = _convert_hidden(project)

        hidden = [m for m in result.datasets if m.hidden]
        assert len(hidden) == 1
        raw = hidden[0]
        assert raw.name == "raw_events"
        # Dataset description overlaid from dbt manifest
        assert raw.description == "Raw event log"
        # Column descriptions overlaid onto dimensions
        event_id_dim = next(d for d in raw.fields if d.name == "event_id")
        assert event_id_dim.description == "Unique event identifier"

    def test_introspection_failure_is_skipped_with_warning(self) -> None:
        project = _project_with_orphan()

        def raise_err(**_kwargs):
            raise SQLAlchemyError("table not found")

        with patch.object(converter_module, "introspect_table_to_dataset", new=AsyncMock(side_effect=raise_err)):
            result = _convert_hidden(project)

        # Semantic model still came through
        assert [m.name for m in result.datasets] == ["orders"]
        # And a warning was recorded
        assert any(w.dataset_name == "raw_events" for w in result.warnings)

    def test_name_collision_prefers_semantic_model(self) -> None:
        # Regular model named the same as the semantic model — must be skipped
        # so the semantic (visible) model is not shadowed.
        project = _project_with_orphan(orphan_name="orders")
        fake_model = _sample_slayer_dataset(name="orders")

        with patch.object(converter_module, "introspect_table_to_dataset", new=AsyncMock(return_value=fake_model)):
            result = _convert_hidden(project)

        # Only the semantic (visible) model survives under the name 'orders'
        assert len(result.datasets) == 1
        assert result.datasets[0].name == "orders"

    def test_model_wrapped_by_a_semantic_model_is_skipped(self) -> None:
        project = _project_with_orphan()
        project.semantic_models[0].name = "order_facts"
        project.regular_models.append(DbtRegularModel(name="orders", schema_name="staging", alias="orders"))

        with patch.object(converter_module, "introspect_table_to_dataset",
                          new=AsyncMock(side_effect=lambda **kw: _sample_slayer_dataset(name=kw["table_name"]))):
            result = _convert_hidden(project)

        assert [m.name for m in result.datasets if m.hidden] == ["raw_events"]


class TestHiddenModelDescriptionPrecedence:
    """Curated dbt descriptions win over DB comments; DB comments fill gaps."""

    def _convert_with_db_comments(self, project) -> SlayerDataset:
        fake_model = _sample_slayer_dataset(name="raw_events")
        fake_model.description = "db table comment"
        for c in fake_model.fields:
            if c.name == "event_id":
                c.description = "db comment on event_id"
        fake_model.fields.append(
            DatasetField(name="db_only", expression="db_only", datatype=DataType.STRING,
                   description="db comment only")
        )
        with patch.object(converter_module, "introspect_table_to_dataset", new=AsyncMock(return_value=fake_model)):
            result = _convert_hidden(project)
        return next(m for m in result.datasets if m.hidden)

    def test_curated_wins_and_db_comments_fill_gaps(self) -> None:
        raw = self._convert_with_db_comments(_project_with_orphan())
        assert raw.description == "Raw event log"
        cols = {c.name: c for c in raw.fields}
        assert cols["event_id"].description == "Unique event identifier"
        assert cols["db_only"].description == "db comment only"

    def test_db_comments_survive_without_curated_metadata(self) -> None:
        project = DbtProject(
            semantic_models=[],
            metrics=[],
            regular_models=[
                DbtRegularModel(name="raw_events", schema_name="staging",
                                alias="raw_events"),
            ],
        )
        raw = self._convert_with_db_comments(project)
        assert raw.description == "db table comment"
        cols = {c.name: c for c in raw.fields}
        assert cols["event_id"].description == "db comment on event_id"


class TestForeignEntityJoinsAllPrimaries:
    """Foreign entities must produce relationships to ALL matching primary datasets, not just the first."""

    def test_foreign_entity_joins_both_policy_and_agreement_party_role(self) -> None:
        """policy_amount foreign entity 'policy' matches both policy and agreement_party_role."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="policy_amount",
                model="policy_amount",
                entities=[
                    DbtEntity(name="policy_amount", type="primary", expr="Policy_Amount_Identifier"),
                    DbtEntity(name="policy", type="foreign", expr="Policy_Identifier"),
                ],
                measures=[
DbtMeasure(name="total", agg="sum", expr="amount")
                ,
                ],
            ),
            DbtSemanticModel(
                name="policy",
                model="policy",
                entities=[DbtEntity(name="policy", type="primary", expr="Policy_Identifier")],
                dimensions=[DbtDimension(name="policy_number", type="categorical"),
                ],
            ),
            DbtSemanticModel(
                name="agreement_party_role",
                model="agreement_party_role",
                entities=[DbtEntity(name="policy", type="primary", expr="agreement_identifier")],
                dimensions=[DbtDimension(name="party_role_code", type="categorical"),
                ],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test", target_dialect="duckdb").convert()
        pa = next(m for m in result.datasets if m.name == "policy_amount")
        targets = {j.to for j in pa.relationships}
        assert "policy" in targets, f"Missing direct relationship to policy. Relationships: {targets}"
        assert "agreement_party_role" in targets, (
            f"Missing relationship to agreement_party_role. Relationships: {targets}"
        )

    def test_foreign_entity_single_primary_unchanged(self) -> None:
        """Foreign entity with one matching primary still works."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[
                    DbtEntity(name="order_id", type="primary"),
                    DbtEntity(name="customer", type="foreign", expr="customer_id"),
                ],
            ),
            DbtSemanticModel(
                name="customers",
                model="customers",
                entities=[DbtEntity(name="customer", type="primary", expr="id")],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        assert len([j for j in orders.relationships if j.to == "customers"]) == 1


class TestMetricFilterDimensionQualification:
    """Metric filters referencing cross-dataset dimensions must be qualified at ingestion time."""

    def test_filter_dim_on_peer_model_gets_qualified(self) -> None:
        """Dimension('claim_amount__has_loss_payment') where dim is on loss_payment, not claim_amount."""
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="claim_amount",
                    model="claim_amount",
                    entities=[
                        DbtEntity(name="claim_amount", type="primary", expr="claim_amount_identifier"),
                    ],
                    dimensions=[DbtDimension(name="amount_type_code", type="categorical"),
                    ],
                    measures=[
DbtMeasure(name="total_claim_amount", agg="sum", expr="claim_amount")
                    ,
                    ],
                ),
                DbtSemanticModel(
                    name="loss_payment",
                    model="loss_payment",
                    entities=[
                        DbtEntity(name="claim_amount", type="primary", expr="Claim_Amount_Identifier"),
                    ],
                    dimensions=[DbtDimension(name="has_loss_payment", type="categorical", expr="1"),
                    ],
                ),
            ],
            metrics=[
                DbtMetric(
                    name="loss_payment_amount",
                    type="simple",
                    label="Loss Payment Amount",
                    type_params=DbtMetricTypeParams(measure="total_claim_amount"),
                    filter="{{Dimension('claim_amount__has_loss_payment')}} = 1",
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test", target_dialect="duckdb").convert()
        ca = next(m for m in result.datasets if m.name == "claim_amount")
        # The filtered metric becomes a (field with .filter) + (DatasetMetric
        # pointing at it). Find the field carrying the filter.
        filtered_cols = [c for c in ca.fields if c.filter is not None]
        assert len(filtered_cols) == 1, "Filtered field not created"
        actual_filter = filtered_cols[0].filter or ""
        assert "loss_payment.has_loss_payment" in actual_filter, (
            f"Filter not qualified: {actual_filter!r}"
        )
        # And the DatasetMetric references that field.
        loss_metric = next(m for m in ca.metrics if m.name == "loss_payment_amount")
        assert loss_metric.label == "Loss Payment Amount"
        assert loss_metric.expression == f"sum({filtered_cols[0].name})"

    def test_filter_dim_on_source_model_is_a_path(self) -> None:
        """Dimension('orders__status') where status exists on orders → the path 'orders.status'."""
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="orders", type="primary", expr="id")],
                    dimensions=[DbtDimension(name="status", type="categorical"),
                    ],
                    measures=[
DbtMeasure(name="revenue", agg="sum", expr="amount")
                    ,
                    ],
                ),
            ],
            metrics=[
                DbtMetric(
                    name="active_revenue",
                    type="simple",
                    label="Active Revenue",
                    type_params=DbtMetricTypeParams(measure="revenue"),
                    filter="{{Dimension('orders__status')}} = 'active'",
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        filtered_cols = [c for c in orders.fields if c.filter is not None]
        assert len(filtered_cols) == 1
        assert filtered_cols[0].filter == "orders.status = 'active'", (
            f"Got: {filtered_cols[0].filter!r}"
        )
        active_rev = next(m for m in orders.metrics if m.name == "active_revenue")
        assert active_rev.label == "Active Revenue"
        assert not result.datasets[0].hidden


class TestJoinTypeFromDbt:
    """dbt entity-based relationships should use JoinType.INNER."""

    def test_foreign_entity_join_is_inner(self) -> None:
        """Foreign entity relationship gets join_type=inner."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[
                    DbtEntity(name="order_id", type="primary"),
                    DbtEntity(name="customer", type="foreign", expr="customer_id"),
                ],
            ),
            DbtSemanticModel(
                name="customers",
                model="customers",
                entities=[DbtEntity(name="customer", type="primary", expr="id")],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        cust_join = next(j for j in orders.relationships if j.to == "customers")
        assert str(cust_join.join_type) == "inner"

    def test_peer_join_is_inner(self) -> None:
        """Peer relationship (shared primary entity) gets join_type=inner."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="claim",
                model="claim",
                entities=[DbtEntity(name="claim_identifier", type="primary")],
            ),
            DbtSemanticModel(
                name="claim_coverage",
                model="claim_coverage",
                entities=[DbtEntity(name="claim_identifier", type="primary")],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        claim = next(m for m in result.datasets if m.name == "claim")
        cov_join = next(j for j in claim.relationships if j.to == "claim_coverage")
        assert str(cov_join.join_type) == "inner"

    def test_inner_join_not_mirrored(self) -> None:
        """No auto-mirror — the single A→B INNER edge answers the
        reverse orientation."""
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="policy_amount",
                model="policy_amount",
                entities=[
                    DbtEntity(name="policy_amount", type="primary", expr="id"),
                    DbtEntity(name="policy", type="foreign", expr="policy_id"),
                ],
            ),
            DbtSemanticModel(
                name="policy",
                model="policy",
                entities=[DbtEntity(name="policy", type="primary", expr="id")],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        policy = next(m for m in result.datasets if m.name == "policy")
        policy_amount = next(m for m in result.datasets if m.name == "policy_amount")
        # No stored reverse edge; the inverted forward edge answers the hop.
        assert not any(j.to == "policy_amount" for j in policy.relationships)
        reverse = edges_between(source=policy, target=policy_amount)[0]
        assert str(reverse.join_type) == "inner"
        assert reverse.column_pairs == [("id", "policy_id")]


class TestColumnNamingS4:
    """S4 specifics: field-name resolution rules in _convert_measures."""

    def test_non_identifier_expr_uses_first_name_col_suffix(self) -> None:
        """Q-I: a SQL fragment expr (not a bare identifier) gets the first
        dbt measure's name + ``_col`` as the SLayer field name.
        """
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                measures=[
                    DbtMeasure(name="line_total", agg="sum", expr="amount * quantity"),
                    DbtMeasure(name="line_max", agg="max", expr="amount * quantity"),
                ],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = result.datasets[0]

        # One field for the SQL fragment, named after the first dbt measure.
        col_names = {c.name for c in orders.fields}
        assert "line_total_col" in col_names
        line_col = next(c for c in orders.fields if c.name == "line_total_col")
        assert line_col.sql == "amount * quantity"
        assert line_col.allowed_aggregations is None
        assert line_col.format is not None
        assert line_col.format.type == NumberFormatType.FLOAT

        # DatasetMetrics point at that field with their respective aggs.
        by_name = {m.name: m for m in orders.metrics}
        assert by_name["line_total"].expression == "sum(line_total_col)"
        assert by_name["line_max"].expression == "max(line_total_col)"

    def test_column_name_collision_with_measure_name_suffixed_with_col(self) -> None:
        """Q-2: when the natural field name (= the bare expr) would collide
        with a DatasetMetric name, suffix the field with ``_col``.
        """
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                measures=[
                    # expr == name → field would naturally be named "revenue",
                    # but the DatasetMetric for this same dbt measure is also
                    # named "revenue". Suffix the field to break the tie.
                    DbtMeasure(name="revenue", agg="sum", expr="revenue"),
                ],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = result.datasets[0]

        col_names = {c.name for c in orders.fields}
        assert "revenue_col" in col_names
        # Bare "revenue" must NOT also be a field — it's the DatasetMetric name.
        assert "revenue" not in col_names

        rev_meas = next(m for m in orders.metrics if m.name == "revenue")
        assert rev_meas.expression == "sum(revenue_col)"

    def test_label_and_description_on_model_measure_only(self) -> None:
        """Q-D: label/description live on the DatasetMetric verbatim — no
        ``Default aggregation: …`` tail, and the field itself has neither.
        """
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                measures=[
                    DbtMeasure(
                        name="revenue",
                        agg="sum",
                        expr="amount",
                        label="Revenue",
                        description="Total revenue",
                    ),
                ],
            ),
        ])
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = result.datasets[0]

        amount_col = next(c for c in orders.fields if c.name == "amount")
        assert amount_col.label is None
        assert amount_col.description is None

        rev = next(m for m in orders.metrics if m.name == "revenue")
        assert rev.label == "Revenue"
        assert rev.description == "Total revenue"


class TestDbtMeasureToModelMeasure:
    """Step 7 (Q-1, Q-5, Q-6): metrics fold into DatasetMetrics, not SlayerQuery dicts."""

    def test_ratio_metric_becomes_model_measure(self, aov_ratio_project) -> None:
        result = DbtToSlayerConverter(project=aov_ratio_project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")

        aov = next(m for m in orders.metrics if m.name == "aov")
        # Q-5: bare DatasetMetric names — expression refs total_amount / order_count.
        # Ratio denominators are NULL-guarded with nullif(den, 0).
        assert aov.expression == "total_amount / nullif(order_count, 0)"

    def test_cumulative_metric_becomes_model_measure(self) -> None:
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[
                        DbtMeasure(name="revenue", agg="sum", expr="amount"),
                    ],
                ),
            ],
            metrics=[
                DbtMetric(
                    name="cumulative_revenue",
                    type="cumulative",
                    type_params=DbtMetricTypeParams(measure="revenue"),
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        cum = next(m for m in orders.metrics if m.name == "cumulative_revenue")
        assert cum.expression == "cumsum(revenue)"


class TestFindMetricSourceModelRatio:
    """Q-E regression: _find_metric_source_model must walk numerator/denominator."""

    def test_find_metric_source_model_resolves_ratio_numerator_denominator(
        self, aov_ratio_project
    ) -> None:
        """A ratio metric whose source is reachable only through its
        numerator (or denominator) must still resolve."""
        result = DbtToSlayerConverter(project=aov_ratio_project, data_source="test").convert()
        # Source resolution worked — the DatasetMetric ended up on orders.
        orders = next(m for m in result.datasets if m.name == "orders")
        assert any(m.name == "aov" for m in orders.metrics), (
            "Ratio metric source dataset not resolved via numerator/denominator"
        )


class TestMultiSourceMetricRouting:
    """Metrics whose inputs span multiple semantic models must be routed to
    ``unconverted_metrics`` rather than silently anchored to whichever dataset
    happens to be discovered first (CodeRabbit 1a)."""

    def test_derived_metric_spanning_two_models_is_unconverted(self) -> None:
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[DbtMeasure(name="total_amount", agg="sum", expr="amount")],
                ),
                DbtSemanticModel(
                    name="customers",
                    model="customers",
                    entities=[DbtEntity(name="customer_id", type="primary", expr="id")],
                    measures=[DbtMeasure(name="customer_count", agg="count", expr="id")],
                ),
            ],
            metrics=[
                # Derived metric whose two referenced measures live on
                # different semantic models.
                DbtMetric(
                    name="amount_per_customer",
                    type="derived",
                    type_params=DbtMetricTypeParams(
                        expr="total_amount / customer_count",
                        metrics=[
                            DbtMetricInput(name="total_amount"),
                            DbtMetricInput(name="customer_count"),
                        ],
                    ),
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()

        orders = next(m for m in result.datasets if m.name == "orders")
        customers = next(m for m in result.datasets if m.name == "customers")
        assert not any(m.name == "amount_per_customer" for m in orders.metrics), (
            "Cross-dataset derived metric should not be anchored to 'orders'"
        )
        assert not any(m.name == "amount_per_customer" for m in customers.metrics), (
            "Cross-dataset derived metric should not be anchored to 'customers'"
        )
        assert any(
            u.metric_name == "amount_per_customer" for u in result.unconverted_metrics
        ), "Cross-dataset derived metric should be routed to unconverted_metrics"

    def test_ratio_metric_spanning_two_models_is_unconverted(self) -> None:
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[DbtMeasure(name="total_amount", agg="sum", expr="amount")],
                ),
                DbtSemanticModel(
                    name="customers",
                    model="customers",
                    entities=[DbtEntity(name="customer_id", type="primary", expr="id")],
                    measures=[DbtMeasure(name="customer_count", agg="count", expr="id")],
                ),
            ],
            metrics=[
                DbtMetric(
                    name="amount_per_customer_ratio",
                    type="ratio",
                    type_params=DbtMetricTypeParams(
                        numerator=DbtMetricInput(name="total_amount"),
                        denominator=DbtMetricInput(name="customer_count"),
                    ),
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()

        orders = next(m for m in result.datasets if m.name == "orders")
        customers = next(m for m in result.datasets if m.name == "customers")
        assert not any(m.name == "amount_per_customer_ratio" for m in orders.metrics)
        assert not any(m.name == "amount_per_customer_ratio" for m in customers.metrics)
        assert any(
            u.metric_name == "amount_per_customer_ratio"
            for u in result.unconverted_metrics
        )


class TestUnfilteredSimpleMetricResolution:
    """An unfiltered simple metric is not materialized as a DatasetMetric; any
    derived/ratio expression that references it must resolve to the backing
    measure's name instead of the (non-existent) metric name (CodeRabbit 1b).
    """

    def test_derived_metric_referencing_unfiltered_simple_metric_uses_backing_measure(self) -> None:
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[DbtMeasure(name="total_amount", agg="sum", expr="amount")],
                ),
            ],
            metrics=[
                # Simple unfiltered metric — _convert_simple_metric returns
                # without creating a DatasetMetric for this one.
                DbtMetric(
                    name="amount_metric",
                    type="simple",
                    type_params=DbtMetricTypeParams(measure="total_amount"),
                ),
                # Derived metric referencing the simple metric by name.
                DbtMetric(
                    name="double_amount",
                    type="derived",
                    type_params=DbtMetricTypeParams(
                        expr="amount_metric * 2",
                        metrics=[DbtMetricInput(name="amount_metric")],
                    ),
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")

        measure_names = {m.name for m in orders.metrics}
        assert "amount_metric" not in measure_names, (
            "Unfiltered simple metric should not be materialized as a DatasetMetric"
        )
        double = next(m for m in orders.metrics if m.name == "double_amount")
        assert "amount_metric" not in double.text, (
            f"Derived expression must not reference unmaterialized metric name; got {double.expression!r}"
        )
        assert "total_amount" in double.text, (
            f"Derived expression should reference backing measure 'total_amount'; got {double.expression!r}"
        )

    def test_ratio_metric_referencing_unfiltered_simple_metric_uses_backing_measure(self) -> None:
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[
                        DbtMeasure(name="total_amount", agg="sum", expr="amount"),
                        DbtMeasure(name="order_count", agg="count", expr="id"),
                    ],
                ),
            ],
            metrics=[
                DbtMetric(
                    name="amount_metric",
                    type="simple",
                    type_params=DbtMetricTypeParams(measure="total_amount"),
                ),
                DbtMetric(
                    name="count_metric",
                    type="simple",
                    type_params=DbtMetricTypeParams(measure="order_count"),
                ),
                DbtMetric(
                    name="aov_via_metrics",
                    type="ratio",
                    type_params=DbtMetricTypeParams(
                        numerator=DbtMetricInput(name="amount_metric"),
                        denominator=DbtMetricInput(name="count_metric"),
                    ),
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        aov = next(m for m in orders.metrics if m.name == "aov_via_metrics")
        # Ratio denominators are NULL-guarded with nullif(den, 0).
        assert aov.expression == "total_amount / nullif(order_count, 0)", (
            f"Ratio expression should reference backing measures, got {aov.expression!r}"
        )


class TestDbtConversionErrorOnDimMeasureCollision:
    """Q-G: a semantic model whose dim and measure share a name must hard-fail."""

    def test_dim_measure_name_collision_raises_dbt_conversion_error(self) -> None:
        project = DbtProject(semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                dimensions=[DbtDimension(name="amount", type="categorical")],
                measures=[DbtMeasure(name="amount", agg="sum", expr="amount")],
            ),
        ])
        converter = DbtToSlayerConverter(project=project, data_source="test")
        with pytest.raises(DbtConversionError) as exc_info:
            converter.convert()
        msg = str(exc_info.value)
        assert "orders" in msg
        assert "amount" in msg


class TestTransformNamedMeasures:
    """A dbt measure named after a SLayer transform imports like any other."""

    @pytest.mark.parametrize("name", ["cumsum", "rank"])
    def test_transform_named_measure_is_imported(self, name: str) -> None:
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="orders",
                    model="orders",
                    entities=[DbtEntity(name="order_id", type="primary", expr="id")],
                    measures=[
                        DbtMeasure(name="total", agg="sum", expr="amount"),
                        DbtMeasure(name=name, agg="sum", expr="amount"),
                    ],
                ),
            ],
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()

        orders = next(m for m in result.datasets if m.name == "orders")
        assert {"total", name} <= {m.name for m in orders.metrics}
        assert not any(u.metric_name == name for u in result.unconverted_metrics)


# ---------------------------------------------------------------------------
# dbt converter pure rename — STRING → TEXT, NUMBER → DOUBLE.
# ---------------------------------------------------------------------------


class TestDbtConverterRenamedDataTypes:
    """Categorical dim → TEXT (was STRING), measure field → DOUBLE (was
    NUMBER), time dim → TIMESTAMP (unchanged)."""

    def test_categorical_dim_is_text(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        status = next(d for d in orders.fields if d.name == "status")
        assert status.datatype == DataType.STRING

    def test_time_dim_is_timestamp(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        order_date = next(d for d in orders.fields if d.name == "order_date")
        assert order_date.datatype == DataType.DATETIME

    def test_measure_column_is_double(self) -> None:
        project = _make_simple_project()
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        amount = next(c for c in orders.fields if c.name == "amount")
        assert amount.datatype == DataType.FLOAT


def test_entity_metadata_merged_into_reused_pk_column() -> None:
    """When a primary/unique entity's field already exists (e.g. as a
    dimension), the entity's role/label/description/meta is carried onto the
    reused field instead of dropped — without clobbering values it already has.
    """
    project = DbtProject(
        semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                dimensions=[
                    DbtDimension(
                        name="id",
                        type="categorical",
                        description="dimension-owned description",
                    ),
                ],
                entities=[
                    DbtEntity(
                        name="order",
                        type="primary",
                        expr="id",
                        label="Order ID",
                        description="entity-owned description",
                        role="order_key",
                        config=DbtConfig(meta={"source": "crm"}),
                    ),
                ],
                measures=[DbtMeasure(name="total", agg="sum", expr="amount")],
            ),
        ],
        metrics=[],
    )
    result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
    orders = next(m for m in result.datasets if m.name == "orders")
    id_col = next(c for c in orders.fields if c.name == "id")

    assert id_col.name in orders.primary_key
    # Existing dimension description is preserved (entity does not clobber it).
    assert id_col.description == "dimension-owned description"
    # Blank label is filled from the entity.
    assert id_col.label == "Order ID"
    # Entity meta (config.meta + role) is carried onto the reused field.
    assert id_col.meta is not None
    assert id_col.meta.get("role") == "order_key"
    assert id_col.meta.get("source") == "crm"


class TestJoinKeyColumns:
    """Relationship keys name declared base fields: an uncovered foreign entity gets a
    hidden field; a non-bare entity ``expr`` cannot key a relationship."""

    def test_uncovered_foreign_entity_synthesises_hidden_column(self) -> None:
        result = DbtToSlayerConverter(
            project=_make_simple_project(), data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        fk = orders.get_field("customer_id")
        assert fk is not None
        assert fk.hidden is True
        assert fk.is_base
        assert orders.relationships[0].column_pairs == [("customer_id", "id")]

    def test_foreign_entity_covered_by_a_dimension_reuses_it(self) -> None:
        project = _make_simple_project()
        orders_sm = next(sm for sm in project.semantic_models if sm.name == "orders")
        orders_sm.dimensions.append(DbtDimension(name="customer_id", type="categorical"))
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        fks = [c for c in orders.fields if c.name == "customer_id"]
        assert len(fks) == 1
        assert fks[0].hidden is False

    def test_non_bare_foreign_expr_skips_the_join(self) -> None:
        project = _make_simple_project()
        orders_sm = next(sm for sm in project.semantic_models if sm.name == "orders")
        orders_sm.entities = [
            DbtEntity(name="order_id", type="primary", expr="id"),
            DbtEntity(name="customer_id", type="foreign", expr="CAST(cust AS INT)"),
        ]
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        assert orders.relationships == []
        assert any(
            w.dataset_name == "orders" and "CAST(cust AS INT)" in w.message
            for w in result.warnings)

    def test_dimension_named_like_the_fk_but_reading_another_column_keys_the_join_on_a_hidden_reader(self) -> None:
        project = _make_simple_project()
        orders_sm = next(sm for sm in project.semantic_models if sm.name == "orders")
        orders_sm.dimensions.append(DbtDimension(
            name="customer_id", type="categorical", expr="billing_customer_id"))
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        (join,) = orders.relationships
        assert (join.to, join.from_columns) == ("customers", ["customer_id_raw"])
        fields = {f["name"]: f for f in orders.model_dump(mode="json", exclude_none=True)["fields"]}
        assert fields["customer_id_raw"].get("expression") == "customer_id"
        assert fields["customer_id"].get("expression") == "billing_customer_id"
        assert not any(
            w.dataset_name == "orders" and "customer_id" in w.message
            for w in result.warnings)

    def test_target_key_named_by_a_derived_column_keys_the_join_on_the_physical_column(self) -> None:
        project = _make_simple_project()
        customers_sm = next(sm for sm in project.semantic_models if sm.name == "customers")
        customers_sm.dimensions.append(DbtDimension(
            name="id", type="categorical", expr="LOWER(id)"))
        result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        customers = next(m for m in result.datasets if m.name == "customers")
        (join,) = orders.relationships
        assert (join.to, join.to_columns) == ("customers", ["id_raw"])
        key = next(f for f in customers.model_dump(mode="json", exclude_none=True)["fields"] if f["name"] == "id_raw")
        assert (key.get("hidden"), key.get("expression")) == (True, "id")
        assert customers.primary_key == ["id_raw"]
        dim = customers.get_field("id")
        assert dim is not None
        assert dim.name not in customers.primary_key
        assert not any("customers" in w.message and "id" in w.message for w in result.warnings)


def test_non_bare_primary_entity_expr_declares_no_key_column() -> None:
    project = _make_simple_project()
    customers_sm = next(sm for sm in project.semantic_models if sm.name == "customers")
    customers_sm.entities = [DbtEntity(name="customer_id", type="primary", expr="LOWER(id)")]
    result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
    orders = next(m for m in result.datasets if m.name == "orders")
    customers = next(m for m in result.datasets if m.name == "customers")
    assert customers.get_field("LOWER(id)") is None
    assert orders.relationships == []
    assert any("LOWER(id)" in w.message for w in result.warnings)


@pytest.mark.parametrize("pk_expr", ["customer.id", "LOWER(id)"])
def test_non_column_primary_expr_skips_foreign_and_peer_joins(pk_expr) -> None:
    project = _make_simple_project()
    customers_sm = next(sm for sm in project.semantic_models if sm.name == "customers")
    customers_sm.entities = [DbtEntity(name="customer_id", type="primary", expr=pk_expr)]
    project.semantic_models.append(DbtSemanticModel(
        name="customers_ext", model="customers_ext",
        entities=[DbtEntity(name="customer_id", type="primary", expr="id")],
    ))
    result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
    models = {m.name: m for m in result.datasets}
    assert [j.to for j in models["orders"].relationships] == ["customers_ext"]
    assert models["customers"].relationships == []  # peer → customers_ext
    assert any(pk_expr in w.message for w in result.warnings)


def test_primary_entity_shorthand_marks_the_dimension_reading_it() -> None:
    project = _make_simple_project()
    customers_sm = next(sm for sm in project.semantic_models if sm.name == "customers")
    customers_sm.entities = []
    customers_sm.primary_entity = "customer_id"
    customers_sm.dimensions.append(DbtDimension(name="customer_id", type="categorical"))
    result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
    customers = next(m for m in result.datasets if m.name == "customers")
    key = customers.get_field("customer_id")
    assert key is not None
    assert key.name in customers.primary_key


def test_quoted_foreign_entity_expr_keys_the_join() -> None:
    project = _make_simple_project()
    orders_sm = next(sm for sm in project.semantic_models if sm.name == "orders")
    orders_sm.entities = [
        DbtEntity(name="order_id", type="primary", expr="id"),
        DbtEntity(name="customer_id", type="foreign", expr='"CustomerID"'),
    ]
    result = DbtToSlayerConverter(project=project, data_source="test_db").convert()
    orders = next(m for m in result.datasets if m.name == "orders")
    fk = orders.get_field("CustomerID")
    assert orders.relationships[0].column_pairs == [("CustomerID", "id")]
    assert fk is not None
    assert fk.physical_name == "CustomerID"


def _renamed_keys_project() -> DbtProject:
    """dbt over the ``tests._dev1902_fixtures`` tables, keys covered by renamed dimensions."""
    return DbtProject(
        semantic_models=[
            DbtSemanticModel(
                name="orders", model="orders",
                entities=[
                    DbtEntity(name="order", type="primary", expr="order_pk"),
                    DbtEntity(name="customer", type="foreign", expr="cust_fk"),
                ],
                dimensions=[
                    DbtDimension(name="customer_id", type="categorical", expr="cust_fk"),
                    DbtDimension(name="status", type="categorical"),
                ],
                measures=[DbtMeasure(name="total_amount", agg="sum", expr="amount")],
            ),
            DbtSemanticModel(
                name="customers", model="customers",
                entities=[DbtEntity(name="customer", type="primary", expr="customer_pk")],
                dimensions=[
                    DbtDimension(name="customer_key", type="categorical", expr="customer_pk"),
                    DbtDimension(name="name", type="categorical"),
                ],
            ),
        ],
        metrics=[],
    )


def _renamed_keys_datasets() -> list[SlayerDataset]:
    return DbtToSlayerConverter(project=_renamed_keys_project(), data_source="test").convert().datasets


@pytest.fixture(params=["sqlite", "duckdb"])
async def renamed_keys_engine(request):
    async for engine in make_exec_engine(request, datasets=_renamed_keys_datasets()):
        yield engine


class TestEntityExprResolvesPhysically:
    """An entity ``expr`` is a physical column: it keys the relationship through the field reading it."""

    def test_keys_resolve_to_the_renamed_dimensions(self) -> None:
        models = {m.name: m for m in _renamed_keys_datasets()}
        assert models["orders"].relationships[0].column_pairs == [("customer_id", "customer_key")]
        assert models["orders"].get_field("cust_fk") is None
        assert models["customers"].get_field("customer_pk") is None
        key = models["customers"].get_field("customer_key")
        assert key is not None
        assert key.name in models["customers"].primary_key

    async def test_join_executes_over_the_renamed_keys(self, renamed_keys_engine) -> None:
        resp = await renamed_keys_engine.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.name"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "amt"}],
        }))
        assert cells(resp, dim_suffix="customers.name", metric="amt") == AMOUNT_BY_CUSTOMER
