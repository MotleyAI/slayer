"""Population inference selection + determination-item extraction.

Metadata-only: exercises the selection core (``infer_population``) and the
determination-item extractor (``determination_items``) against small
topologies, plus the ``source_model``-optional relaxation on ``SlayerQuery``.
No SQL is executed here — executed-value parity lives in
``test_dev1866_execution.py``.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.enums import TimeGranularity
from slayer.core.errors import PopulationErrorReason, PopulationInferenceError
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import QueryDimension, SlayerQuery, TimeDimension
from slayer.engine.population.inference import (
    PopulationChoice,
    determination_items,
    infer_population,
)
from slayer.storage.yaml_storage import YAMLStorage

from tests import _conditioned_fixtures as cf
from tests._dev1866_fixtures import (
    DS_CHAIN,
    DS_NAMED,
    chain_datasets_by_name,
    make_inference_storage,
    named_datasets_by_name,
)


@pytest.fixture
async def storage():
    return await make_inference_storage()


# --------------------------------------------------------------------------- #
# source_model becomes optional (core relaxation).
# --------------------------------------------------------------------------- #
class TestSourceModelOptional:
    def test_constructs_without_source_model(self) -> None:
        q = SlayerQuery(dimensions=["customers.region"])
        assert q.population is None

    def test_validates_from_dict_without_source_model(self) -> None:
        q = SlayerQuery.model_validate({"dimensions": ["customers.region"]})
        assert q.population is None
        # No schema bump for this change (design §7): same version as an explicit query.
        assert q.version == SlayerQuery(population="orders").version

    def test_roundtrips_without_source_model(self) -> None:
        q = SlayerQuery(dimensions=["customers.region"])
        dumped = q.model_dump(mode="json", exclude_none=True)
        assert "source_model" not in dumped
        again = SlayerQuery.model_validate(dumped)
        assert again.population is None

    def test_explicit_source_model_still_accepted(self) -> None:
        assert SlayerQuery(population="orders").population == "orders"


# --------------------------------------------------------------------------- #
# Selection: infer_population chooses the fewest-hops viable determiner.
# --------------------------------------------------------------------------- #
class TestSelection:
    async def test_canonical_picks_coarse_side(self, storage) -> None:
        """dims on customers + a metric on orders ⇒ population = customers."""
        choice = await infer_population(
            query=SlayerQuery.model_validate({
                "dimensions": ["customers.region"],
                "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
            }),
            storage=storage,
        )
        assert isinstance(choice, PopulationChoice)
        assert choice.dataset_name == "customers"
        assert choice.data_source == DS_CHAIN

    async def test_measure_does_not_shift_population(self, storage) -> None:
        with_measure = await infer_population(
            query=SlayerQuery.model_validate({
                "dimensions": ["customers.region"],
                "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
            }),
            storage=storage,
        )
        without_measure = await infer_population(
            query=SlayerQuery(dimensions=["customers.region"]),
            storage=storage,
        )
        assert with_measure.dataset_name == without_measure.dataset_name == "customers"

    async def test_field_filter_never_moves_the_anchor(self, storage) -> None:
        """A field-typed filter on orders is not a determination item."""
        choice = await infer_population(
            query=SlayerQuery(
                dimensions=["customers.region"],
                filters=["orders.status = 'ok'"],
            ),
            storage=storage,
        )
        assert choice.dataset_name == "customers"

    async def test_measure_typed_filter_does_not_participate(self, storage) -> None:
        """An aggregation-bearing filter is dropped ⇒ population unchanged."""
        choice = await infer_population(
            query=SlayerQuery(
                dimensions=["customers.region"],
                filters=["sum(orders.amount) > 100"],
            ),
            storage=storage,
        )
        assert choice.dataset_name == "customers"

    async def test_saved_measure_filter_does_not_participate(self, storage) -> None:
        """A filter on a saved metric (orders.revenue) is dropped ⇒ customers."""
        choice = await infer_population(
            query=SlayerQuery(
                dimensions=["customers.region"],
                filters=["orders.revenue > 100"],
            ),
            storage=storage,
        )
        assert choice.dataset_name == "customers"

    async def test_saved_measure_filter_via_named_join_does_not_participate(
        self, storage
    ) -> None:
        """Saved metric behind a named relationship (``tickets.reporter.handled``) is dropped ⇒ tickets."""
        choice = await infer_population(
            query=SlayerQuery(
                dimensions=["tickets.subject"],
                filters=["tickets.reporter.handled > 0"],
            ),
            storage=storage,
        )
        assert choice.dataset_name == "tickets"
        assert choice.data_source == DS_NAMED

    async def test_raw_row_mode_uses_same_rule(self, storage) -> None:
        choice = await infer_population(
            query=SlayerQuery(
                dimensions=["customers.region"],
                distinct_dimension_values=False,
            ),
            storage=storage,
        )
        assert choice.dataset_name == "customers"

    async def test_to_many_hop_disqualifies_a_candidate(self, storage) -> None:
        """basket cannot to-one-determine basket_items.sku ⇒ the child wins."""
        choice = await infer_population(
            query=SlayerQuery(dimensions=["basket.id", "basket_items.sku"]),
            storage=storage,
        )
        assert choice.dataset_name == "basket_items"

    async def test_undeclared_cardinality_but_unique_key_covered(self, storage) -> None:
        """events → days is provably to-one via the days.id primary key."""
        choice = await infer_population(
            query=SlayerQuery(dimensions=["events.kind", "days.label"]),
            storage=storage,
        )
        assert choice.dataset_name == "events"

    async def test_hop_sum_selection_over_multiple_items(self, storage) -> None:
        """customers pays 0+1 hops, orders pays 1+2 — the lower total wins."""
        choice = await infer_population(
            query=SlayerQuery(
                dimensions=["customers.region", "customers.regions.name"],
            ),
            storage=storage,
        )
        assert choice.dataset_name == "customers"

    async def test_sql_functional_aggregate_filter_excluded(self, storage) -> None:
        """A SQL-style ``sum(orders.amount) = 100`` filter is aggregate-typed and
        must not pull the population to orders (parity with the colon form)."""
        choice = await infer_population(
            query=SlayerQuery(
                dimensions=["customers.region"],
                filters=["sum(orders.amount) = 100"],
            ),
            storage=storage,
        )
        assert choice.dataset_name == "customers"

    async def test_metric_anchors_scope_the_datasource(self, storage) -> None:
        """A metric homed in another datasource joins scoping: no datasource holds both, so it fails closed."""
        query = SlayerQuery.model_validate({
            "dimensions": ["customers.region"],
            "metrics": [{"metric": "count(widgets.x)", "alias": "wc"}],
        })
        with pytest.raises(PopulationInferenceError) as ei:
            await infer_population(query=query, storage=storage)
        assert ei.value.reason is PopulationErrorReason.NO_DATASOURCE


# --------------------------------------------------------------------------- #
# Determination-item extraction rules.
# --------------------------------------------------------------------------- #
class TestDeterminationItems:
    def _items(self, query: SlayerQuery, **kw) -> set[str]:
        return set(determination_items(
            query, datasets_by_name=chain_datasets_by_name(), **kw
        ))

    def test_field_filters_never_participate(self) -> None:
        items = self._items(SlayerQuery(
            dimensions=["customers.region"],
            filters=["orders.status = 'ok'"],
        ))
        assert items == {"customers.region"}

    def test_time_dimensions_participate(self) -> None:
        items = self._items(SlayerQuery(
            dimensions=["customers.region"],
            time_dimensions=[TimeDimension(
                field="orders.ordered_at", granularity=TimeGranularity.MONTH,
            )],
        ))
        assert items == {"customers.region", "orders.ordered_at"}

    def test_order_entries_do_not_participate(self) -> None:
        items = self._items(SlayerQuery.model_validate({
            "dimensions": ["customers.region"],
            "order": [{"field": "orders.amount", "direction": "desc"}],
        }))
        assert items == {"customers.region"}

    def test_a_filter_condition_never_participates_however_the_aggregate_is_written(self) -> None:
        cohort = "sum(orders.amount, partition_by=customers.id)"
        items = [self._items(SlayerQuery.model_validate({"dimensions": [{"field": f, "alias": "d"}]}))
                 for f in (f"{cohort} FILTER (WHERE orders.status = 'ok')",
                           f"({cohort}) FILTER (WHERE orders.status = 'ok')")]
        assert items[0] == items[1] == {"customers.id"}

    def test_measures_never_participate(self) -> None:
        items = self._items(SlayerQuery.model_validate({
            "dimensions": ["customers.region"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
        }))
        assert items == {"customers.region"}

    def test_saved_measure_filter_ref_dropped(self) -> None:
        items = self._items(SlayerQuery(
            dimensions=["customers.region"],
            filters=["orders.revenue > 100"],
        ))
        assert items == {"customers.region"}

    def test_saved_measure_via_named_join_ref_dropped(self) -> None:
        """Owner found by walking the relationship path ⇒ a named-relationship saved metric is dropped."""
        items = set(determination_items(
            SlayerQuery(
                dimensions=["tickets.subject"],
                filters=["tickets.reporter.handled > 0"],
            ),
            datasets_by_name=named_datasets_by_name(),
        ))
        assert items == {"tickets.subject"}

    def test_filter_column_sharing_an_aggregation_name_does_not_participate(self) -> None:
        """A filter on a field sharing an aggregation's name is still a filter, never a determination item."""
        items = set(determination_items(
            SlayerQuery(
                dimensions=["tickets.subject"],
                filters=["tickets.reporter.score > 0"],
            ),
            datasets_by_name=named_datasets_by_name(),
        ))
        assert items == {"tickets.subject"}

    def test_aggregation_filter_dropped(self) -> None:
        items = self._items(SlayerQuery(
            dimensions=["customers.region"],
            filters=["sum(orders.amount) > 100"],
        ))
        assert items == {"customers.region"}

    def test_computed_dim_row_valued_ref_participates(self) -> None:
        items = self._items(SlayerQuery(dimensions=[
            QueryDimension(field="customers.tier", alias="t"),
        ]))
        assert items == {"customers.tier"}

    def test_computed_dim_excludes_refs_inside_aggregation(self) -> None:
        items = self._items(SlayerQuery(dimensions=[
            "customers.region",
            QueryDimension(field="sum(orders.amount)", alias="tot"),
        ]))
        assert items == {"customers.region"}

    def test_computed_dim_partition_by_participates(self) -> None:
        items = self._items(SlayerQuery(dimensions=[
            QueryDimension(
                field="sum(orders.amount, partition_by=customers.tier)",
                alias="share",
            ),
        ]))
        assert items == {"customers.tier"}

    def test_model_level_filters_never_participate(self) -> None:
        models = chain_datasets_by_name()
        models["customers"] = models["customers"].model_copy(
            update={"filter": ["regions.name <> 'Nowhere'"]}
        )
        items = set(determination_items(
            SlayerQuery(dimensions=["customers.region"]), datasets_by_name=models
        ))
        assert items == {"customers.region"}

    def test_items_are_deduped_across_dims_and_filters(self) -> None:
        items = determination_items(
            SlayerQuery(
                dimensions=["customers.region"],
                filters=["customers.region = 'North'"],
            ),
            datasets_by_name=chain_datasets_by_name(),
        )
        assert sorted(items) == ["customers.region"]

    def test_unresolved_variable_is_masked_not_a_ref(self) -> None:
        items = self._items(SlayerQuery(
            dimensions=["customers.region"],
            filters=["customers.region = {reg}"],
        ))
        assert items == {"customers.region"}

    def test_ref_introduced_only_by_variable_value_does_not_participate(self) -> None:
        items = self._items(SlayerQuery(
            dimensions=["customers.region"],
            filters=["customers.region = {reg}"],
            variables={"reg": "customers.tier"},
        ))
        assert items == {"customers.region"}

    def test_runtime_variable_value_does_not_participate(self) -> None:
        # A filter's ``{reg}`` is masked before parsing, so its value never adds a ref.
        items = self._items(
            SlayerQuery(
                dimensions=["customers.region"],
                filters=["customers.region = {reg}"],
            ),
        )
        assert items == {"customers.region"}


# --------------------------------------------------------------------------- #
# Conditioned hops determine by their proof (spec: models/relationship-conditions › A conditioned hop's cardinality
# is proven, declared or unproven; › Conditioned hops work wherever hops work)
# --------------------------------------------------------------------------- #
async def _conditioned_storage(tmp_path: Path, datasets: list[SlayerDataset]) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig(name=cf.DS, type="sqlite", database=":memory:"))
    for dataset in datasets:
        await storage.save_dataset(dataset, _validate=False)
    return storage


class TestConditionedHops:
    async def test_a_band_hop_determines_its_grade(self, tmp_path: Path) -> None:
        storage = await _conditioned_storage(tmp_path, cf.all_datasets())
        choice = await infer_population(query=SlayerQuery.model_validate(
            {"dimensions": ["emp.ename", "salgrade.grade"]}), storage=storage)
        assert choice.dataset_name == "emp"

    async def test_an_interval_hop_determines_its_version(self, tmp_path: Path) -> None:
        datasets = cf.all_datasets(orders=cf.orders_dataset(relationships=[cf.tier_at_sale()]))
        storage = await _conditioned_storage(tmp_path, datasets)
        choice = await infer_population(query=SlayerQuery.model_validate(
            {"dimensions": ["orders.id", "tier_history.tier"]}), storage=storage)
        assert choice.dataset_name == "orders"

    async def test_an_unproven_band_hop_determines_nothing(self, tmp_path: Path) -> None:
        datasets = cf.all_datasets(salgrade=cf.salgrade_dataset(with_range_key=False))
        storage = await _conditioned_storage(tmp_path, datasets)
        with pytest.raises(PopulationInferenceError):
            await infer_population(query=SlayerQuery.model_validate(
                {"dimensions": ["emp.ename", "salgrade.grade"]}), storage=storage)
