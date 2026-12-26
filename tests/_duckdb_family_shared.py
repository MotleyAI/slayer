"""The DuckDB family's mixins for the shared server checks every Tier-1 server suite runs, seeded as DuckDB."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterable, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema import ingestion
from slayer.storage.yaml_storage import YAMLStorage
from tests import _dev2530_fixtures as dev2530
from tests._array_agg_fixtures import check_array_agg
from tests._array_agg_fixtures import orders_dataset as array_agg_orders
from tests._array_agg_fixtures import orders_statements as array_agg_statements
from tests._cast_fixtures import check_author_casts, check_boolean_casts, check_try_cast_targets
from tests._dev1737_fixtures import (
    DateCase,
    all_datasets as date_datasets,
    assert_case as assert_date_case,
    check_server_scenarios,
    matrix_cases,
    matrix_query,
    server_seed_statements as date_statements,
)
from tests._dev2000_fixtures import (
    DS as TZ_DS,
    NY as TZ_NY,
    ROWS as TZ_ROWS,
    _TYPES as TZ_TYPES,
    Table as TzTable,
    amount as tz_amount,
    day as tz_day,
    instant_typing_queries,
    local as tz_local,
    marks_dataset as tz_marks_dataset,
    marks_table as tz_marks_table,
    orders_dataset as tz_orders_dataset,
    orders_naive_instant_dataset,
    orders_table as tz_orders_table,
    row_values,
)
from tests._dev2018_fixtures import (
    check_bucket_matrix,
    check_mixed,
    server_datasets as bucket_datasets,
    server_statements as bucket_statements,
    with_granularities as bucket_granularities,
)
from tests._dev2046_fixtures import (
    FLAG_TOTALS,
    GT15_TOTALS,
    by_dim as bool_by_dim,
    dev2046_datasets,
    m as bool_metric,
    orders_q as bool_orders_q,
    seed_statements as boolean_statements,
)
from tests._dev2101_fixtures import (
    TABLES as GRAMMAR_TABLES,
    check_filtered_aggregations,
    check_null_ordering,
    check_server_forms,
    check_try_cast,
    ddl as grammar_ddl,
    dev2101_datasets,
)
from tests._dev2120_fixtures import (
    DOCS_ROWS,
    LIB,
    check_library,
    check_native_json,
    contractors_dataset,
    contractors_statements,
    lib_dataset,
    server_table_statements as library_statements,
)
from tests._dev2137_fixtures import assignments_dataset, assignments_statements, check_lists
from tests._dev2217_fixtures import DS as WIDE_TABLE_DS
from tests._dev2457_fixtures import server_statements as window_statements, window_datasets
from tests._dev2457_matrix import CASE_IDS as WINDOW_CASE_IDS, CASES as WINDOW_CASES, WindowCase, check_case
from tests._dev2677_fixtures import SCENARIOS as ORDER_SCENARIOS, Shape, ordered_rows, retail_engine, run_shape
from tests._dotted_schema import DOTTED, DottedSchemaChecks, Seed, seed_statements as dotted_statements
from tests._duckdb_family import FamilyProvider, family_storage, fresh_namespace, insert
from tests._exact_decimal_fixtures import big_dataset, check_decimal_scenarios, decimal_statements
from tests._list_mixed_numbers import check_mixed_numbers, mixed_numbers_dataset, mixed_numbers_statements
from tests._ossie_gate_fixtures import Placement, fixture_tables, seed_statements as gate_statements
from tests._reserved_alias_probe import keyword_universe, sa_statement_fails, unquoted_alias_failures
from tests._sql_mode_retype_fixtures import (
    check_query_carries_finding,
    check_reingest_retypes,
    check_validation_finding,
    sql_shapes,
    stale_sql_dataset,
)
from tests.integration import _dev2458_matrix as dev2458
from tests.integration._consecutive_periods_calendar import (
    CALENDAR_CASES,
    assert_calendar_streak,
    seed_statements as streak_statements,
    streak_dataset,
)
from tests.integration._dev2015_server import (
    check_all as check_spines,
    server_datasets as spine_datasets,
    server_datasets_ts as spine_datasets_ts,
    server_statements as spine_statements,
    with_granularities as spine_granularities,
)
from tests.integration._json_cells import check_json_cells

#: Every check seeds and is checked as DuckDB: MotherDuck's server is DuckDB.
DIALECT = "duckdb"
DS = "fam"


def _seeded(family: FamilyProvider, prefix: str, base: Path, statements: Sequence[str],
            datasets: Iterable[SlayerDataset], *, name: str = DS, **overrides: Any) -> YAMLStorage:
    """``statements`` run in a fresh namespace named after ``prefix``, and a store under ``base`` reading it as
    ``name``."""
    namespace = fresh_namespace(prefix)
    family.run(namespace, statements)
    return family_storage(family, namespace, base, name=name, datasets=datasets, **overrides)


def _store(base: Path, *sources: tuple[DatasourceConfig, Iterable[SlayerDataset]]) -> YAMLStorage:
    """A store under ``base`` holding each datasource and its datasets."""
    storage = YAMLStorage(base_dir=str(base))
    for datasource, datasets in sources:
        run_sync(storage.save_datasource(datasource))
        for dataset in datasets:
            run_sync(storage.save_dataset(dataset))
    return storage


async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerDataset]:
    client = SlayerSQLClient(datasource=ds)
    try:
        return await ingestion.ingest_datasource_async(ds, client=client, **kwargs)
    finally:
        await client.aclose()
        client.close()


# --------------------------------------------------------------------------- #
# Casts (spec: queries/casts)
# --------------------------------------------------------------------------- #
class CastChecks:
    @pytest.fixture(scope="class")
    def _casts_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        orders = SlayerDataset(name="orders", source="orders", data_source=DS, primary_key=["id"],
                               fields=[DatasetField(name="id", datatype=DataType.INTEGER)])
        return _seeded(family, "casts", tmp_path_factory.mktemp("casts"),
                       ["CREATE TABLE orders (id INTEGER)", insert("orders", [(i,) for i in range(1, 7)])], [orders])

    async def test_try_cast_integer_targets(self, _casts_storage: YAMLStorage) -> None:
        await check_try_cast_targets(SlayerQueryEngine(storage=_casts_storage), dataset="orders")

    async def test_author_casts(self, _casts_storage: YAMLStorage) -> None:
        await check_author_casts(SlayerQueryEngine(storage=_casts_storage), dataset="orders")
        await check_boolean_casts(SlayerQueryEngine(storage=_casts_storage), dataset="orders")


# --------------------------------------------------------------------------- #
# Mode-B date functions: the oracle matrix and the spec scenarios
# --------------------------------------------------------------------------- #
_DATE_CASES = matrix_cases()


class DateFunctionChecks:
    @pytest.fixture(scope="class")
    def _dates_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "dates", tmp_path_factory.mktemp("dates"),
                       date_statements(DIALECT, today=datetime.now(timezone.utc).date()), date_datasets(data_source=DS))

    @pytest.mark.parametrize("case", _DATE_CASES, ids=[c.case_id for c in _DATE_CASES])
    async def test_matrix(self, _dates_storage: YAMLStorage, case: DateCase) -> None:
        assert_date_case((await SlayerQueryEngine(storage=_dates_storage).execute(matrix_query(case))).data, case)

    async def test_scenarios(self, _dates_storage: YAMLStorage) -> None:
        await check_server_scenarios(SlayerQueryEngine(storage=_dates_storage))


# --------------------------------------------------------------------------- #
# Time zones (spec: queries/time-zones)
# --------------------------------------------------------------------------- #
def _tz_statements(tables: Iterable[TzTable]) -> list[str]:
    types = TZ_TYPES[DIALECT]
    return [s for t in tables for s in (
        f"CREATE TABLE {t.name} ({', '.join(f'{c} {types[k]}' for c, k in t.columns)})", insert(t.name, t.rows))]


class TimeZoneChecks:
    @pytest.fixture(scope="class")
    def _tz_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "timezones", tmp_path_factory.mktemp("timezones"),
                       _tz_statements([tz_orders_table(), tz_marks_table()]),
                       [tz_orders_dataset(), orders_naive_instant_dataset(), tz_marks_dataset()],
                       name=TZ_DS, time_zone="UTC")

    @pytest.mark.parametrize("field", ["ordered_at", "paid_at"])
    async def test_local_day(self, _tz_storage: YAMLStorage, field: str) -> None:
        resp = await SlayerQueryEngine(storage=_tz_storage).execute(SlayerQuery.model_validate({
            "population": "orders", "time_zone": TZ_NY, "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}],
            "time_dimensions": [{"field": f"orders.{field}", "granularity": "day"}],
        }))
        got = {tz_day(r[f"orders.{field}"]): float(r["s"]) for r in resp.data}
        assert got == {tz_local(i, TZ_NY).date(): tz_amount(i) for i in TZ_ROWS}, resp.sql

    async def test_instant_typing_changes_nothing_without_a_zone(self, _tz_storage: YAMLStorage) -> None:
        engine = SlayerQueryEngine(storage=_tz_storage)
        for zoned, naive in zip(instant_typing_queries("orders"), instant_typing_queries("orders_naive")):
            got, want = await engine.execute(zoned), await engine.execute(naive)
            assert row_values(got) == row_values(want), got.sql


# --------------------------------------------------------------------------- #
# One logical bucket type; a DATE meeting a TIMESTAMP reads as midnight
# --------------------------------------------------------------------------- #
class LogicalTypeChecks:
    @pytest.fixture(scope="class")
    def _buckets_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        namespace = fresh_namespace("buckets")
        family.run(namespace, bucket_statements(DIALECT))
        return _store(tmp_path_factory.mktemp("buckets"),
                      (bucket_granularities(family.datasource(namespace, name="lt")), bucket_datasets(data_source="lt")))

    async def test_bucket_matrix(self, _buckets_storage: YAMLStorage) -> None:
        await check_bucket_matrix(SlayerQueryEngine(storage=_buckets_storage), backend=DIALECT, data_source="lt")

    async def test_mixed_date_timestamp(self, _buckets_storage: YAMLStorage) -> None:
        await check_mixed(SlayerQueryEngine(storage=_buckets_storage), backend=DIALECT, data_source="lt")


# --------------------------------------------------------------------------- #
# Boolean aggregation inputs and predicate values
# --------------------------------------------------------------------------- #
class BooleanAggregationChecks:
    @pytest.fixture(scope="class")
    def _booleans_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "booleans", tmp_path_factory.mktemp("booleans"), boolean_statements(DIALECT),
                       dev2046_datasets(data_source=DS))

    async def test_boolean_column_aggregates(self, _booleans_storage: YAMLStorage) -> None:
        resp = await SlayerQueryEngine(storage=_booleans_storage).execute(bool_orders_q(metrics=[
            bool_metric("sum(orders.flag)", "s"), bool_metric("avg(orders.flag)", "a"),
            bool_metric("min(orders.flag)", "mn"), bool_metric("max(orders.flag)", "mx"),
            bool_metric("count(orders.flag)", "c"),
        ]))
        row = resp.data[0]
        assert row["s"] == FLAG_TOTALS["sum"]
        assert float(row["a"]) == pytest.approx(FLAG_TOTALS["avg"])
        assert row["mn"] is FLAG_TOTALS["min"]
        assert row["mx"] is FLAG_TOTALS["max"]
        assert row["c"] == FLAG_TOTALS["count"]

    async def test_predicate_inputs(self, _booleans_storage: YAMLStorage) -> None:
        resp = await SlayerQueryEngine(storage=_booleans_storage).execute(bool_orders_q(metrics=[
            bool_metric("sum(orders.amount > 15)", "s"), bool_metric("count(orders.amount > 15)", "c"),
            bool_metric("max(orders.amount > 15)", "mx"),
        ]))
        row = resp.data[0]
        assert row["s"] == GT15_TOTALS["sum"]
        assert row["c"] == GT15_TOTALS["count"]
        assert row["mx"] is True

    async def test_avg_is_fractional(self, _booleans_storage: YAMLStorage) -> None:
        engine = SlayerQueryEngine(storage=_booleans_storage)
        resp = await engine.execute(bool_orders_q(dimensions=["orders.region"],
                                                  metrics=[bool_metric("avg(orders.customer_id)")]))
        assert {k: float(v) for k, v in bool_by_dim(resp, "region").items()} == pytest.approx(
            {"east": 400 / 3, "west": 200.0})
        resp = await engine.execute(bool_orders_q(metrics=[bool_metric("avg(orders.amount > 15)", "a")]))
        assert float(resp.data[0]["a"]) == pytest.approx(GT15_TOTALS["avg"])

    async def test_projected_boolean_measure(self, _booleans_storage: YAMLStorage) -> None:
        """``sum(amount) > 50`` projects as a boolean value; NULL when the sum is NULL."""
        resp = await SlayerQueryEngine(storage=_booleans_storage).execute(bool_orders_q(
            dimensions=["orders.region"], metrics=[bool_metric("sum(orders.amount) > 50")]))
        values = bool_by_dim(resp, "region")
        assert values["west"] is None
        assert values["east"] is True

    @pytest.mark.parametrize("having", ["max(orders.flag) = true", "sum(orders.flag) > 1", "sum(orders.amount > 15) > 1"])
    async def test_post_aggregation_filters(self, _booleans_storage: YAMLStorage, having: str) -> None:
        resp = await SlayerQueryEngine(storage=_booleans_storage).execute(bool_orders_q(
            dimensions=["orders.region"], metrics=[bool_metric("sum(orders.flag)")],
            filters=["orders.amount > 5 or orders.amount is None", having],
        ))
        assert bool_by_dim(resp, "region") == {"east": 2}


# --------------------------------------------------------------------------- #
# Mode-B SQL grammar (spec: queries/expression-grammar, queries/casts, queries/positions)
# --------------------------------------------------------------------------- #
class GrammarChecks:
    @pytest.fixture(scope="class")
    def _grammar_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        inserts = [insert(table, rows) for table, (_, rows) in GRAMMAR_TABLES.items()]
        return _seeded(family, "grammar", tmp_path_factory.mktemp("grammar"), [*grammar_ddl(DIALECT), *inserts],
                       dev2101_datasets(data_source=DS))

    async def test_sql_forms(self, _grammar_storage: YAMLStorage) -> None:
        await check_server_forms(SlayerQueryEngine(storage=_grammar_storage))

    async def test_null_ordering(self, _grammar_storage: YAMLStorage) -> None:
        await check_null_ordering(SlayerQueryEngine(storage=_grammar_storage))

    async def test_try_cast(self, _grammar_storage: YAMLStorage) -> None:
        await check_try_cast(SlayerQueryEngine(storage=_grammar_storage))

    async def test_filtered_aggregations(self, _grammar_storage: YAMLStorage) -> None:
        await check_filtered_aggregations(SlayerQueryEngine(storage=_grammar_storage))


# --------------------------------------------------------------------------- #
# Distinct and percentile aggregations (spec: aggregations/distinct-and-percentiles)
# --------------------------------------------------------------------------- #
class PercentileChecks:
    @pytest.fixture(scope="class")
    def _percentiles_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "percentiles", tmp_path_factory.mktemp("percentiles"),
                       dev2458.statements(dialect=DIALECT), dev2458.datasets(data_source=DS))

    @pytest.mark.parametrize("check", [*dev2458.COMMON_CHECKS, dev2458.check_approx_types], ids=lambda c: c.__name__)
    async def test_matrix(self, _percentiles_storage: YAMLStorage,
                          check: Callable[[SlayerQueryEngine], Any]) -> None:
        await dev2458.run_check(check, storage=_percentiles_storage)


# --------------------------------------------------------------------------- #
# Portable Mode-B library and a native JSON column (spec: queries/scalar-functions, regex, json, …)
# --------------------------------------------------------------------------- #
class LibraryChecks:
    @pytest.fixture(scope="class")
    def _library_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        namespace = fresh_namespace("library")
        family.run(namespace, [
            *library_statements(LIB, dialect=DIALECT),
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, payload JSON)", insert("docs", DOCS_ROWS),
        ])
        storage = family_storage(family, namespace, tmp_path_factory.mktemp("library"), name=DS,
                                 datasets=[lib_dataset(data_source=DS)])
        for dataset in run_sync(_ingest(family.datasource(namespace, name=DS), include_tables=["docs"])):
            run_sync(storage.save_dataset(dataset))
        return storage

    async def test_library(self, _library_storage: YAMLStorage) -> None:
        await check_library(SlayerQueryEngine(storage=_library_storage))

    async def test_native_json_column(self, _library_storage: YAMLStorage) -> None:
        await check_native_json(SlayerQueryEngine(storage=_library_storage))


# --------------------------------------------------------------------------- #
# List fields (spec: models/list-columns, queries/list-functions, queries/list-children, aggregations/collect)
# --------------------------------------------------------------------------- #
class ListChecks:
    @pytest.fixture(scope="class")
    def _lists_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "lists", tmp_path_factory.mktemp("lists"), [
            *contractors_statements(dialect=DIALECT), *assignments_statements(dialect=DIALECT),
            *mixed_numbers_statements(dialect=DIALECT),
        ], [contractors_dataset(data_source=DS), assignments_dataset(data_source=DS),
            mixed_numbers_dataset(data_source=DS)])

    async def test_lists(self, _lists_storage: YAMLStorage) -> None:
        await check_lists(SlayerQueryEngine(storage=_lists_storage), dialect=DIALECT)

    async def test_mixed_numeric_lists(self, _lists_storage: YAMLStorage) -> None:
        await check_mixed_numbers(SlayerQueryEngine(storage=_lists_storage))


class ArrayAggChecks:
    @pytest.fixture(scope="class")
    def _array_agg_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "arrayagg", tmp_path_factory.mktemp("arrayagg"),
                       array_agg_statements(dialect=DIALECT), [array_agg_orders(data_source=DS)])

    async def test_array_agg_same_value(self, _array_agg_storage: YAMLStorage) -> None:
        """Spec: Same value on every supporting database."""
        await check_array_agg(SlayerQueryEngine(storage=_array_agg_storage))


class SqlModeRetypeChecks:
    """An ``sql``-mode dataset whose stored non-list field now selects a live list (spec: models/schema-drift)."""

    @pytest.fixture(scope="class")
    def _retype_namespace(self, family: FamilyProvider) -> str:
        namespace = fresh_namespace("retype")
        family.run(namespace, contractors_statements(dialect=DIALECT))
        return namespace

    @pytest.mark.parametrize(("sql", "column", "element"),
                             sql_shapes(table="contractors", field="scores", untypeable="list_reverse"))
    async def test_sql_mode_list_retype(self, family: FamilyProvider, _retype_namespace: str, tmp_path: Path,
                                        sql: str, column: str, element: DataType) -> None:
        ds = family.datasource(_retype_namespace, name=DS)
        storage = _store(tmp_path, (ds, [stale_sql_dataset(sql=sql, field=column, data_source=DS)]))
        engine = SlayerQueryEngine(storage=storage)
        await check_validation_finding(engine, data_source=DS, field=column)
        await check_query_carries_finding(engine, field=column)
        await check_reingest_retypes(engine, datasource=ds, table="contractors", field=column, element=element)


# --------------------------------------------------------------------------- #
# Window functions and frames (spec: queries/window-functions)
# --------------------------------------------------------------------------- #
class WindowChecks:
    @pytest.fixture(scope="class")
    def _windows_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "windows", tmp_path_factory.mktemp("windows"), window_statements(DIALECT),
                       window_datasets(data_source=DS))

    @pytest.mark.parametrize("case", WINDOW_CASES, ids=WINDOW_CASE_IDS)
    async def test_the_matrix(self, _windows_storage: YAMLStorage, case: WindowCase) -> None:
        await check_case(SlayerQueryEngine(storage=_windows_storage), case)


class WindowFrameChecks:
    @pytest.fixture(scope="class")
    def _frames_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "frames", tmp_path_factory.mktemp("frames"), dev2530.server_statements(DIALECT),
                       dev2530.server_datasets(data_source=DS))

    @pytest.mark.parametrize("check", [dev2530.check_snowflake_value_functions, dev2530.check_peer_groups_share_a_value,
                                       dev2530.check_orderless_peers, dev2530.check_measure_nth_value_over_ties],
                             ids=lambda c: c.__name__)
    async def test_window_frames(self, _frames_storage: YAMLStorage, check: Callable[[SlayerQueryEngine], Any]) -> None:
        await check(SlayerQueryEngine(storage=_frames_storage))


# --------------------------------------------------------------------------- #
# Time spine and custom granularities; consecutive periods over a calendar gap
# --------------------------------------------------------------------------- #
class TimeSpineChecks:
    @pytest.fixture(scope="class")
    def _spines_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        namespace = fresh_namespace("spines")
        family.run(namespace, spine_statements(DIALECT))
        base = family.datasource(namespace, name="sp")
        return _store(tmp_path_factory.mktemp("spines"),
                      (spine_granularities(base, name="sp"), spine_datasets(data_source="sp")),
                      (spine_granularities(base, name="sp_ts"), spine_datasets_ts(data_source="sp_ts")))

    async def test_scenarios(self, _spines_storage: YAMLStorage) -> None:
        await check_spines(SlayerQueryEngine(storage=_spines_storage), data_source="sp", ts_data_source="sp_ts")


class ConsecutivePeriodChecks:
    @pytest.fixture(scope="class")
    def _streaks_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "streaks", tmp_path_factory.mktemp("streaks"),
                       streak_statements(text_type="VARCHAR", float_type="DOUBLE"), [streak_dataset(DS)])

    @pytest.mark.parametrize("column,granularity", CALENDAR_CASES)
    async def test_consecutive_periods_breaks_on_calendar_gap(self, _streaks_storage: YAMLStorage, column: str,
                                                              granularity: str) -> None:
        await assert_calendar_streak(SlayerQueryEngine(storage=_streaks_storage), field=column,
                                     granularity=granularity)


# --------------------------------------------------------------------------- #
# An order naming one sorted value more than once, over upstream's ``retail`` (spec: queries/result-order)
# --------------------------------------------------------------------------- #
class RepeatedOrderChecks:
    @pytest.fixture(scope="class")
    def _retail_ds(self, family: FamilyProvider) -> DatasourceConfig:
        # Not ``retail``: a DuckDB file's catalog is its namespace, and would shadow the fixture's schema ``retail``.
        namespace = fresh_namespace("repeatorder")
        family.run(namespace, gate_statements(Placement(engine=DIALECT), fixture_tables("retail")))
        return family.datasource(namespace, name=WIDE_TABLE_DS)

    @pytest.mark.parametrize("shape", ORDER_SCENARIOS, ids=lambda s: s.name)
    async def test_a_value_named_twice_in_an_order_answers(self, _retail_ds: DatasourceConfig, tmp_path: Path,
                                                           shape: Shape) -> None:
        """Spec: queries/result-order › A value named more than once in an order sorts by its first entry."""
        async with retail_engine(tmp_path, _retail_ds) as engine:
            response = await run_shape(engine, shape)
        assert ordered_rows(response, shape.keys) == shape.rows


# --------------------------------------------------------------------------- #
# A schema whose name holds a dot (spec: database/client-contract, models/table-names)
# --------------------------------------------------------------------------- #
#: Unique per run: MotherDuck lists the schemas of every database its account attaches, other runs' included.
_DOTTED_SEED = Seed(schema_name=f"{DOTTED}_{uuid.uuid4().hex[:8]}")


class DottedSchemaFamilyChecks(DottedSchemaChecks):
    seed = _DOTTED_SEED

    @pytest.fixture(scope="class")
    def dotted_ds(self, family: FamilyProvider) -> DatasourceConfig:
        namespace = fresh_namespace("dotted")
        alone = family.alone(namespace)  # ``--all-schemas`` reads the whole database
        alone.run(namespace, dotted_statements(schema=_DOTTED_SEED.quoted))
        return alone.datasource(namespace, name="dotted")


# --------------------------------------------------------------------------- #
# Exact decimals (spec: queries/exact-decimals)
# --------------------------------------------------------------------------- #
class ExactDecimalChecks:
    @pytest.fixture(scope="class")
    def _decimals_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _seeded(family, "decimals", tmp_path_factory.mktemp("decimals"), decimal_statements(DIALECT),
                       [big_dataset(data_source=DS)])

    async def test_decimals_are_exact(self, _decimals_storage: YAMLStorage) -> None:
        await check_decimal_scenarios(SlayerQueryEngine(storage=_decimals_storage), dialect=DIALECT)


# --------------------------------------------------------------------------- #
# Reserved aliases; JSON result cells (spec: results/value-encoding)
# --------------------------------------------------------------------------- #
class ReservedAliasChecks:
    def test_every_alias_failure_is_quoted(self, family: FamilyProvider) -> None:
        namespace = fresh_namespace("aliases")
        family.run(namespace, ["CREATE TABLE kw_probe (a INTEGER)"])
        ds = family.datasource(namespace, name=DS)
        try:
            assert unquoted_alias_failures(
                dialect=DIALECT, words=keyword_universe(), table="kw_probe", column="a",
                fails=sa_statement_fails(engine_factory.get_engine(ds)), workers=8,
            ) == []
        finally:
            engine_factory.invalidate_engine(ds)


class JsonCellChecks:
    def test_json_column_cells_are_the_servers_json_text(self, family: FamilyProvider) -> None:
        namespace = fresh_namespace("jsoncells")
        family.run(namespace, [])
        check_json_cells(family.datasource(namespace, name=DS),
                         "SELECT '{\"a\":1}'::JSON AS o, 'null'::JSON AS jn, NULL::JSON AS sn")
