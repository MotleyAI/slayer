"""Filled dimensions, executed on SQLite, DuckDB and Postgres.

Specs: queries/population › A filled dimension lists every value of its fill set as a row; queries/transforms ›
Transforms evaluate over their operand's domain; lang/extensions › WITH FILL fills a GROUP BY key.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from pytest_postgresql import factories

from slayer.core.enums import DataType
from slayer.core.errors import DistinctDimensionValuesError, QueryTypeError, UnknownFunctionError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery, query_stages, unfilled_query
from slayer.core.syntax import parse_statement
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import convert
from slayer.lang import to_slayer_sql

from tests._dev1737_fixtures import TableSpec, seed_backend, server_table_statements
from tests._dev2015_fixtures import NOW, num
from tests._engine_helpers import seeded_exec_engine
from tests._filled_dimension_fixtures import (
    CID,
    EMPTY_FILL_SOURCE,
    FILL_CUSTOMERS,
    FULL_MATRIX,
    HOP_TABLES,
    LAST,
    N,
    OBSERVED,
    ORDER_COUNT,
    SPINE,
    SPINE_FILL,
    SPINE_FILL_ROWS,
    TABLES,
    THIS,
    TIER_MATRIX,
    cells,
    filled_datasets,
    hop_datasets,
    matrix,
)
from tests._module_engines import MODULE_LOOP, checked
from tests._pg_helpers import pg_database, pg_query_engine
from tests._slayer_sql_printing import holds
from tests._slayer_sql_roundtrip import converted_back, printed_with_catalog, round_trip_problem
from tests._time_points_fixtures import PinnedClock

pg_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

BACKENDS = ("sqlite", "duckdb", "postgres")
BY_REGION_TIER = {("N", "bronze"): 1, ("N", "silver"): 2, ("N", "gold"): 1, ("N", "plat"): 0,
                  ("S", "bronze"): 0, ("S", "silver"): 1, ("S", "gold"): 1, ("S", "plat"): 1}
ORDER_SUM = {"metric": "sum(orders.amount)", "alias": "s"}
BY_CUSTOMER: dict[str, Any] = {"dimensions": [FILL_CUSTOMERS], "metrics": [ORDER_COUNT, ORDER_SUM]}


@contextlib.asynccontextmanager
async def _engine(request: pytest.FixtureRequest, *, datasets: list[SlayerDataset],
                  tables: list[TableSpec] = TABLES) -> AsyncGenerator[SlayerQueryEngine]:
    backend = request.param
    clock = PinnedClock(NOW)
    if backend != "postgres":
        async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables),
                                      datasets=datasets, clock=clock) as (engine, _db):
            yield engine
        return
    info = request.getfixturevalue("pg_proc")
    base = request.getfixturevalue("tmp_path_factory").mktemp("filled_pg")
    statements = [s for t in tables for s in server_table_statements(t, backend="postgres")]
    with pg_database(info, statements=statements, name="test") as ds:
        async with pg_query_engine(ds, base_dir=str(base / "store"), datasets=datasets, validate=False,
                                   clock=clock) as engine:
            yield engine


SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)


@SHARED
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The grid seed and the spine seed (orders carrying ``channel``), with ``returns`` and ``calendar``."""
    async with checked(_engine(request, datasets=filled_datasets())) as eng:
        yield eng


@SHARED
async def scoped(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """``engine`` with the dataset filter ``region <> 'E'`` on ``customers``."""
    async with checked(_engine(request, datasets=filled_datasets(customer_filters=["region <> 'E'"]))) as eng:
        yield eng


@SHARED
async def hops(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """``staff`` with its two to-one hops, ``teams`` and ``sites``."""
    async with checked(_engine(request, datasets=hop_datasets(), tables=HOP_TABLES)) as eng:
        yield eng


def _seal(patch: pytest.MonkeyPatch) -> None:
    async def _reached(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("a statement reached the database")

    for method in ("execute", "explain", "get_result_column_types"):
        patch.setattr(SlayerSQLClient, method, _reached)


async def refused(engine: SlayerQueryEngine, query: Any, error: type[BaseException] = QueryTypeError) -> BaseException:
    """The typed error ``query`` fails with before any SQL runs."""
    with pytest.MonkeyPatch.context() as patch:
        _seal(patch)
        with pytest.raises(error) as raised:
            await engine.execute(query)
    assert not isinstance(raised.value, UnknownFunctionError), raised.value
    return raised.value


def _first_stage(*filters: str) -> dict[str, Any]:
    return {"name": "first", "dimensions": ["customers.id"], "filters": list(filters)}


# --------------------------------------------------------------------------- #
# A filled dimension lists every value of its fill set as a row
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestFilledDimension:
    async def test_the_tier_matrix(self, engine) -> None:
        assert matrix(await engine.execute(TIER_MATRIX)) == FULL_MATRIX
        plain = await engine.execute({"dimensions": [LAST, THIS], "metrics": [N]})
        assert matrix(plain) == OBSERVED

    async def test_a_filled_dimension_beside_an_unfilled_one(self, engine) -> None:
        resp = await engine.execute({"dimensions": ["transitions.region", f"fill({THIS})"], "metrics": [N]})
        assert cells(resp, ["transitions.region", THIS]) == BY_REGION_TIER

    async def test_values_from_another_dataset(self, engine) -> None:
        resp = await engine.execute(BY_CUSTOMER)
        assert cells(resp, [CID], ["n", "s"]) == {1: (2, 170), 2: (1, 50), 3: (0, None)}

    async def test_a_value_outside_the_fill_set_keeps_its_row(self, engine) -> None:
        main = {"dimensions": [f"fill({CID}, first.id)"], "metrics": [ORDER_COUNT]}
        resp = await engine.execute([_first_stage("customers.id = 1"), main])
        assert cells(resp, [CID]) == {1: 2, 2: 1}

    async def test_a_null_key_keeps_its_own_cell(self, engine) -> None:
        resp = await engine.execute({
            "dimensions": ["fill(nullable_events.cat_a)", "fill(nullable_events.cat_b)"],
            "metrics": [{"metric": "sum(nullable_events.val)", "alias": "n"}],
        })
        got = cells(resp, ["nullable_events.cat_a", "nullable_events.cat_b"])
        assert got == {(None, "X"): 10, ("A", "Y"): 20, ("A", None): 30, ("A", "X"): None}

    async def test_no_matching_row_still_lists_the_fill_set(self, engine) -> None:
        resp = await engine.execute({**BY_CUSTOMER, "filters": ["orders.amount > 1000"]})
        assert cells(resp, [CID], ["n", "s"]) == {1: (0, None), 2: (0, None), 3: (0, None)}

    async def test_a_filter_on_the_fills_dataset_scopes_it(self, engine) -> None:
        resp = await engine.execute({**TIER_MATRIX, "filters": ["transitions.region = 'N'"]})
        observed = {("bronze", "bronze"): 1, ("bronze", "silver"): 2, ("plat", "gold"): 1}
        assert matrix(resp) == {(a, b): observed.get((a, b), 0)
                                for a in ("bronze", "plat") for b in ("bronze", "silver", "gold")}

    async def test_a_dataset_filter_on_the_fills_dataset_restricts_it(self, scoped) -> None:
        assert cells(await scoped.execute(BY_CUSTOMER), [CID], ["n", "s"]) == {1: (2, 170), 2: (1, 50)}

    async def test_a_filter_on_the_keys_dataset_never_restricts_the_fill_set(self, engine) -> None:
        resp = await engine.execute({**BY_CUSTOMER, "filters": ["orders.channel = 'web'"]})
        assert cells(resp, [CID], ["n", "s"]) == {1: (2, 170), 2: (0, None), 3: (0, None)}

    async def test_an_empty_fill_set_adds_nothing(self, engine) -> None:
        main = {"dimensions": [f"fill({CID}, first.id)"], "metrics": [ORDER_COUNT]}
        resp = await engine.execute([_first_stage("customers.id = 99"), main])
        assert cells(resp, [CID]) == {1: 2, 2: 1}

    async def test_a_measure_filter_removes_the_empty_cells(self, engine) -> None:
        resp = await engine.execute({**TIER_MATRIX, "filters": ["count(transitions.*) > 0"]})
        assert matrix(resp) == OBSERVED

    async def test_an_empty_cell_takes_each_aggregations_empty_value(self, engine, request) -> None:
        metrics = [
            N,
            {"metric": "count_distinct(transitions.region)", "alias": "d"},
            {"metric": "sum(transitions.amount)", "alias": "s"},
            {"metric": "count(transitions.*) + count(transitions.amount)", "alias": "e"},
            {"metric": "coalesce(sum(transitions.amount), 0)", "alias": "z"},
        ]
        names = ["n", "d", "s", "e", "z"]
        # SQLite has no native lists, so no collect().
        if request.node.callspec.params["engine"] != "sqlite":
            metrics.append({"metric": "collect(transitions.amount)", "alias": "c"})
            names.append("c")
        got = cells(await engine.execute({**TIER_MATRIX, "metrics": metrics}), [LAST, THIS], names)
        empty = (0, 0, None, 0, 0, *([[]] if "c" in names else []))
        assert got[("bronze", "plat")] == empty
        assert got[("silver", "silver")][:5] == (1, 1, None, 1, 0)

    async def test_a_computed_key(self, engine) -> None:
        resp = await engine.execute({
            "dimensions": [{"field": "fill(lower(transitions.region))", "alias": "r"}, f"fill({THIS})"],
            "metrics": [N],
        })
        assert cells(resp, ["r", THIS]) == {(r.lower(), t): v for (r, t), v in BY_REGION_TIER.items()}

    async def test_a_comment_inside_the_fill(self, engine) -> None:
        commented = {**BY_CUSTOMER, "dimensions": [f"fill({CID} /* x, y */, customers.id)"]}
        assert cells(await engine.execute(commented), [CID], ["n", "s"]) == {1: (2, 170), 2: (1, 50), 3: (0, None)}

    async def test_a_key_over_two_to_one_hops(self, hops) -> None:
        key = "staff.teams.factor + staff.sites.factor"
        resp = await hops.execute({"dimensions": [{"field": f"fill({key})", "alias": "k"}],
                                   "metrics": [{"metric": "count(staff.*)", "alias": "n"}]})
        assert cells(resp, ["k"]) == {1001: 1, 2002: 2}

    async def test_a_shifted_value_reads_an_empty_filled_cell(self, engine) -> None:
        resp = await engine.execute({
            "time_dimensions": [{"field": "fill(orders.order_date, calendar.date)", "granularity": "month"}],
            "filters": ["calendar.date < '2025-05-01'"],
            "metrics": [ORDER_COUNT, {"metric": "time_shift(count(orders.*), -1)", "alias": "p"}],
        })
        assert cells(resp, ["orders.order_date"], ["n", "p"]) == {
            "2025-01": (2, None), "2025-02": (1, 2), "2025-03": (0, 1), "2025-04": (0, 0)}

    async def test_with_the_spine(self, engine) -> None:
        resp = await engine.execute(SPINE_FILL)
        assert cells(resp, [CID, SPINE], ["n", "c"]) == SPINE_FILL_ROWS
        assert resp.population == f"{FILL_CUSTOMERS} × time_spine × orders"
        assert sorted(resp.row_sources) == ["customers", "orders"]

    async def test_two_filled_dimensions_with_the_spine(self, engine) -> None:
        resp = await engine.execute({
            "dimensions": [FILL_CUSTOMERS, "fill(orders.channel)"],
            "time_dimensions": [{"field": SPINE, "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}],
            "metrics": [ORDER_COUNT],
        })
        ones = {(1, "web", "2025-01"), (2, "store", "2025-01"), (1, "web", "2025-02")}
        assert cells(resp, [CID, "orders.channel", SPINE]) == {
            (c, ch, mo): int((c, ch, mo) in ones)
            for c in (1, 2, 3) for ch in ("web", "store") for mo in ("2025-01", "2025-02")
        }

    async def test_with_a_named_population(self, engine) -> None:
        q = {"population": "customers", "dimensions": ["customers.region", "fill(orders.channel)"],
             "metrics": [ORDER_COUNT]}
        want = {("N", "web"): 2, ("N", "store"): 0, ("S", "web"): 0, ("S", "store"): 1,
                ("E", "web"): 0, ("E", "store"): 0, ("E", None): 0}
        named = cells(await engine.execute(q), ["customers.region", "orders.channel"])
        assert named == want
        inferred = await engine.execute({k: v for k, v in q.items() if k != "population"})
        assert cells(inferred, ["customers.region", "orders.channel"]) == {
            k: v for k, v in want.items() if k[0] != "E"}
        widened = await engine.execute({**q, "metrics": [ORDER_COUNT, ORDER_SUM]})
        assert set(cells(widened, ["customers.region", "orders.channel"], ["n", "s"])) == set(want)

    async def test_beside_a_product_of_unrelated_groups(self, engine) -> None:
        resp = await engine.execute({
            "dimensions": ["transitions.region", "customers.region", f"fill({THIS})"], "metrics": [N],
        })
        got = cells(resp, ["transitions.region", "customers.region", THIS])
        assert got == {(tr, cr, t): v for (tr, t), v in BY_REGION_TIER.items() for cr in ("N", "S", "E")}

    async def test_a_time_bucket_of_the_key(self, engine) -> None:
        before_april = ["calendar.date < '2025-04-01'"]
        dim = await engine.execute({
            "dimensions": [{"field": "fill(date_trunc('month', orders.order_date), calendar.date)", "alias": "m"}],
            "filters": before_april, "metrics": [ORDER_COUNT],
        })
        td = await engine.execute({
            "time_dimensions": [{"field": "fill(orders.order_date, calendar.date)", "granularity": "month"}],
            "filters": before_april, "metrics": [ORDER_COUNT],
        })
        want = {"2025-01": 2, "2025-02": 1, "2025-03": 0}
        assert cells(dim, ["m"]) == want
        assert cells(td, ["orders.order_date"]) == want

    async def test_a_filled_stage_feeds_the_next_stage(self, engine) -> None:
        stage = {"name": "per_tier", "dimensions": [f"fill({THIS})"], "metrics": [N]}
        main = {"population": "per_tier", "metrics": [{"metric": "count(per_tier.*)", "alias": "c"},
                                                      {"metric": "sum(per_tier.n)", "alias": "t"}]}
        resp = await engine.execute([stage, main])
        assert [(num(r["c"]), num(r["t"])) for r in resp.data] == [(4, 7)]

    async def test_order_and_limit_over_the_filled_rows(self, engine) -> None:
        resp = await engine.execute({**TIER_MATRIX, "limit": 3, "order": [
            {"field": "count(transitions.*)", "direction": "desc"},
            {"field": LAST, "direction": "asc"}, {"field": THIS, "direction": "asc"},
        ]})
        assert [(r[LAST], r[THIS], num(r["n"])) for r in resp.data] == [
            ("bronze", "silver", 2), ("bronze", "bronze", 1), ("gold", "plat", 1)]

    async def test_offset_over_the_filled_rows(self, engine) -> None:
        order = [{"field": LAST, "direction": "asc"}, {"field": THIS, "direction": "asc"}]
        full = await engine.execute({**TIER_MATRIX, "order": order})
        paged = await engine.execute({**TIER_MATRIX, "order": order, "limit": 5, "offset": 3})
        assert len(full.data) == 16
        assert paged.data == full.data[3:8]

    @pytest.mark.parametrize("name", ["tier matrix", "values from another dataset"])
    async def test_the_same_rows_under_the_error_mode(self, engine, name: str) -> None:
        q, keys, values = {"tier matrix": (TIER_MATRIX, [LAST, THIS], ["n"]),
                           "values from another dataset": (BY_CUSTOMER, [CID], ["n", "s"])}[name]
        default = cells(await engine.execute(q), keys, values)
        assert cells(await engine.execute({**q, "to_many_handling": "error"}), keys, values) == default

    async def test_a_saved_filled_query(self, engine) -> None:
        await engine.create_dataset_from_query(query=TIER_MATRIX, name="saved_matrix")
        model = await engine.storage.get_dataset("saved_matrix")
        assert model is not None
        (stage,) = query_stages(model.source_queries or [])
        assert [d.field for d in stage.dimensions or []] == [f"fill({LAST})", f"fill({THIS})"]
        assert (stage.population, stage.population_inferred) == ("transitions", True)
        assert matrix(await engine.execute("saved_matrix")) == FULL_MATRIX

    @pytest.mark.parametrize("name", ["raw rows", "filled and unfilled", "filled and unfilled buckets",
                                      "aggregate-valued", "no home", "incomparable"])
    async def test_refused_filled_dimensions(self, engine, name: str) -> None:
        control = BY_CUSTOMER if name == "incomparable" else {"dimensions": ["fill(transitions.region)"], "metrics": [N]}
        assert (await engine.execute(control)).data
        q = {
            "raw rows": {"dimensions": ["fill(transitions.region)"], "distinct_dimension_values": False},
            "filled and unfilled": {"dimensions": ["transitions.region", "fill(transitions.region)"], "metrics": [N]},
            "filled and unfilled buckets": {"time_dimensions": [
                {"field": "orders.order_date", "granularity": "month"},
                {"field": "fill(orders.order_date, calendar.date)", "granularity": "month"}], "metrics": [ORDER_COUNT]},
            "aggregate-valued": {"dimensions": [
                {"field": "fill(count(transitions.*, partition_by=[transitions.region]))", "alias": "k"}],
                "metrics": [N]},
            "no home": {"dimensions": [{"field": "fill(1)", "alias": "k"}], "metrics": [N]},
            "incomparable": {"dimensions": [f"fill({CID}, calendar.date)"], "metrics": [ORDER_COUNT]},
        }[name]
        err = await refused(engine, q, DistinctDimensionValuesError if name == "raw rows" else QueryTypeError)
        if name == "incomparable":
            text = str(err).lower()
            assert DataType.INTEGER.value.lower() in text, text
            assert DataType.DATE.value.lower() in text, text


# --------------------------------------------------------------------------- #
# Transforms evaluate over their operand's domain
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestTransformsOverFilledDimensions:
    async def test_a_rank_over_filled_dimensions_ranks_the_empty_cells(self, engine) -> None:
        resp = await engine.execute({**TIER_MATRIX, "metrics": [
            {"metric": "dense_rank(count(transitions.*), direction='desc')", "alias": "n"}]})
        assert matrix(resp) == {k: {2: 1, 1: 2, 0: 3}[v] for k, v in FULL_MATRIX.items()}

    async def test_a_sibling_measure_never_changes_a_transform_over_filled_dimensions(self, engine) -> None:
        base = {
            "dimensions": ["customers.region", FILL_CUSTOMERS],
            "time_dimensions": [{"field": SPINE, "granularity": "month", "date_range": ["2025-02-01", "2025-03-31"]}],
            "metrics": [{"metric": "cumsum(count(orders.*))", "alias": "n"}],
        }
        keys = ["customers.region", CID, SPINE]
        alone = cells(await engine.execute(base), keys)
        beside = cells(await engine.execute({**base, "metrics": [
            *base["metrics"], {"metric": "sum(returns.amount)", "alias": "r"}]}), keys)
        assert alone
        assert {k: beside.get(k) for k in alone} == alone


#: A fill field's spelling → (query on the spine seed, what its statement groups by).
FILL_FIELD_SPELLINGS: dict[str, tuple[dict[str, Any], str]] = {
    "in parentheses": ({"dimensions": [f"fill({CID}, (customers.id))"], "metrics": [ORDER_COUNT]},
                       f"GROUP BY {CID} WITH FILL FROM (customers.id)"),
    "quoted": ({"dimensions": [f'fill({CID}, "customers"."id")'], "metrics": [ORDER_COUNT]},
               f'GROUP BY {CID} WITH FILL FROM "customers"."id"'),
    "on a time dimension": ({"time_dimensions": [{"field": "fill(orders.order_date, calendar.date)",
                                                  "granularity": "month"}],
                             "filters": ["calendar.date < '2025-04-01'"], "metrics": [ORDER_COUNT]},
                            "date_trunc('month', orders.order_date) WITH FILL FROM calendar.date"),
}


# --------------------------------------------------------------------------- #
# WITH FILL fills a GROUP BY key (the grid seed)
# --------------------------------------------------------------------------- #
@MODULE_LOOP
class TestGroupByWithFill:
    async def test_the_sql_matrix_is_the_json_matrix(self, engine) -> None:
        resp = await engine.execute_slayer_sql(
            "SELECT tier_last_year, tier_this_year, COUNT(*) AS n FROM transitions "
            "GROUP BY tier_last_year WITH FILL, tier_this_year WITH FILL")
        got = {(r[resp.columns[0]], r[resp.columns[1]]): num(r["n"]) for r in resp.data}
        assert len(resp.data) == 16
        assert got == FULL_MATRIX

    @pytest.mark.parametrize("name", ["tier matrix", "customers of region N"])
    async def test_a_json_fill_prints_as_sql(self, engine, name: str) -> None:
        q, held = {
            "tier matrix": (TIER_MATRIX, f"GROUP BY {LAST} WITH FILL, {THIS} WITH FILL"),
            "customers of region N": ({"dimensions": [FILL_CUSTOMERS], "metrics": [ORDER_COUNT],
                                       "filters": ["customers.region = 'N'"]},
                                      f"GROUP BY {CID} WITH FILL FROM customers.id"),
        }[name]
        text = to_slayer_sql(q)
        assert held in text, text
        (back,) = (await convert(engine, text, conformance="slayer", data_source=None)).queries
        dump = SlayerQuery.model_validate(back).model_dump(mode="json", exclude_none=True)
        assert dump["dimensions"] == SlayerQuery.model_validate(q).model_dump(
            mode="json", exclude_none=True)["dimensions"]
        rows = cells(await engine.execute(back), [LAST, THIS] if name == "tier matrix" else [CID])
        assert rows == cells(await engine.execute(q), [LAST, THIS] if name == "tier matrix" else [CID])
        assert rows == (FULL_MATRIX if name == "tier matrix" else {1: 2})

    async def test_a_fill_from_a_stage_prints_as_sql(self, engine) -> None:
        text = to_slayer_sql(EMPTY_FILL_SOURCE)
        assert f"GROUP BY {CID} WITH FILL FROM first.id" in text, text
        back = (await convert(engine, text, conformance="slayer", data_source=None)).queries
        assert cells(await engine.execute(list(back)), [CID]) == {1: 2, 2: 1}

    async def test_a_fill_without_metrics_prints_as_sql(self, engine) -> None:
        q = {"population": "orders", "dimensions": [FILL_CUSTOMERS]}
        text = to_slayer_sql(q)
        assert f"GROUP BY {CID} WITH FILL FROM customers.id" in text, text
        back = (await convert(engine, text, conformance="slayer", data_source=None)).queries
        rows = {r[CID] for r in (await engine.execute(list(back))).data}
        assert rows == {r[CID] for r in (await engine.execute(q)).data} == {1, 2, 3}

    @pytest.mark.parametrize("name", sorted(FILL_FIELD_SPELLINGS))
    async def test_a_fill_field_in_parentheses_quoted_and_on_a_time_dimension(self, engine, name: str) -> None:
        q, held = FILL_FIELD_SPELLINGS[name]
        text = await printed_with_catalog(engine, q)
        assert holds(text, held), text
        assert await round_trip_problem(engine, q) is None
        back = await engine.execute(await converted_back(engine, text))
        original = await engine.execute(q)
        assert original.data
        assert sorted(map(_values, back.data), key=repr) == sorted(map(_values, original.data), key=repr)


def _values(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row.values())


def test_a_fill_from_a_quoted_field_prints_as_sql() -> None:
    text = to_slayer_sql({"dimensions": [f'fill({CID}, customers."customer.id")'], "metrics": ["count(orders.*)"]})
    assert 'WITH FILL FROM customers."customer.id"' in text, text
    parse_statement(text)


def test_an_order_literal_naming_a_filled_dimension_keeps_its_text() -> None:
    literal = f"count(orders.*) FILTER (WHERE orders.channel = '{FILL_CUSTOMERS}')"
    q = SlayerQuery.model_validate({**BY_CUSTOMER, "order": [
        {"field": FILL_CUSTOMERS, "direction": "asc"}, {"field": literal, "direction": "desc"}]})
    assert [o.field for o in unfilled_query(q).order or []] == [CID, literal]
