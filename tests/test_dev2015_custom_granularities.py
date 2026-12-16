"""Datasource custom granularities: definitions, origin-anchored buckets, every granularity position, nesting."""

from __future__ import annotations

import tempfile
from datetime import datetime
from typing import Any

import pytest
import pytest_asyncio
from sqlglot import exp

from slayer.core.enums import DataType, TimeGranularity, boundaries_nest
from slayer.core.errors import (
    DateOperandTypeError,
    QueryTypeError,
    RefinementConflictError,
    SlayerError,
    TimeDimensionFieldError,
)
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.granularity import CustomGranularity
from slayer.core.query import QueryRefinement, SlayerQuery, refine_query
from slayer.sql.dialects import get_dialect
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev2015_fixtures import (
    BACKENDS,
    BUILT_IN_GRANULARITIES,
    GRANULARITIES,
    GRANULARITY_NAMES,
    bucket_key,
    bucketed_dataset,
    cg_engine,
    cg_orders_dataset,
    m,
    spine_td,
    value,
)
from tests._module_engines import MODULE_LOOP, checked
from slayer.engine.query_engine import SlayerQueryEngine

FY_ROWS = {"2023-04-01": 10.0, "2024-04-01": 50.0, "2025-04-01": 40.0}


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def engine(request):
    """Read-only, one per param per module."""
    async with checked(cg_engine(request.param)) as eng:
        yield eng


@pytest.fixture(params=BACKENDS)
async def private_engine(request):
    async with cg_engine(request.param) as eng:
        yield eng


def _ds(granularities: list[dict[str, Any]], *, name: str = "gds") -> DatasourceConfig:
    return DatasourceConfig.model_validate({"name": name, "type": "sqlite", "granularities": granularities})


def _dump(cfg: DatasourceConfig) -> list[dict[str, Any]]:
    return [g.model_dump(mode="json") for g in cfg.granularities]  # type: ignore[attr-defined]


def _series(resp, *, column: str, width: int = 10) -> dict[str, float]:
    return {bucket_key(value(r, column), width=width): float(value(r, "s")) for r in resp.data}


async def _grouped(engine, *, granularity: str, field: str = "ts", dataset: str = "events",
                   series: str | None = None, width: int = 10) -> dict[str, float]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": dataset, "metrics": [m(f"sum({dataset}.amount)", "s")],
        "time_dimensions": [{"field": f"{dataset}.{field}", "granularity": granularity}],
        "filters": [f"{dataset}.series = '{series}'"] if series else [],
    }))
    return _series(resp, column=field, width=width)


# ---------------------------------------------------------------------------
# Definitions
# ---------------------------------------------------------------------------

class TestDefinitions:
    async def test_definitions_persist_unchanged(self) -> None:
        storage = YAMLStorage(base_dir=tempfile.mkdtemp())
        cfg = _ds(GRANULARITIES)
        await storage.save_datasource(cfg)
        loaded = await storage.get_datasource("gds")
        assert loaded is not None
        assert _dump(loaded) == _dump(cfg)
        assert [g["name"] for g in _dump(loaded)] == list(GRANULARITY_NAMES)

    def test_defaults(self) -> None:
        by_name = {g["name"]: g for g in _dump(_ds(GRANULARITIES))}
        assert by_name["fiscal_year"]["multiple"] == 1
        assert str(by_name["quarter_hour"]["origin"]).startswith("2000-01-01")  # midnight on 1 January
        week = _dump(_ds([{"name": "wk", "base": "week", "multiple": 2}]))[0]
        week_sunday = _dump(_ds([{"name": "wks", "base": "week_sunday", "multiple": 2}]))[0]
        assert _weekday(week["origin"]) == 0
        assert _weekday(week_sunday["origin"]) == 6

    def test_absent_field_behaves_as_before(self) -> None:
        cfg = DatasourceConfig(name="plain", type="sqlite")
        assert list(cfg.granularities) == []  # type: ignore[attr-defined]

    @pytest.mark.parametrize(("entry", "rule"), [
        ({"name": "month", "base": "day"}, "built-in"),
        ({"name": "sum", "base": "day"}, "aggregation"),
        ({"name": "date_add", "base": "day"}, "function"),
        ({"name": "cumsum", "base": "day"}, "transform"),
        ({"name": "fiscal year", "base": "year"}, "identifier"),
        ({"name": "bad_base", "base": "fortnight"}, "fortnight"),
        ({"name": "bad_multiple", "base": "day", "multiple": 0}, "multiple"),
        ({"name": "bad_dom", "base": "month", "origin": "2000-01-31"}, "28"),
        ({"name": "bad_tod", "base": "year", "origin": "2000-04-01 06:00:00"}, "time of day"),
        ({"name": "bad_align", "base": "minute", "origin": "2000-01-01 10:07:30"}, "align"),
        ({"name": "bad_zone", "base": "day", "origin": "2000-01-01 00:00:00+02:00"}, "zone"),
        ({"name": "bad_fraction", "base": "second", "origin": "2000-01-01 00:00:00.500"}, "second"),
    ], ids=lambda v: v if isinstance(v, str) else v["name"])
    async def test_invalid_definitions_rejected(self, entry, rule) -> None:
        storage = YAMLStorage(base_dir=tempfile.mkdtemp())
        ds = _ds([entry])
        with pytest.raises(SlayerError) as exc:
            await storage.save_datasource(ds)
        msg = str(exc.value)
        assert entry["name"] in msg
        assert rule in msg.lower()
        assert await storage.get_datasource("gds") is None

    async def test_duplicate_names_rejected_case_insensitively(self) -> None:
        storage = YAMLStorage(base_dir=tempfile.mkdtemp())
        ds = _ds([{"name": "fiscal_year", "base": "year"}, {"name": "Fiscal_Year", "base": "year"}])
        with pytest.raises(SlayerError) as exc:
            await storage.save_datasource(ds)
        assert "fiscal_year" in str(exc.value).lower()
        assert await storage.get_datasource("gds") is None


def _weekday(origin: Any) -> int:
    return datetime.fromisoformat(str(origin).replace("T", " ")).weekday()


# ---------------------------------------------------------------------------
# Origin-anchored buckets
# ---------------------------------------------------------------------------

class TestBucketing:
    @MODULE_LOOP
    async def test_fiscal_year(self, engine) -> None:
        assert await _grouped(engine, granularity="fiscal_year", field="order_date", dataset="orders") == FY_ROWS

    @MODULE_LOOP
    @pytest.mark.parametrize("column", ["ts", "d"])
    async def test_mid_month_origin(self, engine, column) -> None:
        got = await _grouped(engine, granularity="billing_month", field=column, series="bill")
        assert got == {"2025-02-15": 1.0, "2025-03-15": 1.0}

    @MODULE_LOOP
    @pytest.mark.parametrize("column", ["ts", "d"])
    async def test_before_the_origin_and_multi_week_steps(self, engine, column) -> None:
        got = await _grouped(engine, granularity="sprint", field=column, series="sprint")
        assert got == {"2024-12-23": 1.0, "2025-01-06": 1.0, "2025-01-20": 1.0}

    @MODULE_LOOP
    async def test_sub_hour_buckets(self, engine) -> None:
        got = await _grouped(engine, granularity="quarter_hour", series="qh", width=16)
        assert got == {"2025-06-02 10:00": 3.0, "2025-06-02 10:15": 4.0, "2025-06-02 10:30": 8.0}


# ---------------------------------------------------------------------------
# Accepted wherever a built-in granularity is
# ---------------------------------------------------------------------------

class TestEveryPosition:
    @MODULE_LOOP
    async def test_functional_form_and_order_key(self, engine) -> None:
        functional = await engine.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["date_trunc('fiscal_year', orders.order_date)"], "metrics": [m("sum(orders.amount)", "s")],
            "order": [{"field": "date_trunc('fiscal_year', orders.order_date)", "direction": "desc"}],
        }))
        explicit = await engine.execute(SlayerQuery.model_validate({
            "population": "orders", "metrics": [m("sum(orders.amount)", "s")],
            "time_dimensions": [{"field": "orders.order_date", "granularity": "fiscal_year"}],
            "order": [{"field": "orders.order_date", "direction": "desc"}],
        }))
        assert functional.sql == explicit.sql
        assert functional.data == explicit.data
        assert [bucket_key(r["orders.order_date"], width=10) for r in functional.data] == sorted(FY_ROWS, reverse=True)

    @MODULE_LOOP
    async def test_time_dimensions_string_entry(self, engine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "orders", "metrics": [m("sum(orders.amount)", "s")],
            "time_dimensions": ["date_trunc('fiscal_year', orders.order_date)"],
        }))
        assert _series(resp, column="order_date") == FY_ROWS

    @MODULE_LOOP
    async def test_filter(self, engine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "orders", "metrics": [m("sum(orders.amount)", "s")],
            "filters": ["date_trunc('fiscal_year', orders.order_date) = '2024-04-01'"],
        }))
        assert float(value(resp.data[0], "s")) == 50.0

    @MODULE_LOOP
    async def test_inside_an_expression(self, engine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "orders", "metrics": [m("count_distinct(date_trunc('fiscal_year', orders.order_date))", "fys")],
        }))
        assert int(value(resp.data[0], "fys")) == 3

    @MODULE_LOOP
    async def test_on_the_spine(self, engine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "metrics": [m("sum(orders.amount)", "s")],
            "time_dimensions": [spine_td(granularity="fiscal_year", date_range=["2023-04-01", "2026-03-31"])],
        }))
        assert _series(resp, column="time_spine.timestamp") == FY_ROWS

    @MODULE_LOOP
    async def test_result_keys_follow_the_built_in_rules(self, engine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "orders", "metrics": [m("sum(orders.amount)", "s")],
            "time_dimensions": [{"field": "orders.order_date", "granularity": "month"},
                                {"field": "orders.order_date", "granularity": "fiscal_year"}],
        }))
        assert {"orders.order_date.month", "orders.order_date.fiscal_year"} <= set(resp.data[0])

    @MODULE_LOOP
    @pytest.mark.parametrize("query", [
        {"population": "orders", "metrics": [m("sum(orders.amount)", "s")],
         "time_dimensions": [{"field": "orders.order_date", "granularity": "fiscal_yr"}]},
        {"population": "orders", "metrics": [m("sum(orders.amount)", "s")], "dimensions": ["mnth(orders.order_date)"]},
    ], ids=["time-dimension", "functional"])
    async def test_unknown_name(self, engine, query) -> None:
        parsed = SlayerQuery.model_validate(query)  # construction accepts any name
        with pytest.raises(QueryTypeError) as exc:
            await engine.execute(parsed, dry_run=True)
        msg = str(exc.value)
        for name in (*BUILT_IN_GRANULARITIES, *GRANULARITY_NAMES):
            assert name in msg

    @MODULE_LOOP
    async def test_relative_token_against_a_text_column(self, engine) -> None:
        query = SlayerQuery.model_validate({
            "population": "events", "metrics": [m("sum(events.amount)", "s")], "filters": ["events.series = 'this fiscal_year'"],
        })
        with pytest.raises(DateOperandTypeError) as exc:
            await engine.execute(query, dry_run=True)
        assert "series" in str(exc.value)

    async def test_refining_a_saved_query(self, private_engine: SlayerQueryEngine) -> None:
        await private_engine.create_dataset_from_query(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [m("sum(orders.amount)", "s")],
            "time_dimensions": [{"field": "orders.order_date", "granularity": "fiscal_year"}],
        }), name="fy")
        window = {"time_dimensions": [{"field": "orders.order_date", "granularity": "FISCAL_YEAR",
                                       "date_range": ["2024-04-01", "2025-03-31"]}]}
        resp = await private_engine.execute("fy", refine=window)
        assert [float(value(r, "s")) for r in resp.data] == [50.0]
        saved = SlayerQuery.model_validate({"population": "orders", **window})
        moved = QueryRefinement.model_validate(
            {"time_dimensions": [{**window["time_dimensions"][0], "date_range": ["2025-04-01", None]}]})
        with pytest.raises(RefinementConflictError) as exc:
            refine_query(saved=saved, refinement=moved)
        assert "order_date@FISCAL_YEAR" in str(exc.value)

    async def test_name_scoped_to_its_datasource(self, private_engine: SlayerQueryEngine) -> None:
        cfg = await private_engine.storage.get_datasource("test")
        assert cfg is not None
        await private_engine.storage.save_datasource(DatasourceConfig(name="other", type=cfg.type, database=cfg.database))
        other = cg_orders_dataset().model_copy(update={"name": "orders2", "data_source": "other"})
        await private_engine.storage.save_dataset(other)
        query = SlayerQuery.model_validate({
            "population": "orders2", "metrics": [m("sum(orders2.amount)", "s")],
            "time_dimensions": [{"field": "orders2.order_date", "granularity": "fiscal_year"}],
        })
        with pytest.raises(QueryTypeError) as exc:
            await private_engine.execute(query, dry_run=True)
        assert "fiscal_year" in str(exc.value)
        assert "month" in str(exc.value)


# ---------------------------------------------------------------------------
# Nesting is boundary containment
# ---------------------------------------------------------------------------

async def _save(engine: SlayerQueryEngine, dataset: SlayerDataset) -> None:
    await engine.storage.save_dataset(dataset)


class TestNesting:
    async def test_month_nests_into_the_fiscal_year_week_does_not(self, private_engine) -> None:
        await _save(private_engine, bucketed_dataset(name="o_month", source="orders", field="order_date", granularity="month"))
        await _save(private_engine, bucketed_dataset(name="o_week", source="orders", field="order_date", granularity="week"))
        resp = await private_engine.execute(SlayerQuery.model_validate({
            "population": "o_month", "metrics": [m("sum(o_month.rev)", "s")],
            "time_dimensions": [{"field": "o_month.order_date", "granularity": "fiscal_year"}],
        }))
        assert _series(resp, column="order_date") == FY_ROWS
        weekly = SlayerQuery.model_validate({
            "population": "o_week", "metrics": [m("sum(o_week.rev)", "s")],
            "time_dimensions": [{"field": "o_week.order_date", "granularity": "fiscal_year"}],
        })
        with pytest.raises(TimeDimensionFieldError) as exc:
            await private_engine.execute(weekly, dry_run=True)
        assert "week" in str(exc.value)
        assert "fiscal_year" in str(exc.value)

    @MODULE_LOOP
    async def test_the_fiscal_year_does_not_nest_into_the_calendar_year(self, engine) -> None:
        stage = SlayerQuery.model_validate({
            "name": "fy", "population": "orders", "metrics": [m("sum(orders.amount)", "rev")],
            "time_dimensions": [{"field": "orders.order_date", "granularity": "fiscal_year"}],
        })
        main = SlayerQuery.model_validate({
            "population": "fy", "metrics": [m("sum(fy.rev)", "s")],
            "time_dimensions": [{"field": "fy.order_date", "granularity": "year"}],
        })
        with pytest.raises(TimeDimensionFieldError) as exc:
            await engine.execute([stage, main], dry_run=True)
        assert "fiscal_year" in str(exc.value)
        assert "year" in str(exc.value).replace("fiscal_year", "")

    @pytest.mark.parametrize(("stored", "requested", "ok"), [
        ("quarter_hour", "hour", True),
        ("minute", "quarter_hour", True),
        ("hour", "quarter_hour", False),
    ])
    async def test_minute_multiples(self, private_engine, stored, requested, ok) -> None:
        await _save(private_engine, bucketed_dataset(name="ev_b", source="events", field="ts", granularity=stored))
        query = SlayerQuery.model_validate({
            "population": "ev_b", "metrics": [m("sum(ev_b.rev)", "s")],
            "time_dimensions": [{"field": "ev_b.ts", "granularity": requested}],
        })
        if ok:
            resp = await private_engine.execute(query)
            assert sum(float(value(r, "s")) for r in resp.data) == pytest.approx(23.0)
        else:
            with pytest.raises(TimeDimensionFieldError) as exc:
                await private_engine.execute(query, dry_run=True)
            assert stored in str(exc.value)
            assert requested in str(exc.value)

    @pytest.mark.parametrize(("base", "multiple", "ok"), [
        (TimeGranularity.MINUTE, 15, True),
        (TimeGranularity.HOUR, 5, False),     # 5h does not tile a day, so later month starts miss
        (TimeGranularity.MINUTE, 7, False),
    ])
    def test_fixed_into_month_needs_a_day_divisor(self, base, multiple, ok) -> None:
        origin = datetime(2000, 1, 1)
        assert boundaries_nest(fine=(base, multiple, origin), coarse=(TimeGranularity.MONTH, 1, origin)) is ok

    @pytest.mark.parametrize(("stored", "requested", "ok"), [
        ("week", "sprint", True),          # 14 days = 2 weeks, Monday origin
        ("sprint", "week", False),
        ("day", "sprint", True),
        ("month", "fiscal_year", True),
        ("quarter", "fiscal_year", True),  # April origin is a quarter boundary
        ("month", "billing_month", False),  # origins differ in day of month
        ("billing_month", "fiscal_year", False),
        ("fiscal_year", "year", False),
        ("quarter", "year", True),
        ("day", "fiscal_year", True),
        ("hour", "fiscal_year", True),
        ("quarter_hour", "month", True),
        ("week", "fiscal_year", False),    # never week into a month family
        ("month", "sprint", False),        # never a month family into a fixed length
        ("quarter_hour", "quarter_hour", True),
    ])
    async def test_boundary_containment(self, private_engine, stored, requested, ok) -> None:
        model = SlayerDataset.model_validate({
            "name": "hand", "sql_table": "events", "data_source": "test",
            "fields": [{"name": "id", "datatype": "Integer", "primary_key": True},
                        {"name": "ts", "datatype": "DateTime", "granularity": stored},
                        {"name": "amount", "datatype": "Float"}],
        })
        await _save(private_engine, model)
        query = SlayerQuery.model_validate({
            "population": "hand", "metrics": [m("sum(hand.amount)", "s")],
            "time_dimensions": [{"field": "hand.ts", "granularity": requested}],
        })
        if ok:
            await private_engine.execute(query, dry_run=True)
        else:
            with pytest.raises(TimeDimensionFieldError):
                await private_engine.execute(query, dry_run=True)

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_a_five_hour_grain_does_not_nest_into_the_month(self, backend) -> None:
        five_hours = {"name": "five_hours", "base": "hour", "multiple": 5}
        async with cg_engine(backend, datasource_fields={"granularities": [*GRANULARITIES, five_hours]}) as eng:
            for stored in ("five_hours", "quarter_hour"):
                await _save(eng, bucketed_dataset(name=f"ev_{stored}", source="events", field="ts",
                                                granularity=stored))
            ok = await eng.execute(SlayerQuery.model_validate({
                "population": "ev_quarter_hour", "metrics": [m("sum(ev_quarter_hour.rev)", "s")],
                "time_dimensions": [{"field": "ev_quarter_hour.ts", "granularity": "month"}],
            }))
            assert sum(float(value(r, "s")) for r in ok.data) == pytest.approx(23.0)
            query = SlayerQuery.model_validate({
                "population": "ev_five_hours", "metrics": [m("sum(ev_five_hours.rev)", "s")],
                "time_dimensions": [{"field": "ev_five_hours.ts", "granularity": "month"}],
            })
            with pytest.raises(TimeDimensionFieldError) as exc:
                await eng.execute(query, dry_run=True)
            assert "five_hours" in str(exc.value)


# ---------------------------------------------------------------------------
# DatasetField.granularity accepts a datasource granularity
# ---------------------------------------------------------------------------

class TestColumnGranularity:
    async def test_custom_value_round_trips_and_rebuckets(self, private_engine: SlayerQueryEngine) -> None:
        model = cg_orders_dataset(order_date_granularity="fiscal_year").model_copy(update={"name": "orders_fy"})
        await _save(private_engine, model)
        loaded = await private_engine.storage.get_dataset("orders_fy", data_source="test")
        assert loaded is not None
        assert str(next(c for c in loaded.fields if c.name == "order_date").granularity) == "fiscal_year"
        resp = await private_engine.execute(SlayerQuery.model_validate({
            "population": "orders_fy", "metrics": [m("sum(orders_fy.amount)", "s")],
            "time_dimensions": [{"field": "orders_fy.order_date", "granularity": "fiscal_year"}],
        }))
        assert _series(resp, column="order_date") == FY_ROWS
        monthly = SlayerQuery.model_validate({
            "population": "orders_fy", "metrics": [m("sum(orders_fy.amount)", "s")],
            "time_dimensions": [{"field": "orders_fy.order_date", "granularity": "month"}],
        })
        with pytest.raises(TimeDimensionFieldError):
            await private_engine.execute(monthly, dry_run=True)

    async def test_undefined_custom_value(self, private_engine: SlayerQueryEngine) -> None:
        cfg = await private_engine.storage.get_datasource("test")
        assert cfg is not None
        await private_engine.storage.save_datasource(DatasourceConfig(name="other", type=cfg.type, database=cfg.database))
        model = cg_orders_dataset(order_date_granularity="fiscal_year").model_copy(
            update={"name": "orders2", "data_source": "other"},
        )
        with pytest.raises(SlayerError) as exc:
            await private_engine.storage.save_dataset(model)
        assert "order_date" in str(exc.value)
        assert "fiscal_year" in str(exc.value)
        assert await private_engine.storage.get_dataset("orders2", data_source="other") is None
        await private_engine.storage.save_dataset(model, _validate=False)
        query = SlayerQuery.model_validate({"population": "orders2", "metrics": [m("sum(orders2.amount)", "s")]})
        with pytest.raises(QueryTypeError) as exc:
            await private_engine.execute(query, dry_run=True)
        assert "fiscal_year" in str(exc.value)


@pytest.mark.parametrize("dialect", ["mysql", "snowflake"])
def test_bucket_index_floors_where_an_integer_cast_rounds(dialect: str) -> None:
    quarter_hour = CustomGranularity.model_validate({"name": "quarter_hour", "base": "minute", "multiple": 15})
    bucket = get_dialect(dialect).build_bucket(
        col_expr=exp.column("t"), granularity=quarter_hour, operand=DataType.DATETIME,
    )
    assert bucket.find(exp.Floor) is not None
