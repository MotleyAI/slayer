"""Cube views import as composite datasets over the datasets their cubes imported as (spec: importers/cube-import ›
A view imports as a composite dataset, › View members are references, › A multi-fact view imports as a shared
composite, › Shared view dimensions import as shared relationships, › View measures, dimensions and default filters
import, › View constructs that do not import are reported)."""

import contextlib
import datetime
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any, Literal, cast

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.syntax import AggCall, Ref, parse_expr
from slayer.cube.converter import CubeToSlayerConverter
from slayer.cube.models import (
    CubeCube,
    CubeDimension,
    CubeJoin,
    CubeMeasure,
    CubeProject,
    CubeView,
    CubeViewCubeRef,
)
from slayer.cube.report import CubeConversionIssue, CubeConversionReport, CubeIssueCategory
from slayer.engine.query_engine import SlayerQueryEngine
from tests._cube_helpers import convert, field_of, meta, metric
from tests._ossie_gate import IN_PROCESS, Approx
from tests._ossie_gate_fixtures import Table, file_provider, gate_engine
from tests._slayer_sql_fixtures import assert_rows

DS = "cube"
JAN1, JAN2, JAN3 = (datetime.date(2026, 1, d) for d in (1, 2, 3))
JAN, FEB, MAR = (datetime.date(2026, m, 1) for m in (1, 2, 3))


# --------------------------------------------------------------------------- #
# Tables
# --------------------------------------------------------------------------- #
ORDERS = Table(name="orders", columns=(("id", "INT"), ("status", "TEXT"), ("amount", "DOUBLE"),
                                       ("customer_id", "INT"), ("created_at", "DATE")),
               rows=((1, "paid", 10.0, 101, JAN1), (2, "paid", 20.0, 101, JAN2), (3, "open", 5.0, 102, JAN3)))
CUSTOMERS = Table(name="customers", columns=(("id", "INT"), ("name", "TEXT"), ("region_id", "INT")),
                  rows=((101, "Ann", 1), (102, "Bo", 2)))
REGIONS = Table(name="regions", columns=(("id", "INT"), ("name", "TEXT")), rows=((1, "North"), (2, "South")))
LINE_ITEMS = Table(name="line_items", columns=(("id", "INT"), ("order_id", "INT"), ("sku", "TEXT")),
                   rows=((1, 1, "a"), (2, 1, "b"), (3, 2, "a")))
DATES = Table(name="dates", columns=(("date", "DATE"),), rows=((JAN1,), (JAN2,), (JAN3,)))
RETURNS = Table(name="returns", columns=(("id", "INT"), ("customer_id", "INT"), ("refund_amount", "DOUBLE"),
                                         ("created_at", "DATE")),
                rows=((1, 101, 7.0, JAN2), (2, 102, 3.0, JAN3), (3, 102, 1.0, JAN3)))
AD_SPEND = Table(name="ad_spend", columns=(("id", "INT"), ("spend", "DOUBLE"), ("created_at", "DATE")),
                 rows=((1, 100.0, JAN1), (2, 50.0, JAN2)))
INCOME = Table(name="income", columns=(("id", "INT"), ("branch", "TEXT"), ("amount", "DOUBLE"),
                                       ("received_at", "DATE")),
               rows=((1, "A", 100.0, datetime.date(2026, 1, 5)), (2, "A", 50.0, datetime.date(2026, 2, 10)),
                     (3, "B", 30.0, datetime.date(2026, 1, 20))))
EXPENSES = Table(name="expenses", columns=(("id", "INT"), ("branch", "TEXT"), ("amount", "DOUBLE"),
                                           ("spent_at", "DATE")),
                 rows=((1, "A", 40.0, datetime.date(2026, 1, 7)), (2, "B", 20.0, datetime.date(2026, 3, 1))))
TICKETS = Table(name="tickets", columns=(("id", "INT"), ("opened_at", "DATE"), ("resolved_at", "DATE")),
                rows=((1, JAN1, JAN3), (2, JAN3, JAN3)))
TABLES = (ORDERS, CUSTOMERS, REGIONS, LINE_ITEMS, DATES, RETURNS, AD_SPEND, INCOME, EXPENSES, TICKETS)


# --------------------------------------------------------------------------- #
# Cubes
# --------------------------------------------------------------------------- #
ID = {"name": "id", "sql": "{CUBE}.id", "type": "number", "primary_key": True}
PAID = [{"sql": "{CUBE}.status = 'paid'"}]


def _join(target: str, sql: str, **extra: Any) -> dict[str, Any]:
    return {"name": target, "relationship": "many_to_one", "sql": sql, **extra}


def _dim(name: str, **extra: Any) -> dict[str, Any]:
    return {"name": name, "sql": "{CUBE}." + name, **extra}


def _sum(name: str, column: str, **extra: Any) -> dict[str, Any]:
    return {"name": name, "type": "sum", "sql": "{CUBE}." + column, **extra}


COUNT = {"name": "count", "type": "count"}
TO_CUSTOMERS = _join("customers", "{CUBE}.customer_id = {customers}.id")
TO_DATES = _join("dates", "{CUBE}.created_at = {dates}.date")

ORDERS_CUBE = {"name": "orders", "sql_table": "orders", "joins": [TO_CUSTOMERS],
               "dimensions": [ID, _dim("status")],
               "measures": [COUNT, _sum("total", "amount"), _sum("paid_sum", "amount", filters=PAID),
                            {"name": "paid_share", "type": "number", "sql": "{paid_sum} / {total}"}]}
CUSTOMERS_CUBE = {"name": "customers", "sql_table": "customers",
                  "joins": [_join("regions", "{CUBE}.region_id = {regions}.id")],
                  "dimensions": [ID, _dim("name")]}
REGIONS_CUBE = {"name": "regions", "sql_table": "regions", "dimensions": [ID, _dim("name")]}
SHOP_CUBES = [ORDERS_CUBE, CUSTOMERS_CUBE, REGIONS_CUBE]

DATES_CUBE = {"name": "dates", "sql_table": "dates",
              "dimensions": [{"name": "date", "sql": "{CUBE}.date", "type": "time", "primary_key": True}]}
FACT_CUSTOMERS = {"name": "customers", "sql_table": "customers", "dimensions": [ID, _dim("name")]}


def _fact(name: str, measures: list[dict[str, Any]], *, joins: list[dict[str, Any]]) -> dict[str, Any]:
    return {"name": name, "sql_table": name, "joins": joins,
            "dimensions": [ID, _dim("created_at", type="time")], "measures": measures}


FACT_ORDERS = _fact("orders", [COUNT, _sum("total_amount", "amount")], joins=[TO_CUSTOMERS, TO_DATES])
FACT_RETURNS = _fact("returns", [COUNT, _sum("total_refund", "refund_amount")], joins=[TO_CUSTOMERS, TO_DATES])
FACT_AD_SPEND = _fact("ad_spend", [_sum("total_spend", "spend")], joins=[TO_DATES])
FACT_CUBES = [FACT_ORDERS, FACT_RETURNS, FACT_CUSTOMERS, DATES_CUBE]


def _customer_overview(*extra_cubes: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"name": "customer_overview", "cubes": [
        {"join_path": "orders", "prefix": True, "includes": ["count", "total_amount"]},
        {"join_path": "returns", "prefix": True, "includes": ["count", "total_refund"]},
        *extra_cubes,
        {"join_path": "customers", "includes": ["name"]},
        {"join_path": "dates", "includes": ["date"]}], **extra}


def _ledger_cube(name: str, *, time: str) -> dict[str, Any]:
    return {"name": name, "sql_table": name, "dimensions": [ID, _dim("branch"), _dim(time, type="time")],
            "measures": [_sum("total", "amount")]}


SHARED_DATE = {"name": "date", "type": "time", "shared": True}


def _ledger_view(*, income_date: str = "income.received_at") -> dict[str, Any]:
    return {"name": "ledger", "dimensions": [SHARED_DATE, {"name": "branch", "type": "string", "shared": True}],
            "cubes": [
                {"join_path": "income", "prefix": True, "includes": ["total"],
                 "dimension_remap": {"date": income_date, "branch": "income.branch"}},
                {"join_path": "expenses", "prefix": True, "includes": ["total"],
                 "dimension_remap": {"date": "expenses.spent_at", "branch": "expenses.branch"}}]}


LEDGER_CUBES = [_ledger_cube("income", time="received_at"), _ledger_cube("expenses", time="spent_at")]

TICKETS_CUBE = {"name": "tickets", "sql_table": "tickets",
                "joins": [_join("dates", "{CUBE}.opened_at = {opened_on}.date", alias="opened_on"),
                          _join("dates", "{CUBE}.resolved_at = {resolved_on}.date", alias="resolved_on")],
                "dimensions": [ID, _dim("opened_at", type="time"), _dim("resolved_at", type="time")],
                "measures": [COUNT]}


def _support_view() -> dict[str, Any]:
    return {"name": "support", "dimensions": [SHARED_DATE], "cubes": [
        {"join_path": "tickets", "alias": "opened", "prefix": True, "includes": ["count"],
         "dimension_remap": {"date": "tickets.opened_on.date"}},
        {"join_path": "tickets", "alias": "resolved", "prefix": True, "includes": ["count"],
         "dimension_remap": {"date": "tickets.resolved_on.date"}}]}


def project(cubes: Sequence[dict[str, Any]], *views: dict[str, Any]) -> CubeProject:
    return CubeProject.model_validate({"cubes": list(cubes), "views": list(views)})


# --------------------------------------------------------------------------- #
# Reading a composite
# --------------------------------------------------------------------------- #
def _dump(dataset: SlayerDataset) -> dict[str, Any]:
    return dataset.model_dump(mode="json", exclude_none=True, by_alias=True)


def _is_composite(dataset: SlayerDataset) -> bool:
    return "composite" in _dump(dataset)


def composite_of(dataset: SlayerDataset) -> dict[str, Any]:
    dump = _dump(dataset)
    assert "composite" in dump, f"{dataset.name} is not a composite: {sorted(dump)}"
    return dump["composite"]


def base_of(comp: dict[str, Any]) -> dict[str, Any]:
    assert "base" in comp, f"not a base composite: {sorted(comp)}"
    base = comp["base"]
    return {"dataset": base} if isinstance(base, str) else base


def members_of(comp: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {m.get("alias", m.get("dataset")): m for m in comp.get("members", [])}


def shared_to(comp: dict[str, Any], target: str) -> dict[str, Any]:
    found = [s for s in comp.get("shared", []) if s.get("to") == target]
    assert len(found) == 1, f"no single shared relationship to {target}: {comp.get('shared')}"
    return found[0]


def shared_named(comp: dict[str, Any], name: str) -> dict[str, Any]:
    found = [s for s in comp.get("shared", []) if s.get("name") == name]
    assert len(found) == 1, f"no shared {name}: {comp.get('shared')}"
    return found[0]


def own_names(dataset: SlayerDataset, kind: str) -> set[str]:
    return {entry["name"] for entry in _dump(dataset).get(kind, [])}


def exposed(entry: dict[str, Any], kind: str, member: SlayerDataset) -> set[str]:
    """What a member's exposure list for ``kind`` selects of ``member``'s visible names."""
    visible = ({f.name for f in member.fields if not f.hidden} if kind == "fields"
               else {m.name for m in member.metrics if m.name is not None})
    out: set[str] = set()
    for item in entry.get(kind, ["*"]):
        if item == "*":
            out |= visible
        elif item.startswith("!"):
            out.discard(item[1:])
        else:
            out.add(item)
    return out


def category(name: str) -> CubeIssueCategory:
    found = getattr(CubeIssueCategory, name, None)
    if found is None:
        pytest.fail(f"CubeIssueCategory has no {name}")
    return found


def view_issues(report: CubeConversionReport, *, view: str, kind: CubeIssueCategory) -> list[CubeConversionIssue]:
    return [i for i in report.issues if i.category == kind and i.view == view]


def _names(issue: CubeConversionIssue, text: str) -> bool:
    return text in (issue.member or "") or text in issue.message


# --------------------------------------------------------------------------- #
# Importing into an engine
# --------------------------------------------------------------------------- #
@pytest.fixture(params=IN_PROCESS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


#: SQLite's DATE columns import as String, so time grains run where a Cube time dimension imports as a date.
TIME_GRAINS = pytest.mark.parametrize("backend", ["duckdb"])


Imported = tuple[SlayerQueryEngine, dict[str, SlayerDataset], CubeConversionReport]


@contextlib.asynccontextmanager
async def imported(backend: str, base: Path, cube_project: CubeProject) -> AsyncGenerator[Imported]:
    """``cube_project`` imported over the seeded tables, typed from the database; composites saved validated."""
    provider = file_provider(cast(Literal["sqlite", "duckdb"], backend), base / "db", TABLES)
    async with gate_engine(provider, base / "engine", data_source=DS) as engine:
        converter = CubeToSlayerConverter(project=cube_project, data_source=DS)
        await converter.collect_metadata(client=engine.client_for(provider.datasource(DS)))
        result = converter.convert()
        for dataset in result.datasets:
            if not _is_composite(dataset):
                await engine.storage.save_dataset(dataset, _validate=False)
        for dataset in result.datasets:
            if _is_composite(dataset):
                await engine.storage.save_dataset(dataset)
        yield engine, {d.name: d for d in result.datasets}, result.report


def _grouped(response: Any) -> dict[Any, Any]:
    return {row[response.columns[0]]: row[response.columns[1]] for row in response.data}


# --------------------------------------------------------------------------- #
# Aligned: the shape of a base composite (the orders/customers project)
# --------------------------------------------------------------------------- #
def _orders_customers_cubes(*, orders_sql_mode: bool = False) -> list[CubeCube]:
    return [
        CubeCube(
            name="orders",
            sql="SELECT * FROM public.orders" if orders_sql_mode else None,
            sql_table=None if orders_sql_mode else "public.orders",
            joins=[CubeJoin(name="customers", relationship="many_to_one",
                            sql="{CUBE}.customer_id = {customers.id}")],
            measures=[CubeMeasure(name="count", type="count"),
                      CubeMeasure(name="total_revenue", type="sum", sql="{CUBE}.amount")],
            dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number",
                                      primary_key=True),
                        CubeDimension(name="status", sql="{CUBE}.status", type="string")],
        ),
        CubeCube(
            name="customers", sql_table="public.customers",
            measures=[CubeMeasure(name="lifetime_value", type="sum", sql="{CUBE}.ltv")],
            dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number",
                                      primary_key=True),
                        CubeDimension(name="name", sql="{CUBE}.name", type="string"),
                        CubeDimension(name="region", sql="{CUBE}.region", type="string")],
        ),
    ]


def _view() -> CubeView:
    return CubeView(name="orders_overview", cubes=[
        CubeViewCubeRef(join_path="orders",
                        includes=["count", "total_revenue", "status"]),
        CubeViewCubeRef(join_path="orders.customers", prefix=True,
                        includes=["name", "region", "lifetime_value"]),
    ])


def _overview() -> tuple[dict[str, SlayerDataset], dict[str, Any]]:
    models, _ = convert(CubeProject(cubes=_orders_customers_cubes(), views=[_view()]))
    return models, composite_of(models["orders_overview"])


def test_view_facade_model_basic_shape():
    models, comp = _overview()
    assert base_of(comp)["dataset"] == "orders"
    assert meta(models["orders_overview"])["cube_kind"] == "view"
    customers = members_of(comp)["customers"]
    assert customers["dataset"] == "customers"
    assert customers.get("from", "orders") == "orders"


def test_view_root_dimension_is_local_derived_column():
    models, comp = _overview()
    assert "status" in own_names(models["orders_overview"], "fields")
    assert "status" in exposed(base_of(comp), "fields", models["orders"])


def test_view_prefixed_joined_dimension_references_joined_column():
    models, comp = _overview()
    # prefix: true → "<cube>_<member>" (Cube prepends the cube name verbatim).
    assert "customers_name" in own_names(models["orders_overview"], "fields")
    assert "name" in exposed(members_of(comp)["customers"], "fields", models["customers"])


def test_view_root_measure_carries_underlying_column():
    """A root measure is read by reference: nothing it reads is copied onto the view."""
    models, comp = _overview()
    view = models["orders_overview"]
    assert "total_revenue" in own_names(view, "metrics")
    assert "total_revenue" in exposed(base_of(comp), "metrics", models["orders"])
    assert "amount" not in own_names(view, "fields")


def test_view_joined_measure_is_cross_model_underlying_column_ref():
    models, comp = _overview()
    assert "customers_lifetime_value" in own_names(models["orders_overview"], "metrics")
    assert "lifetime_value" in exposed(members_of(comp)["customers"], "metrics", models["customers"])


def test_view_count_measure_maps_to_star_count():
    models, comp = _overview()
    assert "count" in own_names(models["orders_overview"], "metrics")
    assert "count" in exposed(base_of(comp), "metrics", models["orders"])


def test_view_reexport_keeps_rolling_window():
    cubes = _orders_customers_cubes()
    cubes[0].measures += [
        CubeMeasure(name="rev_30d", type="sum", sql="{CUBE}.amount",
                    rolling_window={"trailing": "30 day"}),
        CubeMeasure(name="count_7d", type="count", rolling_window={"trailing": "7 day"}),
    ]
    cubes[1].measures.append(CubeMeasure(name="ltv_30d", type="sum", sql="{CUBE}.ltv",
                                         rolling_window={"trailing": "30 day"}))
    view = CubeView(name="orders_overview", cubes=[
        CubeViewCubeRef(join_path="orders", includes=["rev_30d", "count_7d", "status"]),
        CubeViewCubeRef(join_path="orders.customers", prefix=True, includes=["ltv_30d"]),
    ])
    models, _ = convert(CubeProject(cubes=cubes, views=[view]))
    comp = composite_of(models["orders_overview"])
    assert own_names(models["orders_overview"], "metrics") == {"rev_30d", "count_7d", "customers_ltv_30d"}
    assert {"rev_30d", "count_7d"} <= exposed(base_of(comp), "metrics", models["orders"])
    assert "ltv_30d" in exposed(members_of(comp)["customers"], "metrics", models["customers"])
    # the view reads the members' own windowed metrics
    assert metric(models["orders"], "rev_30d").expression == "sum(amount, window='30d')"
    assert metric(models["customers"], "ltv_30d").expression == "sum(ltv, window='30d')"


def test_view_default_filters_become_model_filters():
    view = _view()
    view.default_filters = [{"member": "orders.status", "operator": "equals",
                             "values": ["completed"]}]
    project_ = CubeProject(cubes=_orders_customers_cubes(), views=[view])
    models, _ = convert(project_)
    composite_of(models["orders_overview"])
    filters = " ".join(_dump(models["orders_overview"]).get("filters", []))
    assert "completed" in filters


def test_view_on_sql_backed_root_mirrors_sql_source():
    """The view has no source of its own; its base is the SQL-backed root dataset."""
    project_ = CubeProject(cubes=_orders_customers_cubes(orders_sql_mode=True),
                           views=[_view()])
    models, _ = convert(project_)
    dump = _dump(models["orders_overview"])
    assert "source" not in dump
    assert "source_queries" not in dump
    assert base_of(composite_of(models["orders_overview"]))["dataset"] == "orders"
    assert models["orders"].source_query() == "SELECT * FROM public.orders"


def test_view_folders_parked_in_meta_and_reported():
    view = _view()
    view.folders = [{"name": "Revenue", "includes": ["total_revenue"]}]
    project = CubeProject(cubes=_orders_customers_cubes(), views=[view])
    models, report = convert(project)
    assert meta(models["orders_overview"])["cube_unmapped"]["folders"]
    assert any(i.category == CubeIssueCategory.FOLDERS_UNMAPPED for i in report.issues)


def test_view_excludes_drops_member():
    view = CubeView(name="ov", cubes=[
        CubeViewCubeRef(join_path="orders", includes="*", excludes=["status"]),
    ])
    models, _ = convert(CubeProject(cubes=_orders_customers_cubes(), views=[view]))
    base = base_of(composite_of(models["ov"]))
    assert "status" not in exposed(base, "fields", models["orders"])
    assert "total_revenue" in exposed(base, "metrics", models["orders"])


def test_view_includes_star_takes_all_members():
    view = CubeView(name="ov", cubes=[
        CubeViewCubeRef(join_path="orders", includes="*"),
    ])
    models, _ = convert(CubeProject(cubes=_orders_customers_cubes(), views=[view]))
    base = base_of(composite_of(models["ov"]))
    assert "status" in exposed(base, "fields", models["orders"])
    assert {"total_revenue", "count"} <= exposed(base, "metrics", models["orders"])


def test_view_include_entry_without_name_reported():
    # An includes entry with no valid `name` (Cube requires one) — e.g.
    # `{"alias": ...}` or `{}` — is a parse error, not silently dropped or
    # reported with a confusing member=None. Valid siblings still convert.
    view = CubeView(name="ov", cubes=[
        CubeViewCubeRef(join_path="orders",
                        includes=[{"alias": "s"}, {}, "status"]),
    ])
    project = CubeProject(cubes=_orders_customers_cubes(), views=[view])
    models, report = convert(project)
    assert models["ov"].get_field("status") is not None
    parse_errors = [i for i in report.issues
                    if i.category == CubeIssueCategory.PARSE_ERROR]
    assert len(parse_errors) == 2  # one for {"alias": ...}, one for {}
    assert all(i.member is None for i in parse_errors)


def test_view_disconnected_members_reported():
    cubes = _orders_customers_cubes()
    cubes[1].joins.append(CubeJoin(name="regions", relationship="many_to_one",
                                   sql="{CUBE}.region_id = {regions.id}"))
    cubes += [CubeCube(name="regions", sql_table="public.regions",
                       dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number", primary_key=True),
                                   CubeDimension(name="label", sql="{CUBE}.label", type="string")]),
              CubeCube(name="weather", sql_table="public.weather",
                       dimensions=[CubeDimension(name="temp", sql="{CUBE}.temp", type="number")])]
    deep = CubeView(name="ov", cubes=[
        CubeViewCubeRef(join_path="orders", includes=["status"]),
        CubeViewCubeRef(join_path="orders.customers.regions", includes=["label"]),  # two hops
    ])
    detached = CubeView(name="ov_weather", cubes=[
        CubeViewCubeRef(join_path="orders", includes=["status"]),
        CubeViewCubeRef(join_path="orders.weather", includes=["temp"]),  # orders does not join weather
    ])
    models, report = convert(CubeProject(cubes=cubes, views=[deep, detached]))
    regions = members_of(composite_of(models["ov"]))["regions"]
    assert regions.get("from") == "customers"
    assert not view_issues(report, view="ov", kind=CubeIssueCategory.DISCONNECTED_VIEW)
    assert any(_names(i, "weather")
               for i in view_issues(report, view="ov_weather", kind=CubeIssueCategory.DISCONNECTED_VIEW))


async def test_view_fanout_risk_reported(backend: str, tmp_path: Path) -> None:
    line_items = {"name": "line_items", "sql_table": "line_items",
                  "dimensions": [ID, _dim("order_id", type="number"), _dim("sku")]}
    orders = {**ORDERS_CUBE, "joins": [{"name": "line_items", "relationship": "one_to_many",
                                        "sql": "{CUBE}.id = {line_items}.order_id"}]}
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["count", "total"]},
                                    {"join_path": "orders.line_items", "includes": ["sku"]}]}
    async with imported(backend, tmp_path, project([orders, line_items], view)) as (engine, models, report):
        composite_of(models["ov"])
        assert not [i for i in report.issues if i.category.value == "view_fanout_risk"]
        response = await engine.execute({"population": "ov", "metrics": ["ov.count", "ov.total"]})
    assert_rows(response, [(3, 35)], backend=backend)


async def test_a_dimension_across_a_to_many_join_stays_on_its_member(backend: str, tmp_path: Path) -> None:
    """Spec scenario: A dimension across a to-many join."""
    line_items = {"name": "line_items", "sql_table": "line_items",
                  "dimensions": [ID, _dim("order_id", type="number"), _dim("sku")]}
    orders = {**ORDERS_CUBE, "joins": [{"name": "line_items", "relationship": "one_to_many",
                                        "sql": "{CUBE}.id = {line_items}.order_id"}]}
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["count"]},
                                    {"join_path": "orders.line_items", "includes": ["sku"]}]}
    async with imported(backend, tmp_path, project([orders, line_items], view)) as (engine, models, report):
        assert "sku" not in own_names(models["ov"], "fields")
        assert "sku" in exposed(members_of(composite_of(models["ov"]))["line_items"], "fields", models["line_items"])
        assert any(_names(i, "sku") for i in report.issues if i.view == "ov")
        response = await engine.execute({"population": "ov", "dimensions": ["ov.line_items.sku"],
                                         "metrics": ["count(ov.line_items.*)"]})
    # order 3 has no line item: its row reaches none
    assert_rows(response, [("a", 2), ("b", 1), (None, 0)], backend=backend, ordered=False)


def test_view_extends_flattens_member_lists():
    base = CubeView(name="base_view", cubes=[
        CubeViewCubeRef(join_path="orders", includes=["status"])])
    child = CubeView(name="child_view", extends="base_view", cubes=[
        CubeViewCubeRef(join_path="orders", includes=["total_revenue"])])
    project = CubeProject(cubes=_orders_customers_cubes(), views=[base, child])
    models, _ = convert(project)
    child_model = models["child_view"]
    assert child_model.get_field("status") is not None        # inherited
    assert child_model.get_metric("total_revenue") is not None  # own


def test_view_star_skips_private_member():
    cubes = _orders_customers_cubes()
    # mark a root-cube dimension private
    cubes[0].dimensions.append(CubeDimension(name="internal_flag", sql="{CUBE}.flag",
                                             type="string", public=False))
    view = CubeView(name="ov", cubes=[CubeViewCubeRef(join_path="orders", includes="*")])
    models, _ = convert(CubeProject(cubes=cubes, views=[view]))
    base = base_of(composite_of(models["ov"]))
    assert "internal_flag" not in exposed(base, "fields", models["orders"])
    assert "status" in exposed(base, "fields", models["orders"])


def test_view_default_filter_escapes_single_quotes():
    view = _view()
    view.default_filters = [{"member": "orders.status", "operator": "equals",
                             "values": ["O'Reilly"]}]
    models, _ = convert(CubeProject(cubes=_orders_customers_cubes(), views=[view]))
    composite_of(models["orders_overview"])
    filters = " ".join(_dump(models["orders_overview"]).get("filters", []))
    assert "O''Reilly" in filters  # single quote doubled, not "O'Reilly'"


def test_view_object_form_includes_reports_override():
    view = CubeView(name="ov", cubes=[CubeViewCubeRef(
        join_path="orders",
        includes=[{"name": "status", "title": "Order status", "description": "As billed"}, "total_revenue"])])
    models, report = convert(CubeProject(cubes=_orders_customers_cubes(), views=[view]))
    composite_of(models["ov"])
    (status,) = [f for f in _dump(models["ov"]).get("fields", []) if f["name"] == "status"]
    assert (status.get("label"), status.get("description")) == ("Order status", "As billed")
    assert "total_revenue" in own_names(models["ov"], "metrics")
    # on the view alone
    assert field_of(models["orders"], "status").label is None
    assert not [i for i in report.issues if i.view == "ov" and i.category == CubeIssueCategory.UNMAPPED_INFRA]


def test_view_calc_measure_reexport_reported():
    cubes = _orders_customers_cubes()
    cubes[0].measures.append(CubeMeasure(name="aov", type="number",
                                         sql="{total_revenue} / {count}"))
    view = CubeView(name="ov", cubes=[CubeViewCubeRef(join_path="orders", includes=["aov"])])
    models, report = convert(CubeProject(cubes=cubes, views=[view]))
    composite_of(models["ov"])
    assert "aov" in own_names(models["ov"], "metrics")
    assert "aov" in exposed(base_of(composite_of(models["ov"])), "metrics", models["orders"])
    assert not [i for i in report.issues if i.view == "ov" and i.category == CubeIssueCategory.COMPLEX_MEASURE]


def test_view_dropped_when_root_cube_not_emitted():
    # orders has no source → not emitted; a view rooted on it can't be built.
    cubes = [
        CubeCube(name="orders"),  # no source
        CubeCube(name="customers", sql_table="public.customers",
                 dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number")]),
    ]
    view = CubeView(name="ov", cubes=[
        CubeViewCubeRef(join_path="orders", includes=["id"])])
    project = CubeProject(cubes=cubes, views=[view])
    models, report = convert(project)
    assert "ov" not in models
    assert any(i.category == CubeIssueCategory.AMBIGUOUS_VIEW_ROOT
               for i in report.issues)


def test_view_facade_declares_the_join_key():
    models, comp = _overview()
    customers = members_of(comp)["customers"]
    assert customers["on"] == {"customer_id": "id"}
    assert customers.get("type", "left") == "left"
    assert customers.get("cardinality") == "many_to_one"
    assert "customer_id" not in own_names(models["orders_overview"], "fields")


# --------------------------------------------------------------------------- #
# › A view imports as a composite dataset
# --------------------------------------------------------------------------- #
async def test_a_view_over_one_cube_is_a_base_composite(backend: str, tmp_path: Path) -> None:
    view = {"name": "paid", "cubes": [{"join_path": "orders", "includes": ["paid_sum", "status"]}]}
    async with imported(backend, tmp_path, project(SHOP_CUBES, view)) as (engine, models, _):
        assert base_of(composite_of(models["paid"]))["dataset"] == "orders"
        response = await engine.execute({"population": "paid", "metrics": ["paid.paid_sum"]})
    assert_rows(response, [(30,)], backend=backend)


async def test_a_join_path_two_cubes_deep_is_two_members(backend: str, tmp_path: Path) -> None:
    view = {"name": "by_region", "cubes": [
        {"join_path": "orders", "includes": ["count"]},
        {"join_path": "orders.customers", "includes": ["name"]},
        {"join_path": "orders.customers.regions", "includes": [{"name": "name", "alias": "region"}]}]}
    async with imported(backend, tmp_path, project(SHOP_CUBES, view)) as (engine, models, _):
        found = members_of(composite_of(models["by_region"]))
        assert found["customers"].get("from", "orders") == "orders"
        assert found["customers"]["on"] == {"customer_id": "id"}
        assert found["regions"]["from"] == "customers"
        assert found["regions"]["on"] == {"region_id": "id"}
        on_view = await engine.execute({"population": "by_region", "dimensions": ["by_region.region"],
                                        "metrics": ["by_region.count"]})
        direct = await engine.execute({"population": "orders", "dimensions": ["regions.name"],
                                       "metrics": ["count(orders.*)"]})
    assert _grouped(on_view) == _grouped(direct) == {"North": 2, "South": 1}


def test_prefix_and_alias_name_the_member_on_the_view() -> None:
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["count"]},
                                    {"join_path": "orders.customers", "prefix": True, "alias": "buyer",
                                     "includes": ["name"]}]}
    models, _ = convert(project(SHOP_CUBES, view))
    composite_of(models["ov"])
    assert "buyer_name" in own_names(models["ov"], "fields")


def test_a_view_with_public_false_imports_hidden() -> None:
    view = {"name": "ov", "public": False, "cubes": [{"join_path": "orders", "includes": ["count"]}]}
    models, _ = convert(project(SHOP_CUBES, view))
    composite_of(models["ov"])
    assert models["ov"].hidden is True


def test_a_view_over_a_cube_that_did_not_import_is_dropped() -> None:
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["count"]},
                                    {"join_path": "orders.ghost", "includes": ["x"]}]}
    models, report = convert(project(SHOP_CUBES, view))
    assert "ov" not in models
    assert any(i.view == "ov" and _names(i, "ghost") for i in report.issues)


# --------------------------------------------------------------------------- #
# › View members are references
# --------------------------------------------------------------------------- #
async def test_a_calculated_measure_is_on_the_view(backend: str, tmp_path: Path) -> None:
    view = {"name": "share", "cubes": [{"join_path": "orders", "includes": ["paid_share"]}]}
    async with imported(backend, tmp_path, project(SHOP_CUBES, view)) as (engine, models, report):
        composite_of(models["share"])
        assert own_names(models["share"], "metrics") == {"paid_share"}
        assert not [i for i in report.issues if i.view == "share"]
        response = await engine.execute({"population": "share", "metrics": ["share.paid_share"]})
    assert_rows(response, [(Approx(value=30 / 35),)], backend=backend)


async def test_an_edit_of_the_cubes_metric_changes_the_view(backend: str, tmp_path: Path) -> None:
    view = {"name": "paid", "cubes": [{"join_path": "orders", "includes": ["paid_sum"]}]}
    async with imported(backend, tmp_path, project(SHOP_CUBES, view)) as (engine, models, _):
        composite_of(models["paid"])
        orders = await engine.storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        parsed = parse_expr(metric(orders, "paid_sum").text)
        assert isinstance(parsed, AggCall), parsed
        assert isinstance(parsed.source, Ref), parsed
        helper = parsed.source.name
        fields = [f.model_copy(update={"filter": "status = 'open'"}) if f.name == helper else f
                  for f in orders.fields]
        await engine.storage.save_dataset(orders.model_copy(update={"fields": fields}))
        response = await engine.execute({"population": "paid", "metrics": ["paid.paid_sum"]})
    assert_rows(response, [(5,)], backend=backend)


# --------------------------------------------------------------------------- #
# › A multi-fact view imports as a shared composite
# --------------------------------------------------------------------------- #
async def test_two_facts_over_common_dimension_cubes(backend: str, tmp_path: Path) -> None:
    async with imported(backend, tmp_path, project(FACT_CUBES, _customer_overview())) as (engine, models, _):
        comp = composite_of(models["customer_overview"])
        assert set(members_of(comp)) == {"orders", "returns"}
        shared_to(comp, "customers")
        shared_to(comp, "dates")
        response = await engine.execute({
            "population": "customer_overview", "dimensions": ["customer_overview.name"],
            "metrics": ["customer_overview.orders_total_amount", "customer_overview.returns_total_refund"]})
    assert_rows(response, [("Ann", 30, 7), ("Bo", 5, 4)], backend=backend, ordered=False)


async def test_a_fact_with_no_path_to_a_dimension_cube_leaves_it_unbound(backend: str, tmp_path: Path) -> None:
    view = _customer_overview({"join_path": "ad_spend", "prefix": True, "includes": ["total_spend"]})
    async with imported(backend, tmp_path, project([*FACT_CUBES, FACT_AD_SPEND], view)) as (engine, models, _):
        comp = composite_of(models["customer_overview"])
        ad_spend = members_of(comp)["ad_spend"]
        assert shared_to(comp, "customers")["name"] not in ad_spend.get("on", {})
        assert shared_to(comp, "dates")["name"] in ad_spend.get("on", {})
        response = await engine.execute({
            "population": "customer_overview", "dimensions": ["customer_overview.name"],
            "metrics": ["customer_overview.ad_spend_total_spend"]})
    spend = _grouped(response)
    assert spend.get(None) == 150, response.data
    assert all(v is None for k, v in spend.items() if k is not None), response.data


# --------------------------------------------------------------------------- #
# › Shared view dimensions import as shared relationships
# --------------------------------------------------------------------------- #
@TIME_GRAINS
async def test_facts_with_dimensions_of_their_own(backend: str, tmp_path: Path) -> None:
    async with imported(backend, tmp_path, project(LEDGER_CUBES, _ledger_view())) as (engine, models, _):
        comp = composite_of(models["ledger"])
        assert shared_named(comp, "date").get("time") is True
        assert "to" not in shared_named(comp, "branch")
        assert not shared_named(comp, "branch").get("time")
        found = members_of(comp)
        assert found["income"]["on"] == {"date": "received_at", "branch": "branch"}
        assert found["expenses"]["on"] == {"date": "spent_at", "branch": "branch"}
        response = await engine.execute({
            "population": "ledger", "dimensions": ["ledger.branch"],
            "time_dimensions": [{"field": "ledger.date", "granularity": "month"}],
            "metrics": ["ledger.income_total", "ledger.expenses_total"]})
    assert_rows(response, [("A", JAN, 100, 40), ("A", FEB, 50, None), ("B", JAN, 30, None), ("B", MAR, None, 20)],
                backend=backend, ordered=False)


@TIME_GRAINS
async def test_one_fact_in_two_roles(backend: str, tmp_path: Path) -> None:
    async with imported(backend, tmp_path, project([TICKETS_CUBE, DATES_CUBE], _support_view())) as (
            engine, models, _):
        comp = composite_of(models["support"])
        shared_named(comp, "date")
        found = members_of(comp)
        assert {found["opened"]["dataset"], found["resolved"]["dataset"]} == {"tickets"}
        assert found["opened"]["on"] == {"date": "opened_at"}
        assert found["resolved"]["on"] == {"date": "resolved_at"}
        response = await engine.execute({
            "population": "support", "time_dimensions": [{"field": "support.date", "granularity": "day"}],
            "metrics": ["support.opened_count", "support.resolved_count"],
            "order": [{"field": "support.date", "direction": "asc"}]})
    assert_rows(response, [(JAN1, 1, 0), (JAN3, 1, 2)], backend=backend)


# --------------------------------------------------------------------------- #
# › View measures, dimensions and default filters import
# --------------------------------------------------------------------------- #
async def test_a_measure_across_facts(backend: str, tmp_path: Path) -> None:
    view = _customer_overview(measures=[{
        "name": "refund_rate", "type": "number",
        "sql": "{CUBE.returns_total_refund} / NULLIF({CUBE.orders_total_amount}, 0)"}])
    async with imported(backend, tmp_path, project(FACT_CUBES, view)) as (engine, models, _):
        composite_of(models["customer_overview"])
        assert "refund_rate" in own_names(models["customer_overview"], "metrics")
        response = await engine.execute({"population": "customer_overview",
                                         "dimensions": ["customer_overview.name"],
                                         "metrics": ["customer_overview.refund_rate"]})
    assert_rows(response, [("Ann", Approx(value=7 / 30)), ("Bo", Approx(value=4 / 5))], backend=backend,
                ordered=False)


async def test_a_view_dimension_is_a_composite_field(backend: str, tmp_path: Path) -> None:
    view = {"name": "labelled", "cubes": [{"join_path": "orders", "includes": ["status", "count"]}],
            "dimensions": [{"name": "loud_status", "type": "string", "sql": "UPPER({CUBE.status})"}]}
    async with imported(backend, tmp_path, project(SHOP_CUBES, view)) as (engine, models, _):
        composite_of(models["labelled"])
        assert "loud_status" in own_names(models["labelled"], "fields")
        response = await engine.execute({"population": "labelled", "dimensions": ["labelled.loud_status"],
                                         "metrics": ["labelled.count"]})
    assert_rows(response, [("OPEN", 1), ("PAID", 2)], backend=backend, ordered=False)


async def test_a_default_filter(backend: str, tmp_path: Path) -> None:
    view = {"name": "paid_orders", "cubes": [{"join_path": "orders", "includes": ["status", "count"]}],
            "default_filters": [{"member": "orders.status", "operator": "equals", "values": ["paid"]}]}
    async with imported(backend, tmp_path, project(SHOP_CUBES, view)) as (engine, models, _):
        composite_of(models["paid_orders"])
        assert _dump(models["paid_orders"]).get("filters")
        response = await engine.execute({"population": "paid_orders", "metrics": ["count(paid_orders.*)"]})
    assert_rows(response, [(2,)], backend=backend)


# --------------------------------------------------------------------------- #
# › View constructs that do not import are reported
# --------------------------------------------------------------------------- #
def test_a_default_filter_with_unless_is_reported() -> None:
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["status", "count"]}],
            "default_filters": [{"member": "orders.status", "operator": "equals", "values": ["paid"],
                                 "unless": ["orders.status"]}]}
    models, report = convert(project(SHOP_CUBES, view))
    composite_of(models["ov"])
    assert not _dump(models["ov"]).get("filters")
    found = view_issues(report, view="ov", kind=category("VIEW_DEFAULT_FILTER_UNLESS"))
    assert len(found) == 1, report.issues
    assert _names(found[0], "orders.status"), report.issues


def test_a_view_access_policy_is_reported() -> None:
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["status", "count"]}],
            "access_policy": [{"group": "*", "row_level": {"filters": [
                {"member": "orders.status", "operator": "equals", "values": ["paid"]}]}}]}
    models, report = convert(project(SHOP_CUBES, view))
    composite_of(models["ov"])
    assert view_issues(report, view="ov", kind=category("VIEW_ACCESS_POLICY")), report.issues


def test_a_multi_stage_view_measure_is_reported() -> None:
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["paid_sum", "count"]}],
            "measures": [{"name": "staged", "type": "number", "multi_stage": True,
                          "sql": "{CUBE.paid_sum} / NULLIF({CUBE.count}, 0)"},
                         {"name": "per_order", "type": "number", "sql": "{CUBE.paid_sum} / NULLIF({CUBE.count}, 0)"}]}
    models, report = convert(project(SHOP_CUBES, view))
    composite_of(models["ov"])
    names = own_names(models["ov"], "metrics")
    assert "per_order" in names
    assert "staged" not in names
    found = view_issues(report, view="ov", kind=category("VIEW_MULTI_STAGE_MEASURE"))
    assert len(found) == 1, report.issues
    assert _names(found[0], "staged"), report.issues


def test_a_time_remap_to_no_time_dimension_drops_the_view() -> None:
    models, report = convert(project(LEDGER_CUBES, _ledger_view(income_date="income.branch")))
    assert "ledger" not in models
    found = view_issues(report, view="ledger", kind=category("VIEW_TIME_REMAP"))
    assert len(found) == 1, report.issues
    assert _names(found[0], "income"), report.issues


# --------------------------------------------------------------------------- #
# Views over joins, inheritance and own definitions
# --------------------------------------------------------------------------- #
def test_a_child_view_inherits_its_parents_own_definitions() -> None:
    parent = {"name": "parent", "cubes": [{"join_path": "orders", "includes": ["status", "total"]}],
              "dimensions": [{"name": "loud_status", "type": "string", "sql": "UPPER({CUBE.status})"}],
              "measures": [{"name": "double_total", "type": "number", "sql": "{CUBE.total} * 2"}]}
    models, _ = convert(project(SHOP_CUBES, parent, {"name": "child", "extends": "parent"}))
    assert "loud_status" in own_names(models["child"], "fields")
    assert "double_total" in own_names(models["child"], "metrics")


def test_a_view_through_an_aliased_join() -> None:
    orders = {**ORDERS_CUBE, "joins": [_join("customers", "{CUBE}.customer_id = {buyer}.id", alias="buyer")]}
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["count"]},
                                    {"join_path": "orders.buyer", "includes": ["name"]}]}
    models, _ = convert(project([orders, CUSTOMERS_CUBE, REGIONS_CUBE], view))
    assert members_of(composite_of(models["ov"]))["buyer"]["dataset"] == "customers"
    assert "name" in own_names(models["ov"], "fields")


def test_two_join_paths_to_one_cube_are_two_members() -> None:
    suppliers = {"name": "suppliers", "sql_table": "suppliers", "dimensions": [ID],
                 "joins": [_join("regions", "{CUBE}.region_id = {regions}.id")]}
    orders = {**ORDERS_CUBE, "joins": [TO_CUSTOMERS, _join("suppliers", "{CUBE}.supplier_id = {suppliers}.id")]}
    view = {"name": "ov", "cubes": [
        {"join_path": "orders", "includes": ["count"]},
        {"join_path": "orders.customers.regions", "includes": [{"name": "name", "alias": "customer_region"}]},
        {"join_path": "orders.suppliers.regions", "includes": [{"name": "name", "alias": "supplier_region"}]}]}
    models, _ = convert(project([orders, CUSTOMERS_CUBE, REGIONS_CUBE, suppliers], view))
    regions = {m.get("from") for m in members_of(composite_of(models["ov"])).values() if m["dataset"] == "regions"}
    assert regions == {"customers", "suppliers"}


def test_an_explicit_alias_taken_by_another_path_gets_its_own_member() -> None:
    suppliers = {"name": "suppliers", "sql_table": "suppliers", "dimensions": [ID],
                 "joins": [_join("regions", "{CUBE}.region_id = {regions}.id")]}
    orders = {**ORDERS_CUBE, "joins": [TO_CUSTOMERS, _join("suppliers", "{CUBE}.supplier_id = {suppliers}.id")]}
    view = {"name": "ov", "cubes": [
        {"join_path": "orders", "includes": ["count"]},
        {"join_path": "orders.customers.regions", "includes": [{"name": "name", "alias": "customer_region"}]},
        {"join_path": "orders.suppliers.regions", "alias": "regions",
         "includes": [{"name": "name", "alias": "supplier_region"}]}]}
    models, _ = convert(project([orders, CUSTOMERS_CUBE, REGIONS_CUBE, suppliers], view))
    regions = {m.get("from") for m in members_of(composite_of(models["ov"])).values() if m["dataset"] == "regions"}
    assert regions == {"customers", "suppliers"}


def test_an_inverse_to_many_join_keeps_a_facts_measures() -> None:
    customers = {**FACT_CUSTOMERS, "joins": [
        {"name": "orders", "relationship": "one_to_many", "sql": "{CUBE}.id = {orders}.customer_id"}]}
    models, _ = convert(project([FACT_ORDERS, FACT_RETURNS, customers, DATES_CUBE], _customer_overview()))
    assert "orders_total_amount" in own_names(models["customer_overview"], "metrics")


def test_a_view_measure_reads_one_declared_after_it() -> None:
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["total"]}],
            "measures": [{"name": "half", "type": "number", "sql": "{CUBE.double_total} / 2"},
                         {"name": "double_total", "type": "number", "sql": "{CUBE.total} * 2"}]}
    models, report = convert(project(SHOP_CUBES, view))
    assert {"half", "double_total"} <= own_names(models["ov"], "metrics")
    assert not view_issues(report, view="ov", kind=CubeIssueCategory.COMPLEX_SQL)


def test_a_view_dimension_reads_one_declared_after_it() -> None:
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["status", "count"]}],
            "dimensions": [{"name": "loud_copy", "type": "string", "sql": "{CUBE.loud_status}"},
                           {"name": "loud_status", "type": "string", "sql": "UPPER({CUBE.status})"}]}
    models, report = convert(project(SHOP_CUBES, view))
    assert {"loud_copy", "loud_status"} <= own_names(models["ov"], "fields")
    assert not view_issues(report, view="ov", kind=CubeIssueCategory.COMPLEX_SQL)


@pytest.mark.parametrize("extended", [False, True], ids=["repeated", "extended"])
def test_a_repeated_shared_view_member_keeps_its_bindings(extended: bool) -> None:
    repeat = {"join_path": "income", "includes": ["branch"]}
    if extended:
        views = [_ledger_view(), {"name": "ledger2", "extends": "ledger", "cubes": [repeat]}]
    else:
        views = [{**_ledger_view(), "name": "ledger2"}]
        views[0]["cubes"].append(repeat)
    models, _ = convert(project(LEDGER_CUBES, *views))
    income = members_of(composite_of(models["ledger2"]))["income"]
    assert income["on"] == {"date": "received_at", "branch": "branch"}
    assert "total" in income["metrics"]
    assert "branch" in income["fields"]


def test_a_repeated_shared_view_member_bound_two_ways_drops_the_view() -> None:
    view = _ledger_view()
    view["cubes"].append({"join_path": "income", "includes": ["branch"],
                          "dimension_remap": {"branch": "income.id"}})
    models, report = convert(project(LEDGER_CUBES, view))
    assert "ledger" not in models
    [found] = view_issues(report, view="ledger", kind=CubeIssueCategory.DISCONNECTED_VIEW)
    assert all(f"'{part}'" in found.message for part in ("income", "branch", "id")), report.issues


def test_a_view_dimension_reads_a_shared_dimension() -> None:
    view = _ledger_view()
    view["dimensions"] = [*view["dimensions"], {"name": "loud_branch", "type": "string",
                                                "sql": "UPPER({CUBE.branch})"}]
    models, _ = convert(project(LEDGER_CUBES, view))
    assert "loud_branch" in own_names(models["ledger"], "fields")


async def test_a_default_filter_on_a_view_dimension(backend: str, tmp_path: Path) -> None:
    view = {"name": "labelled", "cubes": [{"join_path": "orders", "includes": ["status", "count"]}],
            "dimensions": [{"name": "loud_status", "type": "string", "sql": "UPPER({CUBE.status})"}],
            "default_filters": [{"member": "labelled.loud_status", "operator": "equals", "values": ["PAID"]}]}
    async with imported(backend, tmp_path, project(SHOP_CUBES, view)) as (engine, _, _):
        response = await engine.execute({"population": "labelled", "metrics": ["count(labelled.*)"]})
    assert_rows(response, [(2,)], backend=backend)


def test_a_default_filter_on_no_name_of_the_view_is_a_warning() -> None:
    view = {"name": "ov", "cubes": [{"join_path": "orders", "includes": ["count"]}],
            "default_filters": [{"member": "ov.ghost", "operator": "equals", "values": ["x"]}]}
    _, report = convert(project(SHOP_CUBES, view))
    [found] = view_issues(report, view="ov", kind=CubeIssueCategory.DISCONNECTED_VIEW)
    assert found.severity == "warning"
