"""Tests for Cube views → SLayer facade datasets (slayer/cube/converter.py).

Facade metrics reference the underlying
field (not the Cube measure name); facade source mirrors the root cube's mode.
"""

from slayer.cube.models import (
    CubeCube,
    CubeDimension,
    CubeJoin,
    CubeMeasure,
    CubeProject,
    CubeView,
    CubeViewCubeRef,
)
from slayer.cube.report import CubeIssueCategory
from slayer.core.syntax import AggCall, DottedRef, Ref, parse_expr
from tests._cube_helpers import field_of, convert, metric, meta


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


def test_view_facade_model_basic_shape():
    project = CubeProject(cubes=_orders_customers_cubes(), views=[_view()])
    models, _ = convert(project)
    view = models["orders_overview"]
    assert view.source_table() == "public.orders"        # rooted on orders
    assert meta(view)["cube_kind"] == "view"
    # relationship to customers present on the facade
    assert any(j.to == "customers" for j in view.relationships)


def test_view_root_dimension_is_local_derived_column():
    project = CubeProject(cubes=_orders_customers_cubes(), views=[_view()])
    models, _ = convert(project)
    view = models["orders_overview"]
    assert view.get_field("status") is not None


def test_view_prefixed_joined_dimension_references_joined_column():
    project = CubeProject(cubes=_orders_customers_cubes(), views=[_view()])
    models, _ = convert(project)
    view = models["orders_overview"]
    # prefix: true → "<cube>_<member>" (Cube prepends the cube name verbatim).
    col = field_of(view, "customers_name")
    assert col.expression == "customers.name"
    assert col.sql is None


def test_view_root_measure_carries_underlying_column():
    """A root-cube measure re-export needs the underlying field on
    the facade, referenced by `<agg>(<col>)` (NOT the measure name)."""
    project = CubeProject(cubes=_orders_customers_cubes(), views=[_view()])
    models, _ = convert(project)
    view = models["orders_overview"]
    m = metric(view, "total_revenue")
    parsed = parse_expr(m.text)
    assert isinstance(parsed, AggCall), m.expression
    source = parsed.source
    assert isinstance(source, (Ref, DottedRef)), m.expression
    col_ref = ".".join(source.parts) if isinstance(source, DottedRef) else source.name
    assert view.get_field(col_ref) is not None  # underlying field copied onto facade
    assert m.text.startswith("sum(")


def test_view_joined_measure_is_cross_model_underlying_column_ref():
    """Joined-cube measure → `<agg>(customers.<underlying_col>)`
    (the underlying field `ltv`, never the measure name `lifetime_value`)."""
    project = CubeProject(cubes=_orders_customers_cubes(), views=[_view()])
    models, _ = convert(project)
    view = models["orders_overview"]
    m = metric(view, "customers_lifetime_value")  # prefix: "<cube>_<member>"
    assert m.expression == "sum(customers.ltv)"


def test_view_count_measure_maps_to_star_count():
    project = CubeProject(cubes=_orders_customers_cubes(), views=[_view()])
    models, _ = convert(project)
    assert metric(models["orders_overview"], "count").expression == "count(*)"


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
    formulas = {m.name: m.expression for m in models["orders_overview"].metrics}
    assert formulas == {
        "rev_30d": "sum(amount, window='30d')",
        "count_7d": "count(*, window='7d')",
        "customers_ltv_30d": "sum(customers.ltv, window='30d')",
    }


def test_view_default_filters_become_model_filters():
    view = _view()
    view.default_filters = [{"member": "orders.status", "operator": "equals",
                             "values": ["completed"]}]
    project = CubeProject(cubes=_orders_customers_cubes(), views=[view])
    models, _ = convert(project)
    filters = " ".join(models["orders_overview"].filters)
    assert "completed" in filters


def test_view_on_sql_backed_root_mirrors_sql_source():
    """Codex #3: facade mirrors the root cube's source mode, not always sql_table."""
    project = CubeProject(cubes=_orders_customers_cubes(orders_sql_mode=True),
                          views=[_view()])
    models, _ = convert(project)
    view = models["orders_overview"]
    assert view.source_table() is None
    assert view.source_query() == "SELECT * FROM public.orders"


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
    project = CubeProject(cubes=_orders_customers_cubes(), views=[view])
    models, _ = convert(project)
    assert models["ov"].get_field("status") is None
    assert models["ov"].get_metric("total_revenue") is not None


def test_view_includes_star_takes_all_members():
    view = CubeView(name="ov", cubes=[
        CubeViewCubeRef(join_path="orders", includes="*"),
    ])
    project = CubeProject(cubes=_orders_customers_cubes(), views=[view])
    models, _ = convert(project)
    ov = models["ov"]
    assert ov.get_field("status") is not None
    assert ov.get_metric("total_revenue") is not None
    assert ov.get_metric("count") is not None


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
    cubes.append(CubeCube(name="weather", sql_table="public.weather",
                          dimensions=[CubeDimension(name="temp", sql="{CUBE}.temp",
                                                    type="number")]))
    view = CubeView(name="ov", cubes=[
        CubeViewCubeRef(join_path="orders", includes=["status"]),
        CubeViewCubeRef(join_path="weather", includes=["temp"]),  # not joined to orders
    ])
    project = CubeProject(cubes=cubes, views=[view])
    _models, report = convert(project)
    assert any(i.category == CubeIssueCategory.DISCONNECTED_VIEW for i in report.issues)


def test_view_fanout_risk_reported():
    cubes = [
        CubeCube(name="orders", sql_table="public.orders",
                 joins=[CubeJoin(name="line_items", relationship="one_to_many",
                                 sql="{CUBE}.id = {line_items.order_id}")],
                 measures=[CubeMeasure(name="total_revenue", type="sum", sql="{CUBE}.amount")],
                 dimensions=[CubeDimension(name="id", sql="{CUBE}.id", type="number",
                                           primary_key=True)]),
        CubeCube(name="line_items", sql_table="public.line_items",
                 dimensions=[CubeDimension(name="order_id", sql="{CUBE}.order_id",
                                           type="number"),
                             CubeDimension(name="sku", sql="{CUBE}.sku", type="string")]),
    ]
    view = CubeView(name="ov", cubes=[
        CubeViewCubeRef(join_path="orders", includes=["total_revenue"]),
        CubeViewCubeRef(join_path="orders.line_items", includes=["sku"]),
    ])
    project = CubeProject(cubes=cubes, views=[view])
    _models, report = convert(project)
    assert any(i.category == CubeIssueCategory.VIEW_FANOUT_RISK for i in report.issues)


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
    project = CubeProject(cubes=cubes, views=[view])
    models, _ = convert(project)
    assert models["ov"].get_field("internal_flag") is None
    assert models["ov"].get_field("status") is not None


def test_view_default_filter_escapes_single_quotes():
    view = _view()
    view.default_filters = [{"member": "orders.status", "operator": "equals",
                             "values": ["O'Reilly"]}]
    project = CubeProject(cubes=_orders_customers_cubes(), views=[view])
    models, _ = convert(project)
    filters = " ".join(models["orders_overview"].filters)
    assert "O''Reilly" in filters  # single quote doubled, not "O'Reilly'"


def test_view_object_form_includes_reports_override():
    view = CubeView(name="ov", cubes=[CubeViewCubeRef(
        join_path="orders",
        includes=[{"name": "status", "format": "upper"}, "total_revenue"])])
    project = CubeProject(cubes=_orders_customers_cubes(), views=[view])
    models, report = convert(project)
    assert models["ov"].get_field("status") is not None       # name still extracted
    assert models["ov"].get_metric("total_revenue") is not None
    assert any(i.category == CubeIssueCategory.UNMAPPED_INFRA for i in report.issues)


def test_view_calc_measure_reexport_reported():
    cubes = _orders_customers_cubes()
    cubes[0].measures.append(CubeMeasure(name="aov", type="number",
                                         sql="{total_revenue} / {count}"))
    view = CubeView(name="ov", cubes=[CubeViewCubeRef(join_path="orders", includes=["aov"])])
    project = CubeProject(cubes=cubes, views=[view])
    models, report = convert(project)
    # A calculated measure can't be re-exported as a facade cross-dataset metric
    # in Stage 1 → reported, not silently skipped.
    assert models["ov"].get_metric("aov") is None
    assert any(i.category == CubeIssueCategory.COMPLEX_MEASURE for i in report.issues)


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
    project = CubeProject(cubes=_orders_customers_cubes(), views=[_view()])
    models, _ = convert(project)
    view = models["orders_overview"]
    (join,) = [j for j in view.relationships if j.to == "customers"]
    assert join.column_pairs == [("customer_id", "id")]
    col = field_of(view, "customer_id")
    assert col is not None
    assert col.is_base
    assert col.hidden is True
