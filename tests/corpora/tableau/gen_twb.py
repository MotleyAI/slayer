"""Write the Tableau .twb workbooks and the .tds data source (live Postgres connection) the capture publishes.

usage: gen_twb.py <pg_port> <out_dir> [<source_build>]
"""

import sys
from pathlib import Path
from xml.sax.saxutils import quoteattr

PORT = sys.argv[1]
OUT = Path(sys.argv[2])
OUT.mkdir(parents=True, exist_ok=True)
SOURCE_BUILD = sys.argv[3] if len(sys.argv) > 3 else "2023.1.20 (20231.24.1212.0335)"

CONN = "postgres.slayerconn0001"


def named_connection() -> str:
    return f"""
        <named-connections>
          <named-connection caption='127.0.0.1' name='{CONN}'>
            <connection authentication='username-password' class='postgres' dbname='jaffle_shop' odbc-native-protocol='' one-time-sql='' port='{PORT}' server='127.0.0.1' sslmode='' username='probe' />
          </named-connection>
        </named-connections>"""


def table_rel(name: str) -> str:
    return f"<relation connection='{CONN}' name='{name}' table='[jaffle_shop].[{name}]' type='table' />"


def calc_col(name: str, caption: str, datatype: str, role: str, typ: str, formula: str) -> str:
    return (
        f"<column caption={quoteattr(caption)} datatype='{datatype}' name='[{name}]' role='{role}' type='{typ}'>"
        f"<calculation class='tableau' formula={quoteattr(formula)} /></column>"
    )


def datasource(ds: str, caption: str, relation: str, cols_map: str = "", calcs: list[str] | None = None,
               object_graph: str = "") -> str:
    calc_xml = "\n      ".join(calcs or [])
    return f"""
    <datasource caption='{caption}' inline='true' name='{ds}' version='18.1'>
      <connection class='federated'>{named_connection()}
        {relation}
        {cols_map}
      </connection>
      <aliases enabled='yes' />
      {calc_xml}
      <layout dim-ordering='alphabetic' measure-ordering='alphabetic' show-structure='true' />
      {object_graph}
    </datasource>"""


def worksheet(name: str, ds: str, deps: str, rows: str, cols: str, filters: str = "", slices: str = "",
              mark: str = "Automatic", encodings: str = "") -> str:
    slices_xml = f"<slices>{slices}</slices>" if slices else ""
    return f"""
    <worksheet name='{name}'>
      <table>
        <view>
          <datasources>
            <datasource name='{ds}' />
          </datasources>
          <datasource-dependencies datasource='{ds}'>
            {deps}
          </datasource-dependencies>
          {filters}
          {slices_xml}
          <aggregation value='true' />
        </view>
        <style />
        <panes>
          <pane selection-relaxation-option='selection-relaxation-allow'>
            <view>
              <breakdown value='auto' />
            </view>
            <mark class='{mark}' />
            {encodings}
          </pane>
        </panes>
        <rows>{rows}</rows>
        <cols>{cols}</cols>
      </table>
      <simple-id uuid='{{00000000-0000-0000-0000-{abs(hash(name)) % 10**12:012d}}}' />
    </worksheet>"""


def workbook(datasources: str, worksheets: list[tuple[str, str]]) -> str:
    ws_xml = "".join(x for _, x in worksheets)
    win_xml = "".join(
        f"\n    <window class='worksheet' name='{n}'><cards><edge name='left'><strip size='160'><card type='pages' /><card type='filters' /><card type='marks' /></strip></edge><edge name='top'><strip size='2147483647'><card type='columns' /></strip><strip size='2147483647'><card type='rows' /></strip></edge></cards></window>"
        for n, _ in worksheets
    )
    return f"""<?xml version='1.0' encoding='utf-8' ?>

<!-- build 20231.24.1212.0335                               -->
<workbook source-build='{SOURCE_BUILD}' source-platform='win' version='18.1' xmlns:user='http://www.tableausoftware.com/xml/user'>
  <document-format-change-manifest>
    <_.fcp.ObjectModelEncapsulateLegacy.true...ObjectModelEncapsulateLegacy />
    <_.fcp.ObjectModelTableType.true...ObjectModelTableType />
    <_.fcp.SchemaViewerObjectModel.true...SchemaViewerObjectModel />
  </document-format-change-manifest>
  <preferences>
    <preference name='ui.encoding.shelf.height' value='24' />
    <preference name='ui.shelf.height' value='26' />
  </preferences>
  <datasources>{datasources}
  </datasources>
  <worksheets>{ws_xml}
  </worksheets>
  <windows source-height='30'>{win_xml}
  </windows>
</workbook>
"""


def dep_col(name: str, datatype: str, role: str, typ: str) -> str:
    return f"<column datatype='{datatype}' name='[{name}]' role='{role}' type='{typ}' />"


def inst(col: str, derivation: str, prefix: str, suffix: str) -> str:
    return f"<column-instance column='[{col}]' derivation='{derivation}' name='[{prefix}:{col}:{suffix}]' pivot='key' type='{ {'nk': 'nominal', 'ok': 'ordinal', 'qk': 'quantitative'}[suffix] }' />"


def ref(ds: str, col: str, prefix: str, suffix: str) -> str:
    return f"[{ds}].[{prefix}:{col}:{suffix}]"


def write(name: str, xml: str) -> None:
    (OUT / f"{name}.twb").write_text(xml)


# ---------- orders column declarations ----------
ORDERS = {
    "id": ("string", "dimension", "nominal"),
    "customer_id": ("string", "dimension", "nominal"),
    "ordered_at": ("date", "dimension", "ordinal"),
    "store_id": ("string", "dimension", "nominal"),
    "subtotal": ("real", "measure", "quantitative"),
    "tax_paid": ("real", "measure", "quantitative"),
    "order_total": ("real", "measure", "quantitative"),
    "status": ("string", "dimension", "nominal"),
    "total_revenue": ("real", "measure", "quantitative"),
    "order_count": ("integer", "measure", "quantitative"),
}


def odep(*names: str) -> str:
    return "\n            ".join(dep_col(n, *ORDERS[n]) for n in names)


# 1. bar: dimension + SUM
ds = "federated.wb01orders"
sheets = [
    ("bar_status_sum_total", worksheet(
        "bar_status_sum_total", ds,
        odep("status", "order_total") + inst("status", "None", "none", "nk") + inst("order_total", "Sum", "sum", "qk"),
        ref(ds, "status", "none", "nk"), ref(ds, "order_total", "sum", "qk"), mark="Bar")),
    ("bar_store_sum_subtotal", worksheet(
        "bar_store_sum_subtotal", ds,
        odep("store_id", "subtotal") + inst("store_id", "None", "none", "nk") + inst("subtotal", "Sum", "sum", "qk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "subtotal", "sum", "qk"), mark="Bar")),
]
write("wb01_bar", workbook(datasource(ds, "orders", table_rel("orders")), sheets))

# 2. date parts / truncation
ds = "federated.wb02orders"
sheets = []
for deriv, prefix, suffix in [
    ("Year", "yr", "ok"), ("Quarter", "qr", "ok"), ("Month", "mn", "ok"), ("Week", "wk", "ok"), ("Day", "dy", "ok"),
    ("Weekday", "wd", "ok"),
    ("Year-Trunc", "tyr", "ok"), ("Quarter-Trunc", "tqr", "ok"), ("Month-Trunc", "tmn", "qk"), ("Week-Trunc", "twk", "qk"),
    ("Day-Trunc", "tdy", "qk"),
]:
    nm = f"date_{prefix}_{suffix}"
    sheets.append((nm, worksheet(
        nm, ds,
        odep("ordered_at", "order_total") + inst("ordered_at", deriv, prefix, suffix) + inst("order_total", "Sum", "sum", "qk"),
        ref(ds, "order_total", "sum", "qk"), ref(ds, "ordered_at", prefix, suffix),
        mark="Line" if suffix == "qk" else "Automatic")))
# year / month nested hierarchy
sheets.append(("date_yr_mn_nested", worksheet(
    "date_yr_mn_nested", ds,
    odep("ordered_at", "order_total") + inst("ordered_at", "Year", "yr", "ok") + inst("ordered_at", "Month", "mn", "ok")
    + inst("order_total", "Sum", "sum", "qk"),
    ref(ds, "order_total", "sum", "qk"),
    f"({ref(ds, 'ordered_at', 'yr', 'ok')} / {ref(ds, 'ordered_at', 'mn', 'ok')})")))
write("wb02_dates", workbook(datasource(ds, "orders", table_rel("orders")), sheets))

# 3. filters
ds = "federated.wb03orders"
cat_filter = f"""<filter class='categorical' column='{ref(ds, "status", "none", "nk")}'>
            <groupfilter function='union' user:ui-domain='database' user:ui-enumeration='inclusive' user:ui-marker='enumerate'>
              <groupfilter function='member' level='[none:status:nk]' member='&quot;completed&quot;' />
              <groupfilter function='member' level='[none:status:nk]' member='&quot;refunded&quot;' />
            </groupfilter>
          </filter>"""
range_filter = f"""<filter class='quantitative' column='{ref(ds, "order_total", "none", "qk")}' included-values='in-range'>
            <min>10</min>
            <max>50</max>
          </filter>"""
reldate_filter = f"""<filter class='relative-date' column='{ref(ds, "ordered_at", "none", "qk")}' first-period='-5' include-future='true' include-null='false' last-period='0' period-type='month' />"""
agg_range_filter = f"""<filter class='quantitative' column='{ref(ds, "order_total", "sum", "qk")}' included-values='in-range'>
            <min>100000</min>
          </filter>"""
exclude_filter = f"""<filter class='categorical' column='{ref(ds, "status", "none", "nk")}'>
            <groupfilter function='except' user:ui-domain='database' user:ui-enumeration='exclusive' user:ui-marker='enumerate'>
              <groupfilter function='level-members' level='[none:status:nk]' />
              <groupfilter function='member' level='[none:status:nk]' member='&quot;cancelled&quot;' />
            </groupfilter>
          </filter>"""
base_deps = odep("status", "order_total", "ordered_at", "store_id") + inst("store_id", "None", "none", "nk") + inst("order_total", "Sum", "sum", "qk")
sheets = [
    ("filter_categorical", worksheet(
        "filter_categorical", ds, base_deps + inst("status", "None", "none", "nk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
        filters=cat_filter, slices=f"<column>{ref(ds, 'status', 'none', 'nk')}</column>")),
    ("filter_exclude", worksheet(
        "filter_exclude", ds, base_deps + inst("status", "None", "none", "nk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
        filters=exclude_filter, slices=f"<column>{ref(ds, 'status', 'none', 'nk')}</column>")),
    ("filter_range", worksheet(
        "filter_range", ds, base_deps + inst("order_total", "None", "none", "qk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
        filters=range_filter, slices=f"<column>{ref(ds, 'order_total', 'none', 'qk')}</column>")),
    ("filter_relative_date", worksheet(
        "filter_relative_date", ds, base_deps + inst("ordered_at", "None", "none", "qk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
        filters=reldate_filter, slices=f"<column>{ref(ds, 'ordered_at', 'none', 'qk')}</column>")),
    ("filter_agg_range", worksheet(
        "filter_agg_range", ds, base_deps,
        ref(ds, "store_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
        filters=agg_range_filter)),
    ("filter_combined", worksheet(
        "filter_combined", ds,
        base_deps + inst("status", "None", "none", "nk") + inst("order_total", "None", "none", "qk") + inst("ordered_at", "None", "none", "qk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
        filters=cat_filter + range_filter + reldate_filter,
        slices=f"<column>{ref(ds, 'status', 'none', 'nk')}</column><column>{ref(ds, 'order_total', 'none', 'qk')}</column><column>{ref(ds, 'ordered_at', 'none', 'qk')}</column>")),
]
write("wb03_filters", workbook(datasource(ds, "orders", table_rel("orders")), sheets))

# 4. top N
ds = "federated.wb04orders"
topn = f"""<filter class='categorical' column='{ref(ds, "customer_id", "none", "nk")}'>
            <groupfilter count='5' end='top' function='end' units='records' user:ui-marker='end' user:ui-top-by-field='true'>
              <groupfilter direction='DESC' expression='SUM([order_total])' function='order' user:ui-marker='order'>
                <groupfilter function='level-members' level='[none:customer_id:nk]' user:ui-enumeration='all' user:ui-marker='enumerate' />
              </groupfilter>
            </groupfilter>
          </filter>"""
sheets = [("top5_customers", worksheet(
    "top5_customers", ds,
    odep("customer_id", "order_total") + inst("customer_id", "None", "none", "nk") + inst("order_total", "Sum", "sum", "qk"),
    ref(ds, "customer_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
    filters=topn, slices=f"<column>{ref(ds, 'customer_id', 'none', 'nk')}</column>", mark="Bar"))]
# top N used as a filter on a different dimension
topn_store = topn.replace("customer_id", "customer_id")
sheets.append(("top5_customers_by_store", worksheet(
    "top5_customers_by_store", ds,
    odep("customer_id", "order_total", "store_id") + inst("customer_id", "None", "none", "nk") + inst("store_id", "None", "none", "nk")
    + inst("order_total", "Sum", "sum", "qk"),
    ref(ds, "store_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
    filters=topn_store, slices=f"<column>{ref(ds, 'customer_id', 'none', 'nk')}</column>", mark="Bar")))
write("wb04_topn", workbook(datasource(ds, "orders", table_rel("orders")), sheets))

# 5. calculated fields
ds = "federated.wb05orders"
calcs_spec = [
    ("Calculation_if", "size_bucket", "string", "dimension", "nominal",
     'IF [order_total] > 20 THEN "big" ELSEIF [order_total] > 10 THEN "medium" ELSE "small" END'),
    ("Calculation_case", "status_code", "string", "dimension", "nominal",
     'CASE [status] WHEN "completed" THEN "C" WHEN "refunded" THEN "R" ELSE "X" END'),
    ("Calculation_left", "store_prefix", "string", "dimension", "nominal", "LEFT([store_id], 4)"),
    ("Calculation_contains", "is_complete", "boolean", "dimension", "nominal", 'CONTAINS([status], "comp")'),
    ("Calculation_datediff", "days_since", "integer", "measure", "quantitative", "DATEDIFF('day', [ordered_at], TODAY())"),
    ("Calculation_dateadd", "ship_date", "date", "dimension", "ordinal", "DATEADD('day', 7, [ordered_at])"),
    ("Calculation_zn", "zn_tax", "real", "measure", "quantitative", "ZN([tax_paid])"),
    ("Calculation_ifnull", "ifnull_status", "string", "dimension", "nominal", 'IFNULL([status], "unknown")'),
    ("Calculation_int", "int_total", "integer", "measure", "quantitative", "INT([order_total])"),
    ("Calculation_str", "str_total", "string", "dimension", "nominal", "STR(ROUND([order_total], 0))"),
    ("Calculation_float", "float_sub", "real", "measure", "quantitative", "FLOAT([subtotal]) / 2"),
    ("Calculation_date", "date_cast", "date", "dimension", "ordinal", "DATE([ordered_at])"),
    ("Calculation_ratio", "tax_ratio", "real", "measure", "quantitative", "SUM([tax_paid]) / SUM([subtotal])"),
]
calcs = [calc_col(n, c, dt, r, t, f) for n, c, dt, r, t, f in calcs_spec]
base = odep("order_total", "status", "store_id", "ordered_at", "tax_paid", "subtotal")
sheets = []
for n, c, dt, r, t, f in calcs_spec:
    calc_dep = f"<column caption={quoteattr(c)} datatype='{dt}' name='[{n}]' role='{r}' type='{t}'><calculation class='tableau' formula={quoteattr(f)} /></column>"
    if r == "dimension":
        suffix = "nk" if t == "nominal" else "ok"
        deps = base + calc_dep + inst(n, "None", "none", suffix) + inst("order_total", "Sum", "sum", "qk")
        rows, cols = ref(ds, n, "none", suffix), ref(ds, "order_total", "sum", "qk")
    elif n == "Calculation_ratio":
        deps = base + calc_dep + inst(n, "User", "usr", "qk") + inst("store_id", "None", "none", "nk")
        rows, cols = ref(ds, "store_id", "none", "nk"), ref(ds, n, "usr", "qk")
    else:
        deps = base + calc_dep + inst(n, "Sum", "sum", "qk") + inst("store_id", "None", "none", "nk")
        rows, cols = ref(ds, "store_id", "none", "nk"), ref(ds, n, "sum", "qk")
    sheets.append((f"calc_{c}", worksheet(f"calc_{c}", ds, deps, rows, cols)))
write("wb05_calcs", workbook(datasource(ds, "orders", table_rel("orders"), calcs=calcs), sheets))

# 6. aggregations
ds = "federated.wb06orders"
sheets = []
for deriv, prefix, col, suffix in [
    ("CountD", "ctd", "customer_id", "qk"), ("Avg", "avg", "order_total", "qk"), ("Min", "min", "order_total", "qk"),
    ("Max", "max", "order_total", "qk"), ("Median", "med", "order_total", "qk"), ("Count", "cnt", "id", "qk"),
    ("Stdev", "stv", "order_total", "qk"), ("Var", "var", "order_total", "qk"),
]:
    nm = f"agg_{prefix}_{col}"
    sheets.append((nm, worksheet(
        nm, ds, odep("store_id", col) + inst("store_id", "None", "none", "nk") + inst(col, deriv, prefix, suffix),
        ref(ds, "store_id", "none", "nk"), ref(ds, col, prefix, suffix), mark="Bar")))
# several aggregates side by side on one shelf
sheets.append(("agg_multi", worksheet(
    "agg_multi", ds,
    odep("store_id", "order_total", "customer_id") + inst("store_id", "None", "none", "nk")
    + inst("order_total", "Avg", "avg", "qk") + inst("order_total", "Min", "min", "qk") + inst("order_total", "Max", "max", "qk")
    + inst("customer_id", "CountD", "ctd", "qk"),
    ref(ds, "store_id", "none", "nk"),
    f"({ref(ds, 'order_total', 'avg', 'qk')} + {ref(ds, 'order_total', 'min', 'qk')} + {ref(ds, 'order_total', 'max', 'qk')} + {ref(ds, 'customer_id', 'ctd', 'qk')})")))
write("wb06_aggs", workbook(datasource(ds, "orders", table_rel("orders")), sheets))

# 7. dataset-metric (measure) columns
ds = "federated.wb07orders"
sheets = [
    ("measure_sum_total_revenue", worksheet(
        "measure_sum_total_revenue", ds,
        odep("store_id", "total_revenue") + inst("store_id", "None", "none", "nk") + inst("total_revenue", "Sum", "sum", "qk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "total_revenue", "sum", "qk"), mark="Bar")),
    ("measure_sum_order_count_by_month", worksheet(
        "measure_sum_order_count_by_month", ds,
        odep("ordered_at", "order_count") + inst("ordered_at", "Month-Trunc", "tmn", "qk") + inst("order_count", "Sum", "sum", "qk"),
        ref(ds, "order_count", "sum", "qk"), ref(ds, "ordered_at", "tmn", "qk"), mark="Line")),
    ("measure_total_only", worksheet(
        "measure_total_only", ds,
        odep("total_revenue") + inst("total_revenue", "Sum", "sum", "qk"),
        "", ref(ds, "total_revenue", "sum", "qk"), mark="Bar")),
]
write("wb07_measure", workbook(datasource(ds, "orders", table_rel("orders")), sheets))

# 8a. physical join orders ⋈ customers
ds = "federated.wb08join"
join_rel = f"""<relation join='inner' type='join'>
          <clause type='join'>
            <expression op='='>
              <expression op='[orders].[customer_id]' />
              <expression op='[customers].[id]' />
            </expression>
          </clause>
          {table_rel("orders")}
          {table_rel("customers")}
        </relation>"""
cols_map = """<cols>
          <map key='[customer_id]' value='[orders].[customer_id]' />
          <map key='[id (customers)]' value='[customers].[id]' />
          <map key='[id]' value='[orders].[id]' />
          <map key='[loyalty_tier]' value='[customers].[loyalty_tier]' />
          <map key='[name]' value='[customers].[name]' />
          <map key='[order_total]' value='[orders].[order_total]' />
          <map key='[ordered_at]' value='[orders].[ordered_at]' />
          <map key='[status]' value='[orders].[status]' />
          <map key='[store_id]' value='[orders].[store_id]' />
          <map key='[subtotal]' value='[orders].[subtotal]' />
          <map key='[tax_paid]' value='[orders].[tax_paid]' />
        </cols>"""
sheets = [("join_tier_sum", worksheet(
    "join_tier_sum", ds,
    dep_col("loyalty_tier", "string", "dimension", "nominal") + dep_col("order_total", "real", "measure", "quantitative")
    + inst("loyalty_tier", "None", "none", "nk") + inst("order_total", "Sum", "sum", "qk"),
    ref(ds, "loyalty_tier", "none", "nk"), ref(ds, "order_total", "sum", "qk"), mark="Bar")),
    ("join_name_countd", worksheet(
        "join_name_countd", ds,
        dep_col("loyalty_tier", "string", "dimension", "nominal") + dep_col("id", "string", "dimension", "nominal")
        + inst("loyalty_tier", "None", "none", "nk") + inst("id", "CountD", "ctd", "qk"),
        ref(ds, "loyalty_tier", "none", "nk"), ref(ds, "id", "ctd", "qk"), mark="Bar"))]
write("wb08_join", workbook(datasource(ds, "orders+customers", join_rel, cols_map=cols_map), sheets))

# 8b. logical relationship (object model) orders — customers
ds = "federated.wb09rel"
coll_rel = f"""<relation type='collection'>
          {table_rel("orders")}
          {table_rel("customers")}
        </relation>"""
obj_graph = f"""<_.fcp.ObjectModelEncapsulateLegacy.true...object-graph>
        <objects>
          <object caption='orders' id='orders_0A1B2C3D4E5F'>
            <properties context=''>
              {table_rel("orders")}
            </properties>
          </object>
          <object caption='customers' id='customers_6A7B8C9D0E1F'>
            <properties context=''>
              {table_rel("customers")}
            </properties>
          </object>
        </objects>
        <relationships>
          <relationship>
            <expression op='='>
              <expression op='[customer_id]' />
              <expression op='[id (customers)]' />
            </expression>
            <first-end-point object-id='orders_0A1B2C3D4E5F' />
            <second-end-point object-id='customers_6A7B8C9D0E1F' />
          </relationship>
        </relationships>
      </_.fcp.ObjectModelEncapsulateLegacy.true...object-graph>"""
md = []
for col, rel, local, dt, ordinal in [
    ("id", "orders", "id", "string", 1), ("customer_id", "orders", "customer_id", "string", 2),
    ("ordered_at", "orders", "ordered_at", "date", 3), ("store_id", "orders", "store_id", "string", 4),
    ("order_total", "orders", "order_total", "real", 5), ("status", "orders", "status", "string", 6),
    ("id (customers)", "customers", "id", "string", 1), ("name", "customers", "name", "string", 2),
    ("loyalty_tier", "customers", "loyalty_tier", "string", 3),
]:
    oid = "orders_0A1B2C3D4E5F" if rel == "orders" else "customers_6A7B8C9D0E1F"
    pg_type = {"string": "text", "date": "date", "real": "float8"}[dt]
    md.append(f"""<metadata-record class='column'>
            <remote-name>{local}</remote-name>
            <remote-type>{ {'string': 130, 'date': 7, 'real': 5}[dt] }</remote-type>
            <local-name>[{col}]</local-name>
            <parent-name>[{rel}]</parent-name>
            <remote-alias>{local}</remote-alias>
            <ordinal>{ordinal}</ordinal>
            <local-type>{dt}</local-type>
            <aggregation>{ 'Sum' if dt == 'real' else 'Count' }</aggregation>
            <contains-null>true</contains-null>
            <attributes><attribute datatype='string' name='DebugRemoteType'>&quot;{pg_type}&quot;</attribute></attributes>
            <_.fcp.ObjectModelEncapsulateLegacy.true...object-id>[{oid}]</_.fcp.ObjectModelEncapsulateLegacy.true...object-id>
          </metadata-record>""")
rel_cols_map = """<cols>
          <map key='[customer_id]' value='[orders].[customer_id]' />
          <map key='[id (customers)]' value='[customers].[id]' />
          <map key='[id]' value='[orders].[id]' />
          <map key='[loyalty_tier]' value='[customers].[loyalty_tier]' />
          <map key='[name]' value='[customers].[name]' />
          <map key='[order_total]' value='[orders].[order_total]' />
          <map key='[ordered_at]' value='[orders].[ordered_at]' />
          <map key='[status]' value='[orders].[status]' />
          <map key='[store_id]' value='[orders].[store_id]' />
        </cols>
        <metadata-records>
          """ + "\n          ".join(md) + """
        </metadata-records>"""
sheets = [("rel_tier_sum", worksheet(
    "rel_tier_sum", ds,
    dep_col("loyalty_tier", "string", "dimension", "nominal") + dep_col("order_total", "real", "measure", "quantitative")
    + inst("loyalty_tier", "None", "none", "nk") + inst("order_total", "Sum", "sum", "qk"),
    ref(ds, "loyalty_tier", "none", "nk"), ref(ds, "order_total", "sum", "qk"), mark="Bar")),
    ("rel_customers_only", worksheet(
        "rel_customers_only", ds,
        dep_col("loyalty_tier", "string", "dimension", "nominal") + dep_col("id (customers)", "string", "dimension", "nominal")
        + inst("loyalty_tier", "None", "none", "nk") + inst("id (customers)", "CountD", "ctd", "qk"),
        ref(ds, "loyalty_tier", "none", "nk"), ref(ds, "id (customers)", "ctd", "qk"), mark="Bar"))]
write("wb09_relationship", workbook(datasource(ds, "orders+customers (rel)", coll_rel, cols_map=rel_cols_map, object_graph=obj_graph), sheets))

# 9. LOD
ds = "federated.wb10orders"
lod_spec = [
    ("Calculation_lod", "customer_ltv", "real", "measure", "quantitative", "{FIXED [customer_id] : SUM([order_total])}"),
    ("Calculation_lod_dim", "customer_first_order", "date", "dimension", "ordinal", "{FIXED [customer_id] : MIN([ordered_at])}"),
]
calcs = [calc_col(*s) for s in lod_spec]
base = odep("customer_id", "order_total", "store_id", "ordered_at")
lod_dep = "".join(
    f"<column caption={quoteattr(c)} datatype='{dt}' name='[{n}]' role='{r}' type='{t}'><calculation class='tableau' formula={quoteattr(f)} /></column>"
    for n, c, dt, r, t, f in lod_spec)
sheets = [
    ("lod_avg_ltv_by_store", worksheet(
        "lod_avg_ltv_by_store", ds,
        base + lod_dep + inst("store_id", "None", "none", "nk") + inst("Calculation_lod", "Avg", "avg", "qk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "Calculation_lod", "avg", "qk"), mark="Bar")),
    ("lod_cohort_year", worksheet(
        "lod_cohort_year", ds,
        base + lod_dep + inst("Calculation_lod_dim", "Year", "yr", "ok") + inst("order_total", "Sum", "sum", "qk"),
        ref(ds, "Calculation_lod_dim", "yr", "ok"), ref(ds, "order_total", "sum", "qk"), mark="Bar")),
]
write("wb10_lod", workbook(datasource(ds, "orders", table_rel("orders"), calcs=calcs), sheets))

# 11. custom SQL relations (one naming a measure column explicitly)
ds = "federated.wb11customsql"
csql = (f"<relation connection='{CONN}' name='Custom SQL Query' type='text'>"
        "SELECT store_id, ordered_at, total_revenue, order_count FROM jaffle_shop.orders</relation>")
ds2 = "federated.wb11customsql2"
csql2 = (f"<relation connection='{CONN}' name='Custom SQL Query' type='text'>"
         "SELECT o.store_id, s.name AS store_name, o.order_total FROM jaffle_shop.orders o JOIN jaffle_shop.stores s ON o.store_id = s.id</relation>")
sheets = [
    ("customsql_measure_by_store", worksheet(
        "customsql_measure_by_store", ds,
        dep_col("store_id", "string", "dimension", "nominal") + dep_col("total_revenue", "real", "measure", "quantitative")
        + inst("store_id", "None", "none", "nk") + inst("total_revenue", "Sum", "sum", "qk"),
        ref(ds, "store_id", "none", "nk"), ref(ds, "total_revenue", "sum", "qk"), mark="Bar")),
    ("customsql_join_by_store_name", worksheet(
        "customsql_join_by_store_name", ds2,
        dep_col("store_name", "string", "dimension", "nominal") + dep_col("order_total", "real", "measure", "quantitative")
        + inst("store_name", "None", "none", "nk") + inst("order_total", "Sum", "sum", "qk"),
        ref(ds2, "store_name", "none", "nk"), ref(ds2, "order_total", "sum", "qk"), mark="Bar")),
]
write("wb11_customsql", workbook(datasource(ds, "custom sql measure", csql) + datasource(ds2, "custom sql join", csql2), sheets))

# 12. context filter + top N, and a 200-member categorical filter
ds = "federated.wb12orders"
ctx = f"""<filter class='categorical' column='{ref(ds, "status", "none", "nk")}' context='true'>
            <groupfilter function='member' level='[none:status:nk]' member='&quot;completed&quot;' user:ui-domain='database' user:ui-enumeration='inclusive' user:ui-marker='enumerate' />
          </filter>"""
topn12 = topn.replace("wb04orders", "wb12orders")
ids = (Path(__file__).parent / "cust200.txt").read_text().split()
members = "\n".join(f"<groupfilter function='member' level='[none:customer_id:nk]' member='&quot;{i}&quot;' />" for i in ids)
big_in = f"""<filter class='categorical' column='{ref(ds, "customer_id", "none", "nk")}'>
            <groupfilter function='union' user:ui-domain='database' user:ui-enumeration='inclusive' user:ui-marker='enumerate'>
              {members}
            </groupfilter>
          </filter>"""
deps12 = (odep("status", "customer_id", "order_total", "store_id") + inst("status", "None", "none", "nk")
          + inst("customer_id", "None", "none", "nk") + inst("store_id", "None", "none", "nk") + inst("order_total", "Sum", "sum", "qk"))
sheets = [
    ("context_topn", worksheet(
        "context_topn", ds, deps12, ref(ds, "customer_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
        filters=ctx + topn12,
        slices=f"<column>{ref(ds, 'status', 'none', 'nk')}</column><column>{ref(ds, 'customer_id', 'none', 'nk')}</column>")),
    ("in_list_200", worksheet(
        "in_list_200", ds, deps12, ref(ds, "store_id", "none", "nk"), ref(ds, "order_total", "sum", "qk"),
        filters=big_in, slices=f"<column>{ref(ds, 'customer_id', 'none', 'nk')}</column>")),
]
write("wb12_context_inlist", workbook(datasource(ds, "orders", table_rel("orders")), sheets))

# published live data source (.tds)
tds = f"""<?xml version='1.0' encoding='utf-8' ?>

<!-- build 20231.24.1212.0335                               -->
<datasource formatted-name='federated.tds01' inline='true' source-platform='win' version='18.1' xmlns:user='http://www.tableausoftware.com/xml/user'>
  <connection class='federated'>{named_connection()}
    {table_rel("orders")}
  </connection>
  <aliases enabled='yes' />
</datasource>
"""
(OUT / "ds01_orders.tds").write_text(tds)
print("written to", OUT)
