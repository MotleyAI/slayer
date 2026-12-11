"""Probe: run a spread of Superset chart queries, SQL Lab, filter values and samples; prints each outcome."""

import json
import sys

import requests

BASE = "http://127.0.0.1:18088"
ds = json.load(open(sys.argv[1]))
s = requests.Session()


def call(method, path, **kw):
    r = s.request(method, BASE + path, timeout=180, **kw)
    try:
        return r.status_code, r.json()
    except ValueError:
        return r.status_code, r.text[:300]


tok = call("POST", "/api/v1/security/login",
           json={"username": "admin", "password": "admin", "provider": "db", "refresh": True})[1]["access_token"]
s.headers["Authorization"] = f"Bearer {tok}"
s.headers["X-CSRFToken"] = call("GET", "/api/v1/security/csrf_token/")[1]["result"]
s.headers["Referer"] = BASE

SUM = lambda c: {"expressionType": "SIMPLE", "column": {"column_name": c}, "aggregate": "SUM", "label": f"SUM({c})"}  # noqa: E731
AGG = lambda f, c: {"expressionType": "SIMPLE", "column": {"column_name": c}, "aggregate": f, "label": f"{f}({c})"}  # noqa: E731
SQLM = lambda e, label: {"expressionType": "SQL", "sqlExpression": e, "label": label}  # noqa: E731
AXIS = lambda c, grain: {"columnType": "BASE_AXIS", "sqlExpression": c, "label": c, "expressionType": "SQL",  # noqa: E731
                         "timeGrain": grain}
RANGE = {"col": "ordered_at", "op": "TEMPORAL_RANGE", "val": "2000-01-01 : 2100-01-01"}


def chart(name, dataset, query):
    q = {"row_limit": 1000, "filters": [], "extras": {"having": "", "where": ""}, **query}
    code, body = call("POST", "/api/v1/chart/data", json={
        "datasource": {"id": ds[dataset] if isinstance(dataset, str) else dataset, "type": "table"},
        "queries": [q], "result_format": "json", "result_type": "full", "force": True})
    ok = code == 200
    detail = (f"rows={body['result'][0]['rowcount']}" if ok else json.dumps(body)[:500])
    print(("OK  " if ok else "ERR ") + name, code, detail, flush=True)


O = "orders"
chart("raw records", O, {"columns": ["id", "status", "order_total"], "metrics": [], "orderby": [["order_total", False]],
                         "row_limit": 50})
chart("group by + sum + count", O, {"columns": ["status"], "metrics": [SUM("order_total"), "count"],
                                    "orderby": [[SUM("order_total"), False]]})
for grain in ("P1D", "P1W", "P1M", "P3M", "P1Y", "1969-12-28T00:00:00Z/P1W", "P1W/1970-01-03T00:00:00Z"):
    chart(f"time grain {grain}", O, {"columns": [AXIS("ordered_at", grain)], "metrics": [SUM("subtotal")],
                                     "filters": [RANGE], "orderby": [[SUM("subtotal"), False]]})
chart("timeseries + series limit", O, {
    "columns": [AXIS("ordered_at", "P1M"), "store_id"], "metrics": [SUM("order_total")], "filters": [RANGE],
    "series_columns": ["store_id"], "series_limit": 3, "series_limit_metric": SUM("order_total"),
    "orderby": [[SUM("order_total"), False]]})
chart("filters", O, {"columns": ["status"], "metrics": ["count"], "filters": [
    {"col": "status", "op": "IN", "val": ["completed", "placed"]}, {"col": "store_id", "op": "NOT IN", "val": ["x"]},
    {"col": "order_total", "op": ">", "val": 1}, {"col": "status", "op": "LIKE", "val": "%e%"},
    {"col": "customer_id", "op": "IS NOT NULL"}, RANGE]})
chart("custom where + having", O, {"columns": ["store_id"], "metrics": [SUM("order_total")],
                                   "extras": {"where": "status <> 'returned'", "having": "SUM(order_total) > 10"}})
chart("adhoc sql metrics", O, {"columns": ["store_id"], "metrics": [
    SQLM("SUM(CASE WHEN status = 'completed' THEN order_total ELSE 0 END)", "completed_total"),
    SQLM("COUNT(DISTINCT customer_id)", "customers"), AGG("AVG", "subtotal"), AGG("MAX", "tax_paid"),
    AGG("COUNT_DISTINCT", "customer_id")]})
chart("adhoc sql columns", O, {"columns": [
    {"label": "total_int", "sqlExpression": "CAST(order_total AS INTEGER)", "expressionType": "SQL"},
    {"label": "yr", "sqlExpression": "EXTRACT(YEAR FROM ordered_at)", "expressionType": "SQL"},
    {"label": "dow", "sqlExpression": "to_char(ordered_at, 'Dy')", "expressionType": "SQL"}], "metrics": ["count"]})
chart("measure column aggregated", O, {"columns": ["store_id"], "metrics": [SUM("total_revenue"), AGG("MAX", "order_count")]})
chart("measure column raw", O, {"columns": ["store_id", "total_revenue"], "metrics": [], "row_limit": 20})
chart("big number + trendline", O, {"columns": [AXIS("ordered_at", "P1M")], "metrics": [SUM("order_total")],
                                     "filters": [RANGE], "is_timeseries": False})
chart("time comparison", O, {"columns": [AXIS("ordered_at", "P1M")], "metrics": [SUM("order_total")],
                             "filters": [{"col": "ordered_at", "op": "TEMPORAL_RANGE", "val": "Last year"}],
                             "time_offsets": ["1 year ago"]})
chart("metric-only total", O, {"columns": [], "metrics": [SUM("order_total"), "count"]})
chart("sort by metric not selected", O, {"columns": ["status"], "metrics": ["count"],
                                         "orderby": [[SUM("subtotal"), True]]})

# Virtual dataset: a join, then charts over it (Superset wraps it as a subquery).
code, body = call("POST", "/api/v1/dataset/", json={
    "database": 1, "schema": "jaffle_shop", "table_name": "orders_with_customers",
    "sql": "SELECT o.id, o.status, o.order_total, o.ordered_at, c.name AS customer_name, c.loyalty_tier\n"
           "FROM jaffle_shop.orders AS o JOIN jaffle_shop.customers AS c ON o.customer_id = c.id"})
print("virtual dataset", code, str(body)[:300])
vid = body.get("id") if isinstance(body, dict) else None
if vid is None:
    code, body = call("GET", "/api/v1/dataset/?q=(filters:!((col:table_name,opr:eq,value:orders_with_customers)))")
    vid = body["result"][0]["id"] if body.get("count") else None
if vid:
    call("PUT", f"/api/v1/dataset/{vid}/refresh")
    chart("virtual: group", vid, {"columns": ["loyalty_tier"], "metrics": [SUM("order_total")]})
    chart("virtual: time", vid, {"columns": [AXIS("ordered_at", "P1M"), "loyalty_tier"], "metrics": ["count"],
                                 "series_columns": ["loyalty_tier"], "series_limit": 2,
                                 "filters": [{"col": "ordered_at", "op": "TEMPORAL_RANGE", "val": "No filter"}]})

for sql in ("SELECT status, COUNT(*) FROM jaffle_shop.orders GROUP BY status",
            "SELECT * FROM jaffle_shop.customers",
            "SELECT AGG(total_revenue) FROM jaffle_shop.orders"):
    code, body = call("POST", "/api/v1/sqllab/execute/", json={
        "database_id": 1, "sql": sql, "schema": "jaffle_shop", "runAsync": False, "queryLimit": 100,
        "client_id": __import__("uuid").uuid4().hex[:10]})
    print(("OK  " if code == 200 else "ERR ") + "sqllab " + sql, code, str(body)[:300])
for col in ("status", "ordered_at"):
    code, body = call("GET", f"/api/v1/datasource/table/{ds[O]}/column/{col}/values/")
    print(("OK  " if code == 200 else "ERR ") + "filter values " + col, code, str(body)[:200])
code, body = call("POST", f"/datasource/samples?datasource_id={ds[O]}&datasource_type=table&force=true",
                  json={})
print(("OK  " if code == 200 else "ERR ") + "samples", code, str(body)[:200])
