"""Shared verification utilities for Docker Compose examples.

Usage in verify.py:
    from verify_common import run_common_checks, api, check, results
"""

import json
import statistics
import sys
import urllib.request

# Seed data derives the expected counts (``examples/`` is on sys.path via each verify.py).
from seed import ORDERS

TOTAL_ORDERS = len(ORDERS)
STATUS_COUNTS = {}
for o in ORDERS:
    STATUS_COUNTS[o[4]] = STATUS_COUNTS.get(o[4], 0) + 1

# Repeated string literals hoisted to constants (Sonar python:S1192).
ORDERS_COUNT = "orders._count"
QUERY_PATH = "/query"


def count_metric(population):
    """The row count of ``population``."""
    return f"count({population}.*)"

BASE_URL = "http://localhost:5143"

_passed = 0
_failed = 0


def api(method, path, body=None):
    data = json.dumps(body).encode() if body else None
    req = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        headers={"Content-Type": "application/json"} if data else {},
        method=method,
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        body_text = e.read().decode("utf-8", errors="replace")
        print(f"  HTTP {e.code} on {method} {path}", file=sys.stderr)
        if body:
            print(f"    request body: {json.dumps(body)}", file=sys.stderr)
        print(f"    response body: {body_text}", file=sys.stderr)
        raise


def check(name, condition):
    global _passed, _failed
    if condition:
        print(f"  PASS: {name}")
        _passed += 1
    else:
        print(f"  FAIL: {name}")
        _failed += 1


def check_field_types(dataset_name, expected_types):
    """Assert /datasets/{name} returns the expected DataType strings.

    expected_types: dict mapping field name to DataType .value string
        (e.g. "Float", "String", "DateTime", "Date"). Fields absent
        from the dict are ignored — different dialects expose different
        field sets, and this helper is a positive-coverage check, not
        an exhaustive schema comparison.
    """
    dataset = api("GET", f"/datasets/{dataset_name}")
    fields_by_name = {f["name"]: f for f in dataset.get("fields", [])}
    for field_name, expected_type in expected_types.items():
        fld = fields_by_name.get(field_name)
        check(f"{dataset_name}.{field_name} exists", fld is not None)
        if fld is None:
            continue
        actual = fld.get("datatype")
        check(
            f"{dataset_name}.{field_name} datatype = {expected_type} (got {actual!r})",
            actual == expected_type,
        )


def summary():
    """Print summary and exit with appropriate code."""
    print(f"\n{'=' * 40}")
    print(f"Results: {_passed} passed, {_failed} failed")
    if _failed > 0:
        sys.exit(1)
    print("All checks passed!")


def run_common_checks():
    """Run checks common to all database examples. Returns the ingested (non-built-in) datasets."""
    # --- Health check ---
    print("API health:")
    try:
        health = api("GET", "/health")
        check("health endpoint", health["status"] == "ok")
    except Exception as e:
        print(f"  FAIL: cannot connect to {BASE_URL} — {e}")
        print("\nMake sure docker compose is running: docker compose up -d")
        sys.exit(1)

    # --- Datasets ---
    print("\nDatasets:")
    datasets = api("GET", "/datasets")
    dataset_names = [d["name"] for d in datasets]
    check("datasets endpoint returns list", len(datasets) > 0)
    check("orders dataset exists", "orders" in dataset_names)
    check("customers dataset exists", "customers" in dataset_names)
    check("products dataset exists", "products" in dataset_names)
    check("regions dataset exists", "regions" in dataset_names)
    check("built-in time_spine listed", "time_spine" in dataset_names)

    # --- Queries ---
    print("\nQueries:")

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "orders",
            "metrics": [count_metric("orders")],
        },
    )
    check(f"total orders = {TOTAL_ORDERS}", result["data"][0][ORDERS_COUNT] == TOTAL_ORDERS)

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "orders",
            "metrics": [count_metric("orders")],
            "dimensions": ["orders.status"],
        },
    )
    by_status = {r["orders.status"]: r[ORDERS_COUNT] for r in result["data"]}
    for status, expected in STATUS_COUNTS.items():
        check(f"{status} = {expected}", by_status.get(status) == expected)

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "orders",
            "metrics": [count_metric("orders")],
            "filters": ["orders.status = 'completed'"],
        },
    )
    check(
        f"filter works (completed={STATUS_COUNTS['completed']})",
        result["data"][0][ORDERS_COUNT] == STATUS_COUNTS["completed"],
    )

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "orders",
            "metrics": [count_metric("orders")],
            "dimensions": ["orders.customer_id"],
            "order": [{"field": count_metric("orders"), "direction": "desc"}],
            "limit": 3,
        },
    )
    check("order + limit returns 3 rows", result["row_count"] == 3)

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "products",
            "metrics": [count_metric("products")],
        },
    )
    check("8 products total", result["data"][0]["products._count"] == 8)

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "customers",
            "metrics": [count_metric("customers")],
        },
    )
    check("10 customers total", result["data"][0]["customers._count"] == 10)

    # --- Datasources ---
    print("\nDatasources:")
    datasources = api("GET", "/datasources")
    check("datasource exists", len(datasources) > 0)
    check("demo datasource", any(d["name"] == "demo" for d in datasources))

    return [d for d in datasets if d["name"] != "time_spine"]


def _percentile_cont(values, p):
    """Linear-interpolation percentile, matches Postgres PERCENTILE_CONT.

    Inlined here so verify.py has no third-party dependencies.
    """
    s = sorted(values)
    n = len(s)
    if n == 1:
        return s[0]
    rank = p * (n - 1)
    lo = int(rank)
    hi = min(lo + 1, n - 1)
    return s[lo] + (rank - lo) * (s[hi] - s[lo])


def check_median_percentile(field="quantity"):
    """Run median + percentile against a numeric field on the orders dataset.

    Compares against reference values computed in Python from the seed data so
    this works for any database whose dialect SLayer supports for these aggs.
    Do not call from MySQL examples — SLayer raises NotImplementedError for
    median/percentile on MySQL and the API will surface that as an error.
    """
    print("\nMedian / percentile:")

    # Reference values from the seed (orders[3] is quantity in the tuple).
    quantities = [o[3] for o in ORDERS]
    expected_median = statistics.median(quantities)
    expected_p25 = _percentile_cont(values=quantities, p=0.25)
    expected_p75 = _percentile_cont(values=quantities, p=0.75)

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "orders",
            "metrics": [
                f"median(orders.{field})",
                f"percentile(orders.{field}, p=0.25)",
                f"percentile(orders.{field}, p=0.75)",
            ],
        },
    )
    row = result["data"][0]
    got_median = float(row[f"orders.{field}_median"])
    got_p25 = float(row[f"orders.{field}_percentile_p_0_25"])
    got_p75 = float(row[f"orders.{field}_percentile_p_0_75"])

    # Tolerance covers float drift across dialects without masking real bugs.
    check(f"median({field}) = {expected_median}", abs(got_median - expected_median) < 1e-6)
    check(f"percentile(p=0.25) = {expected_p25}", abs(got_p25 - expected_p25) < 1e-6)
    check(f"percentile(p=0.75) = {expected_p75}", abs(got_p75 - expected_p75) < 1e-6)


def _covariance(xs, ys, *, ddof):
    """Hand-rolled covariance — `statistics` doesn't expose it directly.

    `ddof=1` → sample (Bessel-corrected). `ddof=0` → population.
    """
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / (n - ddof)


def check_stddev_var(field="quantity"):
    """1-arg stat aggregates: stddev_samp/_pop, var_samp/_pop.

    Safe on every Tier-1 dialect (incl. MySQL — these are native there).
    """
    print("\nStddev / variance:")

    # ORDERS tuple is (id, customer_id, product_id, quantity, status, created_at);
    # honour the requested `field` so non-default callers compare against the
    # right baseline. Earlier draft hard-coded `o[3]` regardless of the arg
    # — flagged by CodeRabbit on PR #82.
    field_index = {"id": 0, "customer_id": 1, "product_id": 2, "quantity": 3}
    values = [o[field_index[field]] for o in ORDERS]
    expected_stddev_samp = statistics.stdev(values)
    expected_stddev_pop = statistics.pstdev(values)
    expected_var_samp = statistics.variance(values)
    expected_var_pop = statistics.pvariance(values)

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "orders",
            "metrics": [
                f"stddev_samp(orders.{field})",
                f"stddev_pop(orders.{field})",
                f"var_samp(orders.{field})",
                f"var_pop(orders.{field})",
            ],
        },
    )
    row = result["data"][0]
    got_stddev_samp = float(row[f"orders.{field}_stddev_samp"])
    got_stddev_pop = float(row[f"orders.{field}_stddev_pop"])
    got_var_samp = float(row[f"orders.{field}_var_samp"])
    got_var_pop = float(row[f"orders.{field}_var_pop"])

    check(
        f"stddev_samp({field}) = {expected_stddev_samp}",
        abs(got_stddev_samp - expected_stddev_samp) < 1e-6,
    )
    check(
        f"stddev_pop({field}) = {expected_stddev_pop}",
        abs(got_stddev_pop - expected_stddev_pop) < 1e-6,
    )
    check(
        f"var_samp({field}) = {expected_var_samp}",
        abs(got_var_samp - expected_var_samp) < 1e-6,
    )
    check(
        f"var_pop({field}) = {expected_var_pop}",
        abs(got_var_pop - expected_var_pop) < 1e-6,
    )


def check_corr_covar(field="quantity", other="customer_id"):
    """2-arg stat aggregates: corr, covar_samp, covar_pop.

    Safe to call for all Tier-1 dialects including MySQL and T-SQL (SQL Server):
    those use a variance-decomposition formula instead of native functions.
    MariaDB and all others use native CORR/COVAR_*.
    """
    print("\nCorrelation / covariance:")

    # ORDERS tuple is (id, customer_id, product_id, quantity, status, created_at)
    # so `quantity` = orders[3], `customer_id` = orders[1].
    field_index = {"id": 0, "customer_id": 1, "product_id": 2, "quantity": 3}
    xs = [o[field_index[field]] for o in ORDERS]
    ys = [o[field_index[other]] for o in ORDERS]

    expected_corr = statistics.correlation(xs, ys)
    expected_covar_samp = _covariance(xs, ys, ddof=1)
    expected_covar_pop = _covariance(xs, ys, ddof=0)

    result = api(
        "POST",
        QUERY_PATH,
        {
            "population": "orders",
            "metrics": [
                f"corr(orders.{field}, other=orders.{other})",
                f"covar_samp(orders.{field}, other=orders.{other})",
                f"covar_pop(orders.{field}, other=orders.{other})",
            ],
        },
    )
    row = result["data"][0]
    got_corr = float(row[f"orders.{field}_corr_other_{other}"])
    got_covar_samp = float(row[f"orders.{field}_covar_samp_other_{other}"])
    got_covar_pop = float(row[f"orders.{field}_covar_pop_other_{other}"])

    check(
        f"corr({field}, {other}) = {expected_corr}",
        abs(got_corr - expected_corr) < 1e-6,
    )
    check(
        f"covar_samp({field}, {other}) = {expected_covar_samp}",
        abs(got_covar_samp - expected_covar_samp) < 1e-6,
    )
    check(
        f"covar_pop({field}, {other}) = {expected_covar_pop}",
        abs(got_covar_pop - expected_covar_pop) < 1e-6,
    )


def check_rollup(expect_rollup=True):
    """Check relationship-based cross-dataset queries on the orders dataset."""
    print("\nRelationships:")
    orders_dataset = api("GET", "/datasets/orders")
    relationship_targets = [r["to"] for r in orders_dataset.get("relationships", [])]
    has_relationships = len(relationship_targets) > 0

    if expect_rollup:
        check("relationships present", has_relationships)
        if has_relationships:
            result = api(
                "POST",
                QUERY_PATH,
                {
                    "population": "orders",
                    "metrics": [count_metric("orders")],
                    "dimensions": ["products.category"],
                },
            )
            by_cat = {r["products.category"]: r[ORDERS_COUNT] for r in result["data"]}
            check("query by product category works", len(by_cat) > 0)
            check(f"all categories sum to {TOTAL_ORDERS}", sum(by_cat.values()) == TOTAL_ORDERS)

            result = api(
                "POST",
                QUERY_PATH,
                {
                    "population": "orders",
                    "metrics": [count_metric("orders")],
                    "dimensions": ["customers.regions.name"],
                },
            )
            by_region = {r["customers.regions.name"]: r[ORDERS_COUNT] for r in result["data"]}
            check("transitive relationship by region works", len(by_region) > 0)
    else:
        check("no relationships (expected)", not has_relationships)
