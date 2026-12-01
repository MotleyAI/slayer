"""Shared fixtures + SQL-shape helpers for the cross-dataset CTE test modules.

Underscore-prefixed (like ``tests/_engine_helpers.py``) so pytest skips it during
collection while ``from tests._cross_model_chain import ...`` still works.

Two groups live here:

* **SQL-shape helpers** — ``_split_at_ranked_subquery`` and
  ``_joinback_on_predicate``, for splitting a ``_cm_*`` CTE body at the ranked
  subquery and reading the grain join-back's ``ON`` predicate. ``_norm`` /
  ``_extract_cte_body`` are re-exported from ``tests/_engine_helpers.py``, the
  single home for the SQL-shape helpers that are not cross-dataset-specific.
* **The canonical relationship chain** — ``orders_x → customers_v2 → regions →
  countries``, the fixture the cross-dataset CTE tests render against. ``_customers_v2`` carries the derived-field matrix those suites
  exercise: target-local (``ltv_x2``, ``ltv_third``), one-hop crossing
  (``deep_pop``, ``deep_pop_x2``, ``deep_weight``), two-hop crossing
  (``deep_gdp``), and a crossing derived TIME dim (``region_opened_eff``). Each
  builder takes ``extra_fields`` so a module can add a shape it alone needs
  without growing the shared chain.
"""

from __future__ import annotations

import sqlglot

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery

from tests._engine_helpers import _engine_generate, _extract_cte_body, _norm


# --------------------------------------------------------------------------- #
# SQL-shape helpers
# --------------------------------------------------------------------------- #
def _split_at_ranked_subquery(norm: str) -> "tuple[str, str]":
    """Split a normalized CTE body into ``(outer, inner)`` at the ranked
    subquery's ``FROM (``. Asserts the marker exists so a shape change (no
    ranked subquery) fails loudly instead of silently slicing at ``-1``."""
    at = norm.find("FROM (")
    assert at != -1, f"no ranked subquery (FROM () in:\n{norm}"
    return norm[:at], norm[at:]


def _joinback_on_predicate(sql: str, *, dialect: str = "postgres") -> str:
    """Return the rendered ON predicate of the combined SELECT's
    ``LEFT JOIN _cm_* ON ...`` grain join-back (the null-safe target)."""
    tree = sqlglot.parse_one(sql, dialect=dialect)
    for join in tree.find_all(sqlglot.exp.Join):
        target = join.this
        name = getattr(target, "alias_or_name", "") or ""
        if name.startswith("_cm_"):
            on = join.args.get("on")
            if on is not None:
                return on.sql(dialect=dialect)
    raise AssertionError(f"no LEFT JOIN _cm_* ON predicate in:\n{sql}")


# --------------------------------------------------------------------------- #
# Dataset builders — chain: orders_x → customers_v2 → regions → countries.
# Postgres dialect for SQL-shape assertions (alias mangling is identity there).
# --------------------------------------------------------------------------- #
def _countries() -> SlayerDataset:
    return SlayerDataset(
        name="countries", sql_table="countries", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
            DatasetField(name="gdp", expression="gdp", datatype=DataType.FLOAT),
        ],
    )


def _regions(*, extra_fields=None) -> SlayerDataset:
    cols = [
        DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
        DatasetField(name="name", expression="name", datatype=DataType.STRING),
        DatasetField(name="population", expression="population", datatype=DataType.FLOAT),
        DatasetField(name="weight", expression="weight", datatype=DataType.FLOAT),
        DatasetField(name="country_id", expression="country_id", datatype=DataType.FLOAT),
        DatasetField(name="opened_at", expression="opened_at", datatype=DataType.DATETIME),
    ]
    if extra_fields:
        cols.extend(extra_fields)
    return SlayerDataset(
        name="regions", sql_table="regions", data_source="test",
        fields=cols,
        relationships=[DatasetRelationship(to="countries", from_columns=["country_id"], to_columns=["id"])],
    )


def _customers_v2(*, extra_fields=None) -> SlayerDataset:
    cols = [
        DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
        DatasetField(name="region_id", expression="region_id", datatype=DataType.FLOAT),
        DatasetField(name="lifetime_value", expression="lifetime_value", datatype=DataType.FLOAT),
        DatasetField(name="signup_at", expression="signup_at", datatype=DataType.DATETIME),
        DatasetField(name="status", expression="status", datatype=DataType.STRING),
        # Target-LOCAL derived dims (expand to customers_v2-only fields):
        DatasetField(name="ltv_x2", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="lifetime_value * 2") for d in ("BIGQUERY", "CLICKHOUSE", "DATABRICKS", "DUCKDB", "MYSQL", "ORACLE", "POSTGRES", "REDSHIFT", "SNOWFLAKE", "SQLITE", "TRINO", "TSQL")]), datatype=DataType.FLOAT),
        DatasetField(name="ltv_third", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="lifetime_value / 3.0") for d in ("BIGQUERY", "CLICKHOUSE", "DATABRICKS", "DUCKDB", "MYSQL", "ORACLE", "POSTGRES", "REDSHIFT", "SNOWFLAKE", "SQLITE", "TRINO", "TSQL")]), datatype=DataType.INTEGER),
        # Derived, one-hop crossing (customers_v2 → regions):
        DatasetField(name="deep_pop", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="regions.population") for d in ("BIGQUERY", "CLICKHOUSE", "DATABRICKS", "DUCKDB", "MYSQL", "ORACLE", "POSTGRES", "REDSHIFT", "SNOWFLAKE", "SQLITE", "TRINO", "TSQL")]), datatype=DataType.FLOAT),
        DatasetField(name="deep_pop_x2", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="regions.population * 2") for d in ("BIGQUERY", "CLICKHOUSE", "DATABRICKS", "DUCKDB", "MYSQL", "ORACLE", "POSTGRES", "REDSHIFT", "SNOWFLAKE", "SQLITE", "TRINO", "TSQL")]), datatype=DataType.FLOAT),
        DatasetField(name="deep_weight", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="regions.weight") for d in ("BIGQUERY", "CLICKHOUSE", "DATABRICKS", "DUCKDB", "MYSQL", "ORACLE", "POSTGRES", "REDSHIFT", "SNOWFLAKE", "SQLITE", "TRINO", "TSQL")]), datatype=DataType.FLOAT),
        # Derived, TWO-hop crossing (customers_v2 → regions → countries):
        DatasetField(name="deep_gdp", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="regions.countries.gdp") for d in ("BIGQUERY", "CLICKHOUSE", "DATABRICKS", "DUCKDB", "MYSQL", "ORACLE", "POSTGRES", "REDSHIFT", "SNOWFLAKE", "SQLITE", "TRINO", "TSQL")]), datatype=DataType.FLOAT),
        # Derived TIME dim whose sql crosses a further relationship:
        DatasetField(name="region_opened_eff",
               expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="coalesce(regions.opened_at, signup_at)") for d in ("BIGQUERY", "CLICKHOUSE", "DATABRICKS", "DUCKDB", "MYSQL", "ORACLE", "POSTGRES", "REDSHIFT", "SNOWFLAKE", "SQLITE", "TRINO", "TSQL")]),
               datatype=DataType.DATETIME),
    ]
    if extra_fields:
        cols.extend(extra_fields)
    return SlayerDataset(
        name="customers_v2", sql_table="customers", data_source="test",
        fields=cols,
        relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
        default_time_dimension="signup_at",
    )


def _orders_x(*, extra_fields=None) -> SlayerDataset:
    cols = [
        DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
        DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
        DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        DatasetField(name="status", expression="status", datatype=DataType.STRING),
        DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
    ]
    if extra_fields:
        cols.extend(extra_fields)
    return SlayerDataset(
        name="orders_x", sql_table="orders", data_source="test",
        fields=cols,
        relationships=[DatasetRelationship(to="customers_v2", from_columns=["customer_id"], to_columns=["id"])],
        default_time_dimension="created_at",
    )


async def _gen(
    query: SlayerQuery,
    *,
    orders_extra=None,
    customers_extra=None,
    regions_extra=None,
    dialect: str = "postgres",
) -> str:
    """Render ``query`` against the orders_x chain and return the SQL."""
    return await _engine_generate(
        query=query,
        dataset=_orders_x(extra_fields=orders_extra),
        dialect=dialect,
        extra_datasets=[
            _customers_v2(extra_fields=customers_extra),
            _regions(extra_fields=regions_extra),
            _countries(),
        ],
    )


__all__ = [
    "_norm",
    "_extract_cte_body",
    "_split_at_ranked_subquery",
    "_joinback_on_predicate",
    "_countries",
    "_regions",
    "_customers_v2",
    "_orders_x",
    "_gen",
]
