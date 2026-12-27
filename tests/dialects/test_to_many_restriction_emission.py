"""The form each dialect emits a to-many restriction in (spec: sql/statement-assembly › A restriction across a to-many
relationship runs on every database: › A database that reads the outer row only in a subquery's WHERE, › A database
that declares nothing, › ClickHouse holds no correlated subquery, › Statements that ran before are unchanged, › Oracle
keeps the rows with no related row)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Callable, Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.policy import JoinFilterRule, JoinFilterRuleset, SessionPolicy
from slayer.core.query import SlayerQuery
from slayer.database.client import SlayerSQLClient
from slayer.engine.plan import plan_query
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import SQLGLOT_NAMES, dialect_for_ds_type
from slayer.sql.dialects.base import ServerProfile, SqlDialect
from slayer.sql.generator import SQLGenerator
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1900_fixtures import dev1900_datasets
from tests._dev1935_fixtures import GOLD_OR_OK, NEW_OR_EVENT
from tests._dev2137_fixtures import all_datasets as list_datasets
from tests._dev2212_fixtures import seed_datasets
from tests._engine_helpers import _engine_generate, owned_query_engine
from tests._tier2_connect import minimal_fields
from tests._to_many_restrictions import NULL_REJECTING, SCENARIOS, STAGE_SCENARIO, outer_reads, suite_datasets
from tests.test_dev2537_semi_join_attachments import ABOVE_REGION_AVG, REGION

FACT = "correlated_reads"
WHERE_ONLY = ("trino", "presto", "spark", "snowflake", "redshift")
JOIN_ON = ("mariadb", "oracle")
DERIVED_TABLE = ("postgres", "mysql", "tsql", "sqlite", "duckdb", "motherduck", "bigquery")
#: The dialects whose statements this change keeps byte for byte.
UNCHANGED = ("postgres", "mysql", "tsql", "sqlite", "duckdb", "bigquery")
SETTING = "allow_experimental_correlated_subqueries"
GOLDEN = Path(__file__).parent.parent / "fixtures" / "to_many_restriction_statements.json"
REGEN = os.environ.get("SLAYER_REGEN_TO_MANY_GOLDENS") == "1"
SPEND = {"metric": "sum(customers.spend)", "alias": "sp"}


def _read(dialect: str) -> str:
    return dialect if dialect in SQLGLOT_NAMES else dialect_for_ds_type(dialect).sqlglot_name


def _spend(predicate: str) -> dict[str, Any]:
    return {"population": "customers", "metrics": [SPEND], "filters": [predicate]}


def _filtered_customers() -> list[SlayerDataset]:
    datasets = dev1900_datasets()
    next(d for d in datasets if d.name == "customers").filters = ["orders.status = 'ok'"]
    return datasets


def _suite() -> list[SlayerDataset]:
    return suite_datasets(data_source="test")


def _lists() -> list[SlayerDataset]:
    return list_datasets()


#: ``(datasets, query)`` of each restriction, by name.
Statement = tuple[Callable[[], list[SlayerDataset]], dict[str, Any]]
RESTRICTIONS: dict[str, Statement] = {
    **{f"scenario-{name}": (_suite, s.query) for name, s in SCENARIOS.items()},
    "attached-value": (seed_datasets, {"dimensions": [REGION], "metrics": ["returns.total_returns"],
                                       "filters": [ABOVE_REGION_AVG]}),
}
NULL_REJECTING_QUERY = {"population": "customers", "metrics": [{"metric": "count(customers.*)", "alias": "n"}],
                        "filters": [NULL_REJECTING]}
#: The shapes pinned unchanged, by name; ``list-hop`` runs only where lists exist.
SHAPES: dict[str, Statement] = {
    **RESTRICTIONS,
    "spine": (dev1900_datasets, _spend(GOLD_OR_OK)),
    "flat": (dev1900_datasets, _spend("orders.status = 'ok'")),
    "multi-hop": (dev1900_datasets, _spend("customers.tier = 'gold' or orders.stores.city = 'NYC'")),
    "to-one-then-to-many": (dev1900_datasets, _spend("customers.tier = 'gold' or regions.region_events.value >= 50")),
    "two-first-level-hops": (dev1900_datasets, _spend(NEW_OR_EVENT)),
    "dataset-filter-association": (_filtered_customers, {"population": "customers", "metrics": [SPEND]}),
    "list-hop": (_lists, {"population": "contractors", "metrics": [{"metric": "count(contractors.*)", "alias": "n"}],
                          "filters": ["contractors.name = 'Bob' or assignments.id = 3 "
                                      "or contractors.skills.value = 'go'"]}),
}
LIST_DIALECTS = ("postgres", "duckdb", "bigquery")


async def _correlating(_self: Any) -> ServerProfile:
    return ServerProfile(version=(25, 8), readonly=0, correlated_subqueries=True)


@pytest.fixture(autouse=True)
def _profile(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every server reports correlated subqueries enabled: a statement is emitted, never refused."""
    monkeypatch.setattr(SlayerSQLClient, "server_profile", _correlating)


async def _emit(statement: Statement, *, dialect: str) -> str:
    first, *rest = statement[0]()
    return await _engine_generate(query=SlayerQuery.model_validate(statement[1]), dataset=first, extra_datasets=rest,
                                  dialect=dialect, validate=False)


def _places(sql: str, *, dialect: str) -> set[str]:
    return {place for place, _ in outer_reads(sql, read=_read(dialect))}


# --------------------------------------------------------------------------- #
# The fact each dialect declares
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("dialects", "value"), [
    (WHERE_ONLY, "where"), (JOIN_ON, "join_on"), (DERIVED_TABLE, "derived_table"), (("clickhouse",), "nowhere"),
])
def test_each_dialect_declares_where_a_correlated_subquery_reads_the_outer_row(dialects: tuple[str, ...],
                                                                                value: str) -> None:
    assert {d: getattr(dialect_for_ds_type(d), FACT) for d in dialects} == dict.fromkeys(dialects, value)


def test_a_dialect_declaring_nothing_is_where_only() -> None:
    assert getattr(SqlDialect(), FACT) == "where"


# --------------------------------------------------------------------------- #
# WHERE-only databases
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", sorted(RESTRICTIONS))
@pytest.mark.parametrize("dialect", WHERE_ONLY)
async def test_a_where_only_database_reads_the_outer_row_only_in_a_subquerys_where(dialect: str, name: str) -> None:
    sql = await _emit(RESTRICTIONS[name], dialect=dialect)
    assert _places(sql, dialect=dialect) <= {"where"}, sql


@pytest.mark.parametrize("dialect", WHERE_ONLY)
async def test_a_null_rejecting_filter_stays_a_correlated_exists(dialect: str) -> None:
    sql = await _emit((_suite, NULL_REJECTING_QUERY), dialect=dialect)
    tree = sqlglot.parse_one(sql, read=_read(dialect))
    assert tree.find(exp.Exists) is not None, sql
    assert _places(sql, dialect=dialect) == {"where"}, sql


def _render(query: dict[str, Any], *, dialect: SqlDialect) -> str:
    q = SlayerQuery.model_validate(query)
    by_name = {d.name: d for d in _suite()}
    assert isinstance(q.population, str)
    bundle = ResolvedSourceBundle(dialect=dialect.sqlglot_name, datasource_type="postgres",
                                  population=by_name[q.population],
                                  referenced_datasets=[d for n, d in by_name.items() if n != q.population])
    return SQLGenerator(dialect=dialect).generate_from_planned(plan_query(query=q, bundle=bundle), bundle=bundle)


def test_a_dialect_declaring_nothing_gets_the_where_only_statement() -> None:
    query = SCENARIOS["null-extended"].query
    undeclared = _render(query, dialect=SqlDialect())
    assert _places(undeclared, dialect="postgres") <= {"where"}, undeclared
    assert undeclared == _render(query, dialect=SqlDialect().model_copy(update={FACT: "where"}))


# --------------------------------------------------------------------------- #
# Join-ON databases
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", sorted(RESTRICTIONS))
@pytest.mark.parametrize("dialect", JOIN_ON)
async def test_a_join_on_database_reads_the_outer_row_in_no_derived_table(dialect: str, name: str) -> None:
    sql = await _emit(RESTRICTIONS[name], dialect=dialect)
    assert _places(sql, dialect=dialect) <= {"where", "on"}, sql


# --------------------------------------------------------------------------- #
# ClickHouse
# --------------------------------------------------------------------------- #
def _assert_uncorrelated(sql: str) -> None:
    assert not outer_reads(sql, read="clickhouse"), sql
    assert SETTING not in sql


CLICKHOUSE: dict[str, Statement] = {
    **RESTRICTIONS,
    "null-rejecting": (_suite, NULL_REJECTING_QUERY),
    "query-backed-stage": (_suite, STAGE_SCENARIO.query),
    "list-hop": SHAPES["list-hop"],
}


@pytest.mark.parametrize("name", sorted(CLICKHOUSE))
async def test_clickhouse_holds_no_correlated_subquery(name: str) -> None:
    _assert_uncorrelated(await _emit(CLICKHOUSE[name], dialect="clickhouse"))


#: Rows of the tenant ``silver``: orders scoped through ``tm_orders.customer_id = tm_customers.id``.
_POLICY = SessionPolicy(ruleset=JoinFilterRuleset(
    table="tm_customers", column="tier", value="silver", whitelist=("tm_accounts", "tm_entries"),
    joins=(JoinFilterRule(target_table="tm_orders", join_path=("tm_orders.customer_id = tm_customers.id",)),),
))


async def _policy_sql(query: dict[str, Any], *, tmp_path: Path) -> Optional[str]:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig.model_validate(
        {"name": "test", "type": "clickhouse", **minimal_fields("clickhouse")}))
    for dataset in _suite():
        await storage.save_dataset(dataset, _validate=False)
    async with owned_query_engine(storage=storage, policy=_POLICY) as engine:
        return (await engine.execute(SlayerQuery.model_validate(query), dry_run=True)).sql


@pytest.mark.parametrize("name", ["null-extended", "dataset-filter"])
async def test_clickhouse_under_a_join_based_session_policy_holds_no_correlated_subquery(
    name: str, tmp_path: Path,
) -> None:
    sql = await _policy_sql(SCENARIOS[name].query, tmp_path=tmp_path)
    assert sql is not None
    assert "tier" in sql
    assert "silver" in sql
    _assert_uncorrelated(sql)


# --------------------------------------------------------------------------- #
# Statements that ran before are unchanged
# --------------------------------------------------------------------------- #
GOLDEN_CASES = [(dialect, name) for dialect in UNCHANGED for name in sorted(SHAPES)
                if name != "list-hop" or dialect in LIST_DIALECTS]


def _golden() -> dict[str, str]:
    return json.loads(GOLDEN.read_text()) if GOLDEN.exists() else {}


@pytest.mark.parametrize(("dialect", "name"), GOLDEN_CASES)
async def test_statements_that_ran_before_are_unchanged(dialect: str, name: str) -> None:
    key = f"{dialect}/{name}"
    sql = await _emit(SHAPES[name], dialect=dialect)
    if REGEN:
        data = _golden()
        data[key] = sql
        GOLDEN.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")
        return
    assert sql == _golden()[key], f"{key} changed:\n{sql}"
