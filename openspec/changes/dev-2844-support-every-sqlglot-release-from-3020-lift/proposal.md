## Why

DEV-2804 pins sqlglot to `>=30.20,<30.21`, so a user on a newer sqlglot cannot install SLayer beside it. Releases
30.21–30.41 change emitted SQL on eight dialects and how SLayer reads five kinds of parsed text, some of them silently
wrong: a list comprehension's variable is qualified as a field, a BigQuery running total loses `NULLS LAST`, a Trino
typed literal is cast to `TIMESTAMP(0)`.

## What Changes

- The sqlglot range becomes `>=30.20` with no upper bound; `poetry.lock` pins the newest release.
- SLayer renders the same SQL and reads every text the same on every release the range allows: each construct
  sqlglot renders differently inside the range is pinned in `slayer/sql/dialects/` to a form verified on its Tier-1
  database, and each reader of a parsed tree accepts every shape sqlglot produces in the range.
- Postgres `TABLE t` is refused by the SQL client on every release.
- `latest-deps.yml` gains a floor leg (the full unit suite at the `pyproject.toml` floor) and a `workflow_dispatch`
  input that runs the suite on one release or on every release in range.
- The nightly `sqlglot-latest` job and SLayer's handling of `AGG` parsed as a generic call are removed: every release
  in range parses `AGG` as `exp.Agg`.
- `architecture/system.arc42.md` §3 gains principle 18, one behaviour per SLayer version.

## Capabilities

### New Capabilities
- `compatibility/sqlglot-releases`: the supported sqlglot range, SQL and readings that do not depend on the release,
  and the CI runs that prove the range.

### Modified Capabilities
- `models/semantic-model-documents`: the validity-check requirement is removed and re-added as "SLayer's validity
  check agrees with upstream's validator", without its scenario checking two parse shapes of `AGG`.

## Impact

- `pyproject.toml`, `poetry.lock`.
- `slayer/sql/dialects/` (bigquery, clickhouse, mysql, oracle, snowflake, trino, tsql, base, `__init__`),
  `slayer/sql/root_scope.py`, `slayer/database/client.py`, `slayer/engine/param_binding.py`, `slayer/facade/`,
  `slayer/core/ossie_validity.py`, and the readers each R-row's cause leads to.
- `.github/workflows/latest-deps.yml`, `nightly.yml`, `ci.yml`, `README.md`; `tests/test_ci_workflows.py`,
  `tests/test_ossie_schema_drift.py`, `tests/_dev2394_fixtures.py`, `tests/test_dev2394_*.py`.
- Integration suites of MySQL, Snowflake, ClickHouse, SQL Server, BigQuery, Trino and Oracle.
- `architecture/system.arc42.md`.
