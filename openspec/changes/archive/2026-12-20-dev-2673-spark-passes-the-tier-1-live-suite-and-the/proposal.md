## Why

Spark is a Tier-2 database: it translates ten portable functions, refuses lists, time of day and zone
conversion, and its live suite is a connection smoke test. Three of its behaviours are silently wrong
rather than refused: `median` and `percentile` are approximate, day and sub-day time buckets are NULL,
and the statement timeout is never enforced. DEV-2673 brings Spark to Tier-1 behaviour, proven by the
live suite every Tier-1 database runs.

The issue is delivered in two changes. This one makes Spark behave like Tier 1. DEV-2676 declares it
Tier 1: the Tier-1 engine list the test matrices read, the Ossie compliance gate provider and its
workflow entry, the compliance page, the Tier-1 docs table and the specs' Tier-1 lists.

## What Changes

- Spark and Databricks share one dialect family, as Trino and Presto do. Databricks gains every
  SQL-level translation below, tested by emission only.
- Spark and Databricks translate the whole portable library, including the regex and JSON functions
  and `TRY_CAST`.
- Spark and Databricks run list fields, the list functions, array literals and casts, grouping by a
  list, `collect`, and `ARRAY_AGG` with SQL's meaning (NULL elements kept, which Spark's own
  `array_agg` drops).
- Decimals are exact on Spark and Databricks, a rounded quotient included; `/`, `round` and `trunc`
  follow the Tier-1 numeric semantics, a digits argument read from a column included.
- `median` and `percentile` are exact on Spark and Databricks. `percentile_disc` returns an observed
  value of any ordered type. `percentile_approx` uses the database's approximate percentile.
- `MEDIAN` and `PERCENTILE_CONT` under `OVER` run on Spark and Databricks.
- Time buckets, date parts, `date_diff`, `date_add` and integer sequences return the values every
  Tier-1 database returns.
- Spark holds a time of day as canonical text. Databricks keeps refusing it.
- Zone conversion renders on Spark, and a Spark `TIMESTAMP` column ingests as an instant; a stored
  field keeps its stored type, as the frozen stored format requires, and still converts as an
  instant. Databricks keeps refusing a conversion.
- Spark enforces the statement timeout.
- Spark's SQL is valid with ANSI mode on or off, on Spark 3.5 and on Spark 4. SLayer sets no session
  option other than the statement timeout and never reads Spark's version.
- Spark's live suite runs every check the Tier-1 suites run, on Spark 3.5 and on the newest Spark 4.
- The Spark workflow stays nightly on main and by hand. It runs both versions, and an environment
  skip fails the run.
- The docs state what Spark and Databricks now translate. Spark stays listed as Tier 2 until
  DEV-2676.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/scalar-functions`: Spark and Databricks translate the whole portable library; Spark's SQL
  holds under both ANSI settings; Spark divides and rounds as every Tier-1 dialect does.
- `aggregations/array-agg`: `ARRAY_AGG` runs on Spark and Databricks.
- `queries/exact-decimals`: decimals are exact on Spark and Databricks.
- `models/list-columns`: Spark and Databricks leave the databases that reject list constructs.
- `aggregations/collect`: `collect` runs on Spark and Databricks.
- `queries/list-functions`: the list functions have their one meaning on Spark.
- `queries/time-of-day`: Spark holds a time of day as text.
- `queries/time-zones`: zone conversion renders on Spark; a Spark `TIMESTAMP` is an instant.
- `queries/date-functions`: the date functions agree on Spark and Databricks.
- `aggregations/distinct-and-percentiles`: percentiles are exact on Spark and Databricks.
- `queries/window-functions`: Spark runs the required windows and the windowed median and percentile.
- `database/execution`: Spark enforces the statement timeout; its live suite runs on two versions.

## Impact

- `slayer/sql/dialects/spark.py`, `slayer/sql/dialects/databricks.py`: the shared family and each
  dialect's own settings.
- `slayer/sql/reserved_keywords.py`: Spark's reserved words.
- `slayer/engine/query_engine.py`, `slayer/engine/response_meta.py`: the list columns' element types reach two
  new dialect hooks (the executed statement, the list cells); `slayer/database/engine_factory.py`: the statement
  timeout listener.
- `tests/integration/test_integration_spark.py` and about 15 shared fixture modules that gain Spark
  seeding.
- `tests/test_dev2169_dialect_library_support.py`, `tests/dialects/test_time_of_day_emission.py`,
  `tests/golden/dev1934_dialect_hooks.json`, `tests/_array_agg_fixtures.py` (`REFUSING_DATABASES`):
  aligned with the new behaviour (approved).
- `tests/_exact_decimal_fixtures.py`, `tests/_array_agg_fixtures.py`: gain Spark seeding.
- `.github/workflows/integration-spark.yml`, `.github/workflows/README.md`.
- `docs/database-support.md`, `docs/configuration/datasources.md`, `docs/concepts/time.md`,
  `docs/upgrading/2.0.md`.
- Existing Spark users: a `TIMESTAMP` column re-ingests as `DateTimeTz` (a stored field keeps
  `DateTime` until then, and needs no storage upgrade); `median` and `percentile`
  change from approximate to exact; day and sub-day buckets change from NULL to their value.
- No architecture model or arc42 edit. No new dependency.
