## Why

DEV-2673 made Spark behave like a Tier-1 database and pass the live suite every Tier-1 database runs, on
Spark 3.5 and on the newest Spark 4. Spark is still listed as Tier 2: the Tier-1 engine list the test
matrices read omits it, the Ossie compliance gate has no Spark provider, and the docs and specs name twelve
Tier-1 databases. This change declares Spark Tier 1.

## What Changes

- `spark` joins the Tier-1 engine list the test matrices read. Every gate cell declares a state for it;
  all are `pass`.
- The Ossie compliance gate gets a Spark provider and passes on `apache/spark:3.5.10` and
  `apache/spark:4.3.0`.
- The nightly Ossie workflow runs the gate on Spark, one job per version. A version that cannot start
  fails the run.
- The compliance page names thirteen Tier-1 databases and lists Spark's counts (Layer 1: 229 pass;
  Layer 2 query cases: 62 pass).
- The docs list Spark in the Tier-1 table. Databricks stays Tier 2.
- Every spec that names the Tier-1 databases names Spark.
- A list's elements read under a join-based forced filter no longer fail on Spark: Spark and Databricks
  expand a list with the generator in the SELECT list, so the statement holds no table function for the
  forced-filter rewrite to refuse.
- `queries/list-children` names Spark and Presto among the native-list databases.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `compatibility/ossie-compliance`: Spark is a Tier-1 database; the gate runs on it on two versions,
  nightly; the page names thirteen databases.
- `queries/scalar-functions`: the Tier-1 list names Spark.
- `queries/time-points`: the Tier-1 list names Spark.
- `queries/window-functions`: the window matrix runs on Spark.
- `queries/date-functions`: the Tier-1 list names Spark.
- `aggregations/distinct-and-percentiles`: the Tier-1 list names Spark.
- `sql/forced-filters`: a list's elements are scoped under a join ruleset on Spark.
- `queries/list-children`: the native-list databases include Presto and Spark.

## Impact

- `slayer/sql/dialects/spark.py`: the list relation (Databricks inherits it).
- `tests/_ossie_gate.py`, `tests/_ossie_gate_fixtures.py`, `tests/integration/_ossie_gate_servers.py`,
  `tests/integration/test_integration_ossie_gate.py`: the Spark engine, its seed SQL and its provider.
- `tests/integration/_spark_container.py` (new): the images and the Thrift-server container, shared with
  `tests/integration/test_integration_spark.py`.
- About twenty existing test modules and three golden files that read the Tier-1 list: aligned
  (design.md, decision 9).
- `.github/workflows/ossie-compliance.yml`, `.github/actions/engine-setup/action.yml`,
  `.github/workflows/README.md`.
- `docs/interfaces/ossie-compliance.md`, `docs/database-support.md`, `docs/configuration/datasources.md`,
  `docs/concepts/time.md`.
- Existing Spark users: the SQL of a query reading a list's elements changes shape; its rows do not.
- No architecture model or arc42 edit. No new dependency.
