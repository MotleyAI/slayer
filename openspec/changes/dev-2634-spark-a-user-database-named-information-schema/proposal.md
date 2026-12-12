## Why

On Spark, a user database named `information_schema` is excluded as a system schema, so its tables are never ingested or drift-checked and an explicit request for it is skipped. Spark 3.5.3 reserves no such name. Spark's name facts in SLayer were assigned by analogy and never probed: Spark also folds database and table names to lower case, yet SLayer compares them exactly, so a request in another case (`SLAYER`, `INFORMATION_SCHEMA`) fails to find a schema Spark itself resolves.

## What Changes

- Spark declares no system schema: `information_schema` is an ordinary user database there, ingested and drift-checked like any other.
- Spark compares database and table names after lower-casing: a requested, persisted or stored spelling in another case names the listed schema or table, and is ingested under the listed spelling.
- Spark's table-existence check compares listed table names by that equality.
- `docs/database-support.md` "How names compare" lists Spark.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/ingest-scope`: Spark is removed from the databases whose system schema is `information_schema`; Spark has none.
- `models/table-names`: Spark gets its own name equality (database and table names compared after Unicode lower-casing) instead of "exact".

## Impact

- `slayer/sql/dialects/spark.py` (`SparkDialect` facts and table existence).
- Tests: `tests/test_system_schemas.py`, `tests/test_schema_scope.py`, `tests/test_name_equality.py`, `tests/integration/test_integration_spark.py`.
- Docs: `docs/database-support.md`.
