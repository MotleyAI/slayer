## Context

System schemas and name equality are per-dialect facts on `SqlDialect` (`system_schemas`, `system_schemas_any_case`, `system_schema_prefixes`, `name_equality`), read through one matcher by ingest scope, drift scope and every live-name comparison (archived change `dev-2615-clickhouse-all-schemas-ingests-the-servers-own`). `SparkDialect` declares `system_schemas_any_case = {"information_schema"}` and inherits the base's exact `name_equality`; neither was probed. Table existence (`SqlDialect.reflect_table_exists`) delegates to the Inspector's `has_table`; impyla's implementation is a Python `table_name in get_table_names(schema)`, so it compares exactly.

The mechanism is already one code path; the defect is local to Spark's facts. Applicable principles: `python.sql` P2 (dialect quirks live only in `dialects/`) and `system` P15 (one schema identity; live names compared only by the database's own name equality). No arc42 or model edit; `models` is a cross-cutting spec already mapped in `architecture/index.yaml`.

Probe facts (`apache/spark:3.5.3`, the image the Spark integration suite uses, 2026-12-12):
- `SHOW DATABASES` lists only `default`.
- `CREATE DATABASE INFORMATION_SCHEMA` creates `information_schema`; a table in it holds data; `SHOW TABLES IN Information_Schema` and `SELECT * FROM INFORMATION_SCHEMA.t` read it.
- ``CREATE DATABASE `Sales` `` creates `sales`; `CREATE TABLE sales.T1` creates `t1`; ``SHOW TABLES IN `SALES` `` reads it. Quoting does not keep case.
- Database and table names are limited to `[A-Za-z0-9_]` (`` `ÄRA` `` refused).
- `CREATE DATABASE global_temp` is refused ("a system preserved database"); `global_temp` is never in `SHOW DATABASES`, and `spark.sql.globalTempDatabase` renames it.
- Control, `prestodb/presto:0.300`: `information_schema` is listed and `CREATE SCHEMA memory.information_schema` is refused (already exists).

## Goals / Non-Goals

**Goals:**
- Spark declares no system schema.
- Spark compares database and table names after lower-casing, everywhere live names are compared, table existence included.
- The Spark integration suite pins both facts live.

**Non-Goals:**
- `global_temp` is not excluded (Decision 2).
- Databricks, Athena and BigQuery facts are unchanged: no live environment to probe them.
- Spark's catalog-level equality stays exact.
- `identifier_folding` stays `"none"` for Spark, as on Trino.

## Decisions

1. **Spark's name equality is in scope.** Options: fix it here, or a separate issue with this change's scenarios limited to lower-case spellings. Taken: here. Same cause (Spark's name facts never probed), and without it an upper-case request moves from "skipped" to "not found" instead of reaching the database Spark resolves. (user)
2. **`global_temp` is not a Spark system schema.** Options: exclude by name, or not. Taken: not. The name is renamable by `spark.sql.globalTempDatabase`, so a by-name rule breaks the spec's "only when the database itself resolves its name to one"; it is never listed under `all_schemas`; it holds views users created. (default)
3. **Rule `lower` (Unicode lower-casing), not `ascii`.** Spark lower-cases with `Locale.ROOT` and its names are ASCII-only, so the two agree in practice; `lower` matches Spark's own rule and Trino's entry. (default)
4. **Catalogs compare exactly.** A Spark datasource carries no catalog, and Spark's v2 catalog-name comparison was not probed. (default)
5. **The sibling `information_schema` entries stay.** Presto probed and confirmed; Athena, Databricks and BigQuery have no live environment. (default)
6. **The existing test `tests/test_schema_scope.py` that pins Spark's `information_schema` candidates is aligned**: Spark's row becomes empty. (codex)
7. **Spark's table existence compares by its name equality.** `SparkDialect.reflect_table_exists` lists the schema's tables through the Inspector and compares by `name_equality`'s table key, instead of impyla's exact `in`. A unit test with a fake Inspector pins `ORDERS` found against listed `orders` and an absent name not found; the integration suite checks `SLAYER.ORDERS` live. (codex)
8. **Fake-Inspector tests for every inherited Spark reflection hook (objects, columns, keys, comments)** — rejected (codex): ingestion always reflects through the listed (lower-case) spelling, and those calls reach Spark, which resolves names itself; a fake Inspector would only restate an assumption about impyla. Folded instead: the integration scenario asserts the ingested dataset's columns and types, so real reflection gates it. (codex)

## Risks / Trade-offs

- [A Spark catalog other than the Hive metastore could keep database-name case] → the Thrift server (SLayer's only Spark connection) uses the Hive metastore, which stores names lower-case; the integration suite runs against it.
- [`information_schema` as an unquoted qualifier could be special-cased by sqlglot or by a SLayer reader] → the integration scenario runs ingest, a query and `validate_datasets` on it end to end.
