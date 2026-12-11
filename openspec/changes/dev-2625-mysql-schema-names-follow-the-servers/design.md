## Context

See proposal.md for the motivation. Live probes (MySQL 8.0.46 with `lower_case_table_names` 0 and 1, SQL Server 2022, Trino 483, ClickHouse 24, DuckDB, SQLite, Snowflake, BigQuery) fixed each database's name equality as `models/table-names` lists it; the comparison keys follow them: SQLite and DuckDB keep `Ä` ≠ `ä` (ASCII only); MySQL and Trino make `Ä` = `ä` but keep `ß` ≠ `SS` (Unicode lower-casing); SQL Server under a case-insensitive collation, BigQuery case-insensitive datasets and Snowflake with `QUOTED_IDENTIFIERS_IGNORE_CASE` make `straße` = `STRASSE` (full case folding). SQL Server compares database names by the server's collation even inside a database of another collation.

Today live names are compared in several places that must agree by hand, none asking the database: `SchemaContext`'s identity keys (`identity`, `table_identity`, `catalog_key`), `is_system_schema` / `is_system_catalog`, `schema_names._is_current`, drift's listing keys (`_live_object_keys`), ingestion's `_sql_table_identity`, `_qualifier_repair_allowed`, `_schema_key` and the FK `table_set` / self-reference checks, and `schema_names.same_live_name` behind `listing_has` (the base and Oracle `reflect_schema_exists`), which ignores case for unquoted names on every database. This breaks `architecture/system.arc42.md` §3.15 (One schema identity).

Principles that apply: system §3.4 (statements built as sqlglot AST), §3.5 (async-first), §3.6 (Pydantic), §3.15 (amended below); database §3.1 (one database door — the read goes through the client), §3.5 (one request per statement — this is one metadata read per operation, not per statement), §3.7 (read-only datasources); sql §3.2 (dialect facts live in `dialects/`); live_schema §3.1 (idempotent, additive re-ingest).

## Goals / Non-Goals

**Goals:**
- One name equality per connection, read from the database, and every comparison of live names keyed by it.
- No behaviour change on a database that compares names exactly, or when the equality cannot be read.

**Non-Goals:**
- SQL Server kana-type and width insensitivity: compared exactly.
- Tier-2 dialects (Databricks, Spark, Presto, Athena, Redshift, …): compared exactly, as today.
- Internal-table pattern matching (`_dlt_`, `_airbyte_`, …): it matches names against fixed vendor patterns, not one live name against another.
- Column-name comparison: independent of these settings.

## Decisions

1. **Scope: every Tier-1 database, not only MySQL** (user). The same cause and the same code; only the per-database facts differ. The issue title stays (retitling changes the branch name); the issue body records the scope.
2. **Built on DEV-2615's per-dialect system schemas** after it merged (user).
3. **Snowflake's `QUOTED_IDENTIFIERS_IGNORE_CASE` and BigQuery's `is_case_insensitive` datasets are covered** (user).
4. **SQL Server follows case and accents; kana type and width compare exactly** (user). Width needs NFKC, which also merges characters SQL Server keeps apart (`ﬁ`/`fi`), so it could wrongly merge two objects.
5. **arc42 §3.15 amendment** (user, approved wording): the principle gains "; live names are compared only by the database's own name equality", so it reads: "**One schema identity**: a schema travels as its catalog and name, never as text joining them; every schema spelling a user types or SLayer prints is read and written by SLayer's identifier rule; live names are compared only by the database's own name equality. [enforced: test:tests/test_law_one_schema_identity.py]". The law test gains case-differing round trips on DuckDB and SQLite and a source check that the retired comparisons are gone.
6. **One name equality per connection, used by every comparison of live names** (default — the structural fix): the side comparisons listed under Context are retired or routed through it, rather than patching the MySQL instance.
7. **A new client-contract read, `name_equality()`, read fresh on every `SchemaContext.read`** (default; the issue anticipated a new client read). Not a `ServerProfile` field: that profile is cached per engine, while Snowflake's parameter can change and a flagged BigQuery dataset can be created at any time. A dialect hook `reflect_name_equality(connection, inspector)` returns the dialect's static value by default; MySQL reads `@@lower_case_table_names`; SQL Server reads `COLLATIONPROPERTY(…, 'ComparisonStyle')` for the server and for the current database's catalog collation (`sys.databases.catalog_collation_type_desc`, else the database collation); Snowflake reads its session parameter; BigQuery reads which datasets are case-insensitive in one metadata read.
8. **An unknown or unreadable equality compares exactly** (default): today's behaviour, so nothing regresses.
9. **Comparison keys per probe** (default): `ascii` (SQLite, DuckDB), `lower` (MySQL 1/2, Trino), `fold` (SQL Server case-insensitive, BigQuery flagged datasets, Snowflake with the parameter); SQL Server accent-insensitive collations also strip combining marks after NFD.
10. **Tier-2 dialects stay exact** (default, follows decision 1): no live environment to confirm their facts against.
11. **Keys apply to denoted names** (codex, clarification): a name is first read by SLayer's identifier rule (quotes and the dialect's folding), then keyed, so Snowflake's default keeps `"foo"` and `foo` apart while its parameter makes them one, as the server does. The current-catalog comparison uses the catalog-level rule.
12. **BigQuery's flagged datasets come from one read; unreadable → exact** (codex): no per-dataset fallback probe.
13. **SQL Server accent stripping is a deliberate approximation** (codex): NFD plus removing combining marks matches SQL Server's accent-insensitive collations for Latin scripts, not every linguistic rule; a test pins `Apfel` = `Äpfel` under `Latin1_General_CI_AI`.
14. **Catalog comparisons use the catalog-level equality** (codex): `catalog_key`, `_reachable`, `schema_names._is_current` and the system-catalog check, including DuckDB attached catalogs and SQL Server database names.
15. **Every dialect's schema-existence check takes the connection's equality** (codex): the base and Oracle `reflect_schema_exists`; `same_live_name` is removed.
16. **Drift's listing keys, qualifier repair and FK binding use the context's keys** (codex): `_live_object_keys`, `_qualifier_repair_allowed`, the FK `table_set` membership and self-reference checks, and `_schema_key`; FK binding uses keyed schema and table indexes.
17. **The equality is one of the drift snapshot's facts** (codex, clarification): query-time attribution reuses it with the snapshot's other live facts for the existing bounded time; no extra invalidation.
18. **Every name-equality probe is a read built as sqlglot AST, through the metadata path** (codex): a failure other than unreachable/refused credentials recovers the connection and reports exact; no session state is changed (Snowflake's parameter is read, never set).
19. **`name_equality()` joins the `SqlClient` Protocol and the contract docs** (codex): nothing in SLayer checks `isinstance(…, SqlClient)`; a client predating the method is read through a tolerant helper (like `schema_locations_of`) as exact; `DelegatingSqlClient` forwards it; conformance reports a result.
20. **A system schema name in an attached DuckDB user catalog is a user schema** (codex): pinned by a scenario.
21. rejected (codex): "keys from folding the denoted string equate quoted and unquoted Snowflake names" — under Snowflake's default rule the key is exact, so `"foo"` and `foo` stay distinct; with the parameter on, the server itself makes them equal (decision 11).
22. rejected (codex): "invalidate the drift snapshot when the equality changes" — `models/schema-drift` already allows reusing live facts for a bounded time; the equality is one of them (decision 17).

## Risks / Trade-offs

- [SQL Server accent stripping approximates linguistic collations] → limited to Latin scripts in tests; kana and width compare exactly (decisions 4, 13).
- [A new client-contract method] → custom clients predating it compare exactly, as before (decision 19).
- [One extra metadata read per ingest, drift check or attribution snapshot] → one statement, beside the default-schema and current-catalog reads the context already makes.
- [MySQL `lower_case_table_names=2` cannot run on Linux] → the server only supports it on case-insensitive file systems; covered by a unit test with a faked reading.
