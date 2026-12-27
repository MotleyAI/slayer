## 1. Probe and tests (pr-tests)

- [x] 1.1 Probe each Tier-1 database's default text equality (case, accents, trailing spaces) on testcontainers /
      local engines (SQLite, DuckDB, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Oracle, Spark;
      Snowflake/BigQuery/Redshift/MotherDuck from their documented defaults where no live instance is reachable);
      record the outcome in design.md decision 1 only with the user's OK if it differs from the plan; verify: probe
      output cited in the tasks note
      Probe 2026-12-27 (live, default collations): MySQL 8.4/9 fold case and accents, not trailing spaces (NO PAD);
      MariaDB 11.8 folds all three; SQL Server 2025 folds case and trailing spaces, not accents; SQLite, DuckDB,
      Postgres 16, ClickHouse 26.12, Oracle 23, Trino 483, Presto 0.300, Spark 3.5/4.0 compare exactly; Snowflake,
      BigQuery, Redshift, MotherDuck exact by their docs. Within decision 1 (over-folding only suppresses): unchanged.
- [x] 1.2 Unit tests for every `queries/string-matching` scenario of this change, on DuckDB/SQLite engines (the
      MySQL scenario via the dialect table at bind level plus a point integration test); verify: they fail before
      the implementation
- [x] 1.3 Unit tests for every `models/sample-profiling` scenario of this change (no profiling query at execution;
      policy engine never reads persisted samples; reads its own; read-only storage); verify: they fail
- [x] 1.4 Tests for the codex folds: variables and number-like text literals, a literal on the left side, a pruned
      stage never warns, a stage-boundary field, inferred vs explicit population identical, a cache hit recomputing
      after the samples change, a variable-bound and a query-backed dataset's cache key, list-element forms and a
      complete empty list; verify: they fail
- [x] 1.5 Surface tests: the warning round-trips REST and the Python client (`AnySlayerWarning`), appears in MCP
      json/csv/markdown output and CLI stderr, and is raised as `SlayerAbsentValueWarning`; verify: they fail

## 2. Caller-visible samples (pr-implement)

- [x] 2.1 Add a cache-only read of caller-visible samples to `engine/profiling.py`, sharing `_served_from_cache` and
      the cache-key helper; verify 1.3's tests
- [x] 2.2 Have the query engine replace each loaded dataset by a copy carrying exactly the caller-visible samples,
      as each dataset is read from storage, before its unknown field types are resolved; verify 1.3 and the
      cache-key tests of 1.4

## 3. The check (pr-implement)

- [x] 3.1 Add `AbsentValueWarning` (`kind: absent_value`), its `UserWarning` twin and its `AnySlayerWarning` entry
      in `core/warnings.py`; verify 1.5's round-trip tests
- [x] 3.2 Add the per-database default text-equality table (ask first if `la-arch-check` needs a new arrow for
      its location); verify the case-insensitive scenario
- [x] 3.3 Implement the check over the final bound keys in `bind_query_inputs` (after every coercion): plain
      row-phase TEXT field or list-element operands, complete lists, folded and close-match suggestion, negation
      wording, one per (field, value); carry it PreboundQuery → PlannedQuery → response from emitted plans only;
      verify 1.2 and 1.4
- [x] 3.4 Restate each warning's place at the statement part in `execute_slayer_sql` through `Conversion.written`;
      verify the SQL scenario

## 4. Docs and gates (pr-implement)

- [x] 4.1 Add the `absent_value` row to the warnings table in `docs/concepts/queries.md` and one Worth-knowing bullet
      to `docs/concepts/filters.md`; verify `tests/test_docs_guards.py`
- [x] 4.2 Run the local test scope, `ruff`, `basedpyright` (no new errors vs baseline) and the enforcement bundle
      (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`); verify all green
