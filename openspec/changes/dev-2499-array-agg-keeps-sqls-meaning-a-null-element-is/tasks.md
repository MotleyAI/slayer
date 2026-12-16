## 1. Tests (pr-tests)

- [x] 1.1 Values on DuckDB in-process, per `aggregations/array-agg` (the spec's `orders` rows): DISTINCT, plain, `ORDER BY` another key, default and explicit NULL placement, `FILTER` (excluded row vs NULL input), a group with no filtered rows, the whole table with no rows. Unordered lists are compared as multisets. Verify: the tests fail before implementation.
- [x] 1.2 The same value matrix on Postgres (`pytest-postgresql`, a unit test), and in the Trino, Presto and Snowflake integration suites. Snowflake also covers `[NULL]`, `[1, NULL]`, a row excluded by `FILTER`, and zero rows through the decoder (design decision 22).
- [x] 1.3 Typed refusals:
  - by emission: ClickHouse, BigQuery, SQLite and MySQL, with the error naming `ARRAY_AGG`, the database and `collect(x)`;
  - DISTINCT with an `ORDER BY` key other than its argument;
  - `OVER`, a dimension, a list input;
  - `SUM(x ORDER BY y)` as a syntax error.
- [x] 1.4 List use: `length` and `contains` over the result, a later stage reading it as a list column, and MCP JSON output with a `null` element and a `null` list.
- [x] 1.5 Library growth: a model's own `array_agg` keeps answering in its model (SQLite, stored by the previous release).
- [x] 1.6 Strict conformance: `ossie-l3` filters and `ossie-l2` statement expressions refuse plain, DISTINCT, `ORDER BY`, `FILTER` and `OVER` forms, and default document validity admits `ARRAY_AGG` in portable `sql`.
- [x] 1.7 Functional form: `array_agg(distinct status)` differs from `collect(status)` as the spec scenario states, and `collect` is unchanged.
- [x] 1.8 Documents: a freshly imported document's metric (portable `sql`), and an `ANSI_SQL`-only metric, return SQL's value on DuckDB, and fail at plan time on SQLite.
- [x] 1.9 Stored upgrade (`models/stored-upgrade` › Stored ARRAY_AGG(DISTINCT) keeps collect's meaning):
  - 2.3.0-stored dataset metrics, filters and `source_queries` stages, saved queries (nested stages), and memories keep `collect`'s values, warn on load, and are stored as `collect(x)` after `slayer storage upgrade`;
  - a custom aggregation formula holding `ARRAY_AGG(DISTINCT {value})` is left as written and keeps its value;
  - documents (dataset field, dataset metric, model-scoped metric, `ANSI_SQL` / `OSSIE_SQL_2026` entries) keep their core text byte for byte and gain a minimal fingerprinted override;
  - after the upgrade, a reload emits no warning and an unchanged re-save is byte-identical;
  - the first document write (a save, an import) persists every override and stamps the datasource, the written entities keeping SQL's meaning; a datasource config save stamps nothing;
  - a re-import takes SQL's meaning;
  - a core text edited elsewhere drops the override.
- [x] 1.10 Importers: Cube `ARRAY_AGG` plain, DISTINCT, `ORDER BY` and `FILTER` forms import as themselves and match the source's value (NULL elements included). Several operands, `IGNORE NULLS`, `LIMIT`, a foreign DISTINCT order key, and any `ARRAY_AGG` on a ClickHouse datasource are dropped with a report. dbt is not covered: its measures take `agg` from a fixed set and `expr` is row-level, so no dbt input reaches the `ARRAY_AGG` mapping. On Snowflake, `ARRAY_AGG(DISTINCT x)` imports as `collect(x)`, and plain and ordered forms are dropped with a report. A DESC key without `NULLS` on DuckDB imports with `NULLS LAST` and keeps the source's order.
- [x] 1.11 Export: dataset and model-scoped `ARRAY_AGG` metrics on Snowflake and DuckDB export with no `sql` and one `ANSI_SQL` entry, never a datasource-dialect entry, and the DuckDB round trip keeps SQL's value. An `ARRAY_AGG` that also needs a dialect entry is SLayer-only. `collect` stays extension-only.
- [x] 1.12 Align the tests that pin the interim reading (approved under the Q1 ruling): `tests/test_dev2461_importer_fidelity.py`'s NULL-dropping and `[]` expectations, and every `array_agg(distinct)` = `collect` equality test (find them with `grep -rn "array_agg" tests/`).

## 2. Grammar and core

- [x] 2.1 `AggCall` gains `distinct` and `order` (ordered keys with direction and NULL placement). The grammar accepts an in-call `ORDER BY` for `array_agg` only. `_DISTINCT_CALLS` no longer maps `array_agg` to `collect`, and DISTINCT validation refuses foreign order keys. Canonical rendering round-trips. Verify: tests 1.1, 1.3 and 1.7 pass.
- [x] 2.2 Register `array_agg` as a built-in list-valued aggregation: empty value NULL, list result typing, list-input and dimension refusal, `OVER` refusal, default allowed aggregations wherever `collect` is, GraphQL/schema metadata, and composition paths. It yields to a model's own `array_agg` (storage P3.2). Verify: tests 1.4 and 1.5 pass.
- [x] 2.3 Strict conformance: `array_agg` is refused as not an `OSSIE_SQL_2026` function in `ossie_conformance`. Verify: test 1.6 passes.

## 3. SQL emission

- [x] 3.1 Add the `build_array_agg(value, element, distinct, order, mask)` dialect hook. The base default refuses with the typed error naming `collect(x)`; `build_collect` is untouched. Route `render_aggregate` and the refusal probing through it. Verify: test 1.3 passes.
- [x] 3.2 FILTER on `ARRAY_AGG` excludes rows: the builder receives the mask (no value masking), on the re-aggregation and composition paths too. Verify: the FILTER cases of test 1.1 pass.
- [x] 3.3 Native emission on DuckDB, Postgres, Trino and the Presto family, with explicit NULL placement where the native default differs (Ossie's window rule). Verify: tests 1.1 and 1.2 pass.
- [x] 3.4 Snowflake rewrite (design decision 12): JSON-null wrap inside the mask `CASE`, ordering through `WITHIN GROUP`, and the `IFF(COUNT_IF(mask) = 0, NULL, …)` guard. Check that `WITHIN GROUP (ORDER BY x)` with DISTINCT over the wrapped variant orders as the spec requires. Verify: the Snowflake part of test 1.2 passes live.
- [x] 3.5 Explicit refusal on ClickHouse and BigQuery, which override `build_collect` but must not inherit `build_array_agg` support. Verify: test 1.3 passes.

## 4. Importers and export

- [x] 4.1 Replace `_collect_ref` in `slayer/importers/aggregates.py` with an `ARRAY_AGG` mapping (sqlglot's in-call `ORDER BY`, DISTINCT key validation, a FILTER mask), reported refusals for unsupported shapes, and a database-refusal probe for `array_agg`. Verify: test 1.10 passes.
- [x] 4.2 Export: any `ARRAY_AGG` node makes a rendering non-portable and exports as one `ANSI_SQL` entry in standard SQL (`slayer/storage/ossie_render.py`). Combined with a dialect-only construct, the measure is SLayer-only. Verify: test 1.11 passes.

## 5. Stored upgrade

- [x] 5.1 One shared recursive rewrite of stored Mode B text (`ARRAY_AGG(DISTINCT x)` in any case → `collect(x)`), applied only to stored text.
- [x] 5.2 New `SlayerModel` / `SlayerQuery` / `Memory` versions in `slayer/storage/migrations.py` apply 5.1 to every native location (fields, metrics, filters, `source_queries` stages, saved-query stages, memory queries). Verify: the native part of test 1.9 passes.
- [x] 5.3 Datasource-gated document upgrade: before writing it, check main for DEV-2663. Gate on "below this upgrade's `DatasourceConfig` version" (6 if DEV-2663 has merged; otherwise the next free version, and message the DEV-2663 session to renumber).
  - Rewrite SLAYER-held text in place.
  - Hold a minimal, fingerprinted `collect` override for each core expression (fields: `FieldPayload.field.expression`; dataset and model-scoped metrics: `MetricPayload` in the frozen `{dataset, metric}` shape).
  - Use DEV-2452's fingerprint version 2 if it has landed.
  - Warn on load. `slayer storage upgrade` and the first document write persist and stamp.

  Verify: the document part of test 1.9 passes.
- [x] 5.4 Load path honouring a model-scoped core metric's `MetricPayload` override, with a fingerprint mismatch dropping it. Verify: the model-scoped and edited-elsewhere cases of test 1.9 pass.
- [x] 5.5 Document writes: the first one persists every held reading and stamps, the written entities fresh; a datasource config save never stamps. Verify: the ordinary-save case of test 1.9 passes.

## 6. Docs and release

- [x] 6.1 `docs/osi/osi_import.md`: replace the interim `ARRAY_AGG(DISTINCT x)` sentence with SQL's meaning, the upgrade of stored documents, and how re-import drops the override.
- [x] 6.2 Aggregation docs: the functional-form page (no more `array_agg(distinct)` = `collect`), and an `ARRAY_AGG` section beside `collect` stating the differences and database support. `docs/osi/osi_export.md`: the `ANSI_SQL` entry. Add any new page to `zensical.toml`'s nav.
- [x] 6.3 Release note (the meaning change for fresh text, and the ClickHouse / BigQuery refusal) in the PR description and commit message; release notes are never staged.

## 7. Gates

- [x] 7.1 `openspec validate dev-2499-array-agg-keeps-sqls-meaning-a-null-element-is --strict`, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check`, and the local test scope pass.
- [ ] 7.2 Before merge: if DEV-2452 merged first, reconcile `models/stored-upgrade` › "Stored documents in an earlier form SLayer wrote upgrade" with its text.
