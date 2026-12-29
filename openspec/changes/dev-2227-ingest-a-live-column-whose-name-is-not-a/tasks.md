## 1. Probes (before tests)

- [x] 1.1 Snowflake (credentials) and Oracle (testcontainers): create columns unquoted `A$B`, `FOO`, quoted `"foo"`, `"c$d"`, `"Unit Price"`; record what SQLAlchemy reports (name, quoted flag) and which spellings read each column; verify by recording the outcomes in a tracker handoff comment
- [x] 1.2 BigQuery (`motley-test` via ADC): a table with `addr STRUCT<city STRING>` (and a dotted column if BigQuery allows one); record how reflection reports the subfield; verify the outcome is recorded in the handoff comment

## 2. Failing tests (pr-tests)

- [x] 2.1 Unit tests for every scenario of `specs/models/field-expressions` on DuckDB, SQLite and Postgres (pytest-postgresql), SQL-generation tests for MySQL, SQL Server and BigQuery; verify each fails on main for the reason the scenario names, except the pins of behaviour main already gets right
- [x] 2.2 Integration tests for the Snowflake/Oracle dollar, twin and lone-quoted scenarios and the BigQuery STRUCT scenario; verify they fail on main, except the pins of behaviour main already gets right
- [x] 2.3 Tests for `specs/models/stored-format` (spelling, round trip byte-identical, earlier-release files) and `specs/models/schema-drift` (dropped twin, non-plain names); verify they fail on main, except the pins of behaviour main already gets right
- [x] 2.4 Guard test: no production code under `slayer/` falls back from a field's definition text to its name as SQL (`definition_sql or …`); verify it fails on main naming the current sites
- [x] 2.5 Ask approval to align `tests/test_table_names.py::test_ingested_quoted_column_reads_itself_exactly` (expects `("bar", "bar", …)`; the plan gives `bar` no expression); verify the approval is recorded before editing it

## 3. One column spelling

- [x] 3.1 The column a field's name denotes on a dialect in `core.models` (`DatasetField.column` / `running_sql`, the dialect passed in, no new runtime arrow) and its Ossie spelling in `sql.naming` (bare when a plain, unreserved name, else double-quoted with `""`); verify `la-arch-check` passes
- [x] 3.2 Replace every `definition_sql or name` fallback (`sql/generator.py`, `sql/field_expansion.py`, `engine/query_engine.py`, `engine/unknown_types.py`, `inspect/dataset_render.py`, `dbt/converter.py`, `ir/planned.py`) with the accessor; verify the position scenarios and the guard test pass

## 4. Writers and loader

- [x] 4.1 Ingestion: `_fields_to_dataset` and `_case_free_new_fields` store no expression or the quoted spelling per decision 4; keep dotted columns, skip BigQuery STRUCT subfields per probe 1.2; verify the ingestion scenarios pass
- [x] 4.2 Importers: `importers/physical.py` and `cube/converter.py` physical readers use the spelling; the OSI scenario passes
- [x] 4.3 Ossie writer (`storage/document_mapping.py`, `storage/ossie_render.py`) writes the column's Ossie spelling; loader (`named_as_unset`) reads it, and the bare name, as no expression; verify the stored-format scenarios pass

## 5. Drift and re-ingest

- [x] 5.1 `live_schema/schema_drift.py` and the additive merge compare by name and exactness under the database's name equality; verify the schema-drift scenarios and the twin re-ingest scenarios pass

## 6. Docs and gates

- [x] 6.1 `docs/concepts/ingestion.md` › Worth knowing: one bullet on quoted column names linking `references.md`; verify `tests/test_docs_guards.py` passes
- [x] 6.2 Local test scope, `ruff`, `basedpyright` (no new errors vs baseline), `la-arch-check`; verify all pass
