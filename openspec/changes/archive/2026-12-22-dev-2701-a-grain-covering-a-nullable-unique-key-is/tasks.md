## 1. Tests first (pr-tests)

- [x] 1.1 Executed determination scenarios (`models/join-cardinality` › A grain determines a dataset only through a cell key) on DuckDB and SQLite in `tests/test_nullable_unique_key_determination.py`, reusing `tests/_dataset_keys_fixtures.py` (add NULL-email / NULL-name seeds there); assert values, the `associated` warning's structured non-cell-key fields and the `to_many_handling: error` refusal's; verify they fail on the current code
- [x] 1.2 Align `tests/test_dataset_keys_executed.py`'s composite-unique-key determination tests to declare `not_null` on the members (MODIFIED scenario) — ask for approval first, naming the file and the change
- [x] 1.3 `not_null` field tests (`models/dataset-keys` › A field may declare that it holds no NULL): round trip through Python, REST, MCP `create_dataset`/`edit_dataset`, CLI, YAML and SQLite stores; survives re-ingest and drift; `inspect` shows the evidence
- [x] 1.4 Save-validation tests for `enforced_not_null` (`models/save-validation`), and the key-removal scenario (`models/dataset-keys` › A key is dropped whole…)
- [x] 1.5 Reflection and ingestion tests (`models/fk-ingestion` › Ingestion records enforced non-null key members) on DuckDB, SQLite and Postgres (pytest-postgresql), including a failed catalog read giving unknown; add the first scenario to each Tier-1 integration suite's ingestion tests. On ClickHouse, BigQuery, Trino and Presto, which hold no unique constraint, test instead that column reflection reports a NOT NULL column not nullable and a nullable one nullable, and that ingestion records no `enforced_not_null` (user, narrowed). On Presto, whose memory connector refuses NOT NULL, the table holds nullable columns only and reflection reports them nullable (user, narrowed). On Spark, which holds no unique constraint, enforces no NOT NULL and whose `DESCRIBE` states no nullability, test that reflection reports every column's nullability unknown and that ingestion records no `enforced_not_null` (user, narrowed)
- [x] 1.6 Drift tests (`models/schema-drift` › Drift clears an enforced non-null that no longer holds)
- [x] 1.7 Stored-format test (`models/stored-format` › Non-null evidence is stored in the SLAYER entries) and the "no defaults" assertion for `not_null: false`
- [x] 1.8 Ontology tests (`ontologies/concept-queries`): NULL-identifier direct read on DuckDB and SQLite, no test on evidenced fields, identifier check still agrees; reuse `tests/test_ontology_composite_unique_keys.py`'s fixtures

## 2. Core model

- [x] 2.1 `DatasetField.not_null: bool = False` and `SlayerDataset.enforced_not_null: list[str]` with validation (unique-key members, base columns, table-backed, named once) and assignment checks; verify 1.3/1.4 model-level tests pass
- [x] 2.2 A cell-key helper on `SlayerDataset` (primary key, `constructed_keys`, unique keys whose members all have evidence) and a non-null-evidence predicate; `key_sets` unchanged; verify by unit tests of the helper
- [x] 2.3 Edit and replacement rules: source/backing-query/datasource change drops `enforced_not_null`, re-pointed field drops its entry, removed field or last unique key drops entries, named in `edit_dataset`'s result; verify 1.4

## 3. Engine

- [x] 3.1 `_entity_seeded` reads the cell-key helper; verify 1.1's determination outcomes
- [x] 3.2 Structured non-cell-key fields on `AssociatedWarningPayload` and on the `to_many_handling: error` refusal, with human rendering (suggest `not_null` or re-ingestion) and serialization on every surface; verify 1.1's field assertions

## 4. Reflection, ingestion, drift

- [x] 4.1 `ReflectedColumn.nullable: bool | None`, filled on every dialect's column reflection (inspector `nullable`, `information_schema` `IS_NULLABLE`, DuckDB `duckdb_columns.is_nullable`, SQLite `pragma_table_xinfo.notnull`, each override), unknown on failure; verify 1.5 reflection tests
- [x] 4.2 Ingestion and re-ingestion record unique-key members reported not nullable (add-only, never `not_null`); verify 1.5
- [x] 4.3 Drift reports `enforced_not_null:<field>` and applies `remove.enforced_not_null`; unknown is no evidence; verify 1.6

## 5. Storage and surfaces

- [x] 5.1 Field payload `not_null`, dataset payload `enforced_not_null`, minimal and version 4, in YAML and SQLite stores; verify 1.7
- [x] 5.2 `not_null` accepted by REST, MCP, CLI; `inspect` renders non-null evidence; verify 1.3

## 6. Ontology

- [x] 6.1 `rewrite.direct` filters identifier fields without evidence with `IS NOT NULL`; verify 1.8

## 7. Architecture and docs

- [x] 7.1 Apply the approved Axiom 5 wording (design.md › Decisions 6) verbatim to `architecture/semantics.arc42.md` with its `[enforced: test:tests/test_nullable_unique_key_determination.py]` tag; verify `poetry run la-arch-check`
- [x] 7.2 Docs: `docs/concepts/datasets.md` (cell keys, `not_null`, `enforced_not_null`, re-ingest note, violation semantics incl. SQLite NULL primary keys), `docs/concepts/ingestion.md`, `docs/concepts/schema-drift.md`, `docs/concepts/semantic-models.md` (SLAYER extension list), the field reference, and help topics mentioning unique-key determination; verify by grep for `enforced_keys` mentions that need a sibling
- [x] 7.3 Enforcement bundle and lint: `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`, `la-typecheck`, `poetry run ruff check slayer/ tests/`, and the local test scope
