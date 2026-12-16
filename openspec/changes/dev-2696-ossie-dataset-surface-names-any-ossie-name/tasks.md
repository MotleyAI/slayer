## 1. Tests (pr-tests)

- [x] 1.1 List every existing test that pins a behaviour this change retires (a refused non-regular name, an
      inert dotted name, a sanitised key such as `Full_Name` or `e_1st`, the `MetricCycleError` on case) and
      ask for approval to align each, naming file and change, before editing any.
- [x] 1.2 Name rule (`queries/identifier-case` › Any non-empty string is a name): parameterised DuckDB and
      SQLite execution, one case per name class (space, dot, colon, double quote, non-ASCII, keyword, leading
      digit) and per reference position (dimension, metric, filter, order, `partition_by`, relationship path,
      dataset metric expression, model-scoped metric expression, SLayer SQL). Authoring through the dataset
      tools, REST and MCP.
- [x] 1.3 Physical readers (`models/field-expressions`): quoted non-regular columns as base fields,
      relationship keys, expressions, filters and dialect entries; drift by exact name.
- [x] 1.4 Isolation (`models/field-expressions` › A field that cannot be resolved fails only its readers).
- [x] 1.5 Result keys, collisions and unchanged regular keys (`queries/references`); SLayer SQL and strict
      `ossie-l3` names unchanged.
- [x] 1.6 Derived keys (`queries/measure-naming`), fold-then-quote included.
- [x] 1.7 Aliases: bare, quoted text, embedded quote, for metric, dimension and time dimension; empty alias
      refused; strict binding refuses a non-identifier alias.
- [x] 1.8 Stage columns, stage over stage, query-backed datasets, flatten collisions.
- [x] 1.9 Old keys as deprecated spellings: fresh input warns, stored content migrates silently, current
      meaning wins.
- [x] 1.10 Metric dependencies: two cases of one metric, quoted exact names, a real cycle, model-scoped and
       dataset-scoped mixes.
- [x] 1.11 Entity references on inspect, search and memories: printed references read back, regular ids
       byte-identical, a memory stored with a raw-joined non-regular id resolves.
- [x] 1.12 Stored format: every name class round-trips on the YAML and SQLite stores; a `__slayer_` name loads
       inert and is refused on authoring.
- [x] 1.13 One execution case with non-regular names in the Tier-1 Ossie gate matrix (`tests/_ossie_gate_suite.py`).
- [x] 1.14 A law test that no module outside `slayer/core/names.py` and `slayer/core/syntax.py` decides by
       regex whether text is an identifier (extends the one-reader law tests).

## 2. One name rule (core)

- [x] 2.1 Replace `name_problem`, `_validate_dataset_name`, `_validate_field_name` and `check_metric_name`
      (`slayer/core/models.py`) by one check: non-empty, and not the reserved prefix. Remove `_NO_DOT` and
      `_NO_COLON` from dataset, field, metric and relationship names (datasource names keep theirs).
- [x] 2.2 Carry reference paths as segments: `FieldRef`, `field_ref_of`, `_reference_text`
      (`slayer/core/vocabulary.py`), `match_path` (`slayer/core/names.py`); keep reading old `dataset` /
      `name` / `quoted` payloads.
- [x] 2.3 Read an identifier through the Mode B reader in `unquoted_identifier`, `is_base_field_sql`,
      `physical_column_sql`, `physical_quoted`, `slayer/importers/physical.py`,
      `slayer/live_schema/schema_drift.py` (and `_bare_field_refs` in `slayer/sql/sql_predicate.py`, which drift
      and the dataset-filter check read), `slayer/core/date_only.py` (operands from the `core.syntax` tree and its
      spans); retire `IDENTIFIER_RE` and `IDENT_OR_PATH_RE` from name decisions.
- [x] 2.4 Aliases: read identifier text or the exact name for metric, dimension and time-dimension aliases and
      stage names (`slayer/core/query.py`); the strict binding's `_alias` stays.

## 3. Engine and naming

- [x] 3.1 Definition resolution (`slayer/engine/definitions.py`): readers of quoted columns; a field that fails
      to resolve is recorded and fails only its readers (`slayer/engine/query_engine.py` `_resolved_bundle`).
- [x] 3.2 Result keys and derived names in `slayer/sql/naming.py` through `spelled_name`; remove the name
      sanitising from `_compose`; fold, then quote; collisions by string and by normalized form.
- [x] 3.3 Stage column names keep names as written; readers quote them (`slayer/lang/lower.py`, the SQL
      catalog, query-backed dataset saves).
- [x] 3.4 Old emitted keys as deprecated spellings, on the mechanism of `queries/measure-naming`.
- [x] 3.5 Metric dependency graphs match names by `match_name`.

## 4. Storage and surfaces

- [x] 4.1 `slayer/storage/semantic_models.py`: only a reserved-prefix name loads inert.
- [x] 4.2 Entity references in `slayer/inspect/service.py`, `slayer/memories/resolver.py`, `slayer/search/` and
      `slayer/engine/query_engine.py`: spelled by segment, read by the one reader; raw-joined stored ids keep
      resolving; a versioned memory load upgrade rewrites them.

## 5. Docs and gates

- [x] 5.1 Update `docs/concepts/datasets.md`, `docs/concepts/references.md`, `docs/concepts/queries.md`, the
      pages under `docs/osi/`, and the upgrading page (changed keys of non-regular names, the reserved prefix).
- [ ] 5.2 Run the local test scope, `ruff`, `basedpyright`, and the enforcement bundle (`la-arch-check`,
      `likec4 validate`).
