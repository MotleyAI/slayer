## 1. Failing tests (pr-tests)

Every test that executes SQL runs on SQLite and DuckDB (the in-process engines; unit tests, not `integration`).
Reuse the helpers of `tests/test_ungrouped_query_backed_keys.py` and `tests/test_query_backed_declared_fields.py`.

- [ ] 1.1 The issue's reproduction as a test: case 3 keeps `unique_keys [['month', 'region']]` and the statement's
  field order, case 5 saves. Verify both fail today with the output the issue quotes.
- [ ] 1.2 `models/save-validation` › *A query-backed dataset's keys come from its backing query*: one test per new
  scenario (annotated key column on raw rows and grouped, stored dataset and its expansion; declared key over
  annotated columns; every column annotated; another spelling and a `filter` still drop the key; a dataset annotated
  under an earlier version). Each fails today.
- [ ] 1.3 `models/field-expressions` › *A query-backed dataset annotates an output column under its name*: one test
  per scenario. The stored field carries the column's type, description and label and the author's `meta`.
- [ ] 1.4 Each authored attribute (`meta`, `ai_context`, `group_labels`, `default_aggregation`,
  `default_time_granularity`, `allowed_aggregations`, `not_null`, `nonportable_extensions`) is kept through save,
  load and an edit; each generated attribute (`datatype`, `element_type`, `dimension`, `granularity`, `time_zone`,
  `label`, `description`, `format`, `hidden`) is refused naming field and attribute. Parametrised.
- [ ] 1.5 Durability through each door: `engine.save_dataset` of the loaded dataset's own fields, MCP `edit_model`
  (a description edit, a field upsert onto the annotated column, a replaced backing query), `dataset_input`, and a
  composite over the annotated dataset. A backing query dropping an annotated column is refused naming it.
- [ ] 1.6 Readers: the annotated column is a date in a query, through a relationship and in SLayer SQL; `inspect`,
  the SQL catalog and GraphQL show it as a column with no expression, `inspect` with its `meta`.
- [ ] 1.7 A field holding only a value SLayer records (`db_type`, `sampled`, `sampled_values`, `distinct_count`) is
  no annotation: supplied with no expression it is refused as a generated column is today.
- [ ] 1.8 Find the existing tests that pin the old behaviour (an own-name declaration as a derived field, its place
  at the end of the field list, a field with no expression refused whatever it carries). List each file and the
  change it needs, and ask for approval before aligning any. `test_a_declared_field_over_a_key_column_drops_the_key`
  and `test_a_field_with_no_expression_is_refused` stay as they are.

## 2. Implementation (pr-implement)

- [ ] 2.1 Walk every reader of `declared_fields`, `output_columns` and `awaits_fields` (design.md › Risks) and note
  in the PR description any that needed a change beyond design A5. Verify by the tests of 1.5 and 1.6.
- [ ] 2.2 `core/models.py`: the authored and generated attribute lists, and the three kinds (design A1). Verify with
  unit tests of the properties on a hand-built dataset.
- [ ] 2.3 `engine/query_engine.py`: the own-column rule at save, the two refusals, the merge in
  `_validate_and_populate_cache` (design A2). Verify 1.1 to 1.4 pass and the key sites are unchanged (A3).
- [ ] 2.4 `ir/source_bundle.py`: `_read_fields` overlays annotations (design A4). Verify 1.6 and
  `tests/test_law_stage_dataset_parity.py` pass.
- [ ] 2.5 The doors: `mcp/server.py`, `engine/slayer_sql.py`, `engine/composite_reading.py` (design A5). Verify 1.5
  passes.
- [ ] 2.6 Place the own-column rule where the import law allows (design A6). Verify `la-arch-check` passes with no
  change under `architecture/`.
- [ ] 2.7 Docs: `docs/concepts/datasets.md` › Query-backed datasets states that a field declared as its own column
  annotates it, what it may carry, and that it keeps the key; the key paragraph says "a field of your own that
  changes the column". Verify the page builds and its examples run.
- [ ] 2.8 Gates: the local test scope, `ruff`, `basedpyright` (no new errors), `la-arch-check`.
