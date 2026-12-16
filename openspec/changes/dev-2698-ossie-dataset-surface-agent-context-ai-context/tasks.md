## 1. Tests first (pr-tests)

- [x] 1.1 Find the existing tests that pin the retired shape (`meta["osi_ai_context"]` filled by a load, the one-line `AI context:` rendering, a datatype-only axis). Candidates: `tests/test_stored_format_layout.py`, `tests/test_osi_extension_migration.py`, `tests/test_dev2243_import.py`, `tests/test_stored_source_identifier_rule.py`, `tests/test_stored_format_upgrade.py`, `tests/test_osi_modeljoin_fields.py`, `tests/test_stored_format_constructs.py`. Ask the user to approve aligning each, naming the file and the change; tests of the 1.x stash as input or of the on-disk payload spelling stay as they are. Verify: the list and the approvals are recorded in the stage's hand-off.
- [x] 1.2 Write failing tests for `models/time-role` (derivation, non-default role in `inspect` markdown and JSON and in search text, GraphQL, bucketing an opted-out date, the refused integer-year time dimension, stage propagation for pass-through, renamed, bucketed and computed columns, set and clear through `edit_dataset`, the stashed `osi_is_time` input). Executed scenarios use the `make_exec_engine` SQLite/DuckDB fixture and are unit tests. Verify: each scenario of the spec has a test that fails for the stated reason.
- [x] 1.3 Write failing tests for the `queries/time-spine` delta (opted-out date leaves the other as axis, sole opted-out date is no axis, refused declared default at save, the stored contradiction failing at query time, integer year with the role), on SQLite and DuckDB. Verify: as 1.2.
- [x] 1.4 Write failing tests for `search/agent-context` and the `models/semantic-model-documents` delta: attribute at every level in both forms on YAML and SQLite storage with a byte-equal export, the `SLAYER`-held model metric, the stashed `osi_ai_context` input, a malformed value, labelled search lines, synonym ranking and non-leak, relationship lines on the dataset entry, full `inspect` at every level and on relationship rows (declared, reverse-oriented, inherited), compact views and `descriptions_max_chars`, the summary's `semantic_models`, a dataset view's model instructions, edit and clear on each entity kind and on `edit_semantic_model`, Python client and REST round trip. Verify: as 1.2.
- [x] 1.5 Add a round-trip test for a `SLAYER`-only field, metric and relationship carrying `ai_context` (and the field `dimension`): the stored payload keeps `meta.osi_ai_context` / `meta.osi_is_time` at payload version 4, and memory holds the attributes. Verify: it fails only on the in-memory side before implementation.

## 2. Core: typed attributes and the time role

- [ ] 2.1 Add `ai_context` to `SlayerDataset`, `DatasetField`, `DatasetMetric` and `DatasetRelationship`, and `dimension` to `DatasetField`, with assignment validated like every other attribute (core principle 9). Read `meta.osi_ai_context` / `meta.osi_is_time` given as input into the attributes and drop them from `meta`. Verify: the attribute and stash-input tests pass.
- [ ] 2.2 Add the one time-role derivation on the field and the axis-candidate rule; route `effective_default_time_dimension`, `check_default_time_dimension`, the GraphQL member classification and the export's time role through them. Verify: `rg "osi_is_time"` finds it only at the input and payload boundaries, and the axis tests pass.
- [ ] 2.3 Extend the typed default-time-dimension error for the two new causes (opted-out calendar field; time role without a calendar type) and the time-dimension error message for the second. Verify: the refusal tests pass at save and at query time.
- [ ] 2.4 Carry `dimension` through stage and query-backed fields by the `_source_field` provenance. Verify: the four propagation tests pass on both engines.

## 3. Storage: load, save, payload boundary

- [ ] 3.1 Load: read each entity's `ai_context` and each field's `dimension` into the attributes; stop writing `osi_ai_context` into `meta`; keep `ai_context` on `SLAYER`-held model metrics. Verify: the load tests pass and unchanged saves stay byte-equal (`tests/test_stored_format_*`, the corpus round trip).
- [ ] 3.2 Save and export: write core `ai_context` and `dimension` from the attributes, removing a cleared key and keeping every other line. Verify: the edit-and-clear tests pass on YAML and SQLite storage.
- [ ] 3.3 Map the attributes to the version-4 `meta` spelling at the `SLAYER` payload encode/decode boundary. Verify: task 1.5's test and the format-freeze corpus pass with no new payload version.

## 4. Search

- [ ] 4.1 Render labelled `Instructions` / `Synonyms` / `Examples` lines (string form: `AI context`) for every entity, and a relationship's lines in its declaring dataset's text. Verify: the search-text tests pass.
- [ ] 4.2 Add the `synonyms` index field, carry each entity's synonyms to it through the render pairs, and give `search_index` the field list and boosts; pass them from both `TantivyRetriever` calls. Confirm the installed tantivy-py takes `field_boosts` in `Index.parse_query` (context7 `/quickwit-oss/tantivy-py`). Verify: the ranking and non-leak tests pass.
- [ ] 4.3 Carry instructions on search hits beside `description`. Verify: the compact-hit test passes.

## 5. Inspect and summary

- [ ] 5.1 Full `inspect`: labelled lines and the JSON `ai_context` key at every level, on field, metric and relationship rows (the declared relationship's, for inherited and reverse-oriented rows), and the role statement for a non-default time role. Verify: the full-inspect tests pass in both formats.
- [ ] 5.2 Compact views: instructions beside each description, cut by `descriptions_max_chars`. Verify: the compact tests pass.
- [ ] 5.3 Pass each semantic model's name, description and `ai_context` to the summary renderer (`semantic_models` in JSON, a section in markdown), and show the holding model's instructions on a single-dataset `inspect`. Verify: the once-per-response tests pass.

## 6. Tools and surfaces

- [ ] 6.1 `create_dataset` / `edit_dataset`: dataset-level `ai_context` with the unset sentinel, `ai_context` in field, metric and relationship entries, `dimension` in field entries, `null` clearing; refresh the changed search entries. Keep each parameter description within the tool-surface budget (`mcp/tool-surface`). Verify: the tool tests and the tool-surface budget tests pass.
- [ ] 6.2 `edit_semantic_model`: `null` clears the model's `ai_context`, omission keeps it. Verify: its test passes.
- [ ] 6.3 REST, CLI and Python client accept and return the attributes. Verify: the round-trip tests pass.
- [ ] 6.4 `datasets_summary`: take `descriptions_max_chars`, passed to the summary renderer as `inspect` does. Verify: the summary-cut test and the tool-surface budget tests pass.

## 7. Docs

- [ ] 7.1 Update `docs/concepts/semantic-models.md` (the `meta` paragraph, the time-role sentence), the datasets concept page, the search page, `docs/osi/osi_import.md`, `docs/osi/osi_export.md`, `docs/examples/13_osi_import/osi_import.md`, `docs/reference/mcp.md`, `docs/reference/rest-api.md`, and the help memories that describe `inspect` or dataset editing. Verify: `rg "osi_ai_context" docs` finds only the upgrade pages, and `tests/test_doc_examples.py` passes.
- [ ] 7.2 Remove `format-relationship-ai-context`, `format-is-time-role` and `format-is-time-axis` from `docs/interfaces/ossie-compliance.md`, with whatever test pins that table. Verify: the compliance-table test passes.
- [ ] 7.3 Add an upgrade note: `meta["osi_ai_context"]` is no longer filled by a load (read `ai_context`), and a `default_time_dimension` on a field marked `is_time: false` is refused. Verify: the page is linked from the `nav` block in `zensical.toml` if it is new.

## 8. Gates

- [ ] 8.1 Run the tests in the local test scope (`la-affected-tests --base main` plus goldens and conformance cases pinning changed output). Verify: all pass.
- [ ] 8.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check` and `npx -y likec4@1.47.0 validate architecture`. Verify: all green.
