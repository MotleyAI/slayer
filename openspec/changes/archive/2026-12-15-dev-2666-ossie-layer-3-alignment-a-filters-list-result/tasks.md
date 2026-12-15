## 1. Tests first (pr-tests)

- [x] 1.1 Strict query shape tests, in the strict-binding suite: `filters` list; `filter`, a string `filters`, a non-string entry and `null` are each `E_INVALID_QUERY`; an empty list equals no filter (`a24_empty_filters`); each entry judged at row 1 before the count; two entries `E_DEFERRED_MULTIPLE_FILTERS` before rows 3+ (`e27`, `e28`, plus two filters with no dimension or metric); a Python object built with deprecated `filter` is `E_INVALID_QUERY`. Verify: they fail on the current code.
- [x] 1.2 Result-binding tests through the embedded engine:
  - JSON: names, expressions and SQL names per `a27`/`a28`, a quoted `"Order Lines".total` and `"line id"`, column order, every row key, `e29`, `e30`, `foo`/`"FOO"` and `foo`/`"foo"` collisions, `e31` (§8 first), a collision together with a decline.
  - SQL: `a25`, `a26`, `a09` names, repeated names, no renaming, positional `rows` and empty `data`.
  - Selector: `result_binding` refused under `slayer` and for an unknown value, before the query is read.
  Verify: they fail now.
- [x] 1.3 Positional-evaluation tests: a saved query run by name (alone, refined, with aliases, with two stored conditions → row 2) follows the run's binding; an entry pair of one field or metric (bare and aliased) answers side by side. Verify: they fail now.
- [x] 1.4 Decline tests: a dataset-scoped windowed metric the database cannot window (a `WindowFunctionError`; find a concrete dialect from `docs/database-support.md#window-functions`) raises `E_UNSUPPORTED_QUERY` under strict on run, dry run and explain, naming and chaining the native error, and the native error under `slayer`; a connection failure propagates uncoded. Verify: they fail now.
- [x] 1.5 Surface tests:
  - `E_DEFERRED_MULTIPLE_FILTERS`, `E_UNSUPPORTED_QUERY` and `E_NAME_COLLISION` through the engine, embedded and remote client, REST (400 `detail.code`), MCP and the CLI;
  - `result_binding` on every surface: REST URL parameter, MCP wrapper argument (in every `format`), CLI `--result-binding` (in every output format);
  - per-column formats by position (`Strict results carry their columns in order`);
  - the facade refusal text names the missing SQL query representation.
  Align `tests/` checks of the MCP `query` schema argument list and the CLI help. Verify: they fail now.
- [x] 1.6 Native rename tests: `filters` canonical; `filter` converts with one `FutureWarning` and one `deprecated_input` per document (stages and refinement counted once); both refused; the Python `filter` keyword and attribute delegate with a `FutureWarning`; the dump carries `filters`. Stored upgrade: a new v22 fixture (saved query `filter: [...]`, a `source_queries` stage `filter: "..."`) loads silently as `filters` with the same rows; a v23 document round-trips byte for byte; `tests/fixtures/format_freeze/` stays unchanged. Verify: they fail now.
- [x] 1.7 Gate:
  - `tests/_ossie_gate_suite.py` runs `executeLower` cases with `result_binding="sql"` (header equal, rows by position) and `executeJson` cases with `json` (names, expressions, `sql_name` where expected, rows by name, every key);
  - `translate()` becomes the identity, and `result_keys` reads positions;
  - remove every DEV-2666 gap from `CASE_STATES`;
  - declare `a09_aliases` on `tsql` as `gap("DEV-2677", ...)` for strict and default;
  - declare the default cells of `a24_duplicate_names_across_branches` and `a26_duplicate_names_across_branches` refused (`DuplicateMetricNameError`), adding a refused state for a wide-table default cell if `tests/_ossie_gate.py` lacks one;
  - align `tests/test_ossie_gate.py`'s DEV-2666 `gap` examples, and wire the binding into `tests/test_ossie_gate_compile.py` and the server gate modules.
  Verify: `test_every_wide_table_case_is_declared` passes on SQLite and DuckDB.
- [x] 1.8 Align existing tests pinning the retired behaviour (last-segment strict keys, `E_NAME_COLLISION` at row 9, the `FOO` relabel, native `filter` dumps, `filters` deprecation warnings, `a09` scenario names), listing each file for approval in pr-tests per the stopping policy.

## 2. Native `filters` (`slayer/core`, `slayer/storage`)

- [x] 2.1 Rename the `SlayerQuery` and refinement attribute `filter` → `filters` with `trmv:rename-move` (dry run, review, `--apply`, full gate). Verify: `trmv-typecheck` and the rename gate pass.
- [x] 2.2 Reverse the vocabulary maps (`QUERY_KEYS`, `REFINEMENT_KEYS`). Add the deprecated `filter` keyword and property (`FutureWarning`, type-checker deprecation, published deprecated-names list), the structured `deprecated_input` warning once per document, and the both-spellings refusal. Verify: 1.6's fresh-input tests pass.
- [x] 2.3 Bump `CURRENT_VERSIONS["SlayerQuery"]` to 23 and register the silent `filter` → `filters` migration for saved queries, stages, `source_queries` and memories. Verify: 1.6's stored tests pass, and `tests/test_format_freeze_corpus.py` passes, its corpus changed only in the stored query's version stamp and fingerprint.
- [x] 2.4 Every reader of the query part (printer, GraphQL compile, MCP schema and descriptions, agent help topics, ontology rewrite, importers that build queries) spells `filters`. Verify: the specs' re-spelled scenarios (`lang/printer`, `graphql/requests`, `mcp/tool-surface`, `queries/saved-query-refinement`, `ontologies/concept-queries`) pass.

## 3. Strict binding (`slayer/engine/ossie_l3.py`, `slayer/core/errors.py`)

- [x] 3.1 `OssieErrorCode`: add `E_DEFERRED_MULTIPLE_FILTERS` (after `E_INVALID_QUERY`) and `E_UNSUPPORTED_QUERY` (after `E_AMBIGUOUS_PATH`), and move `E_NAME_COLLISION` last. Verify: the code-order tests pass.
- [x] 3.2 Row 1 reads `filters` (every entry judged), then row 2, then row 3. Python objects count their conditions; saved queries their stored conditions. Verify: 1.1 passes.
- [x] 3.3 Build the native query from the judged entries for every input, under positional internal aliases, and relabel by position. Remove `_labels`, the `ossie_alias_<n>` renaming, the name→name relabel and the direct execution of `submitted.stage`. Verify: 1.3 passes.
- [x] 3.4 Wrap the native run, dry run and explain: a `QueryTypeError` becomes `E_UNSUPPORTED_QUERY` (message names it, cause chained). Verify: 1.4 passes.
- [x] 3.5 Result bindings: compute each column's name, expression (model spelling, quoting non-regular identifiers), SQL name, label and format. Under `json`, check name collisions after a successful evaluation (design decision 12) and key `data` by name. Under `sql`, emit positional `rows` and empty `data`. Remove the row-9 `_collisions`. Verify: 1.2 passes.

## 4. Response and surfaces

- [x] 4.1 `SlayerResponse` gains `rows` and `result_columns`, and `attributes` is empty under `ossie-l3`. `to_markdown` and the CSV writer render positional rows and per-position formats. Results encode through the one result-value writer (system §3 principle 9). Verify: the engine-level 1.2 and 1.5 format tests pass.
- [x] 4.2 `result_binding` on `execute`/`execute_sync`, both clients' `query`/`sql`/`explain` and their sync twins, REST (URL parameter; `QueryResponse.rows` and `result_columns`), MCP (wrapper argument, its schema and description) and the CLI (`--result-binding`, table/JSON/CSV output). The remote client maps the new members back. Verify: 1.5 passes.
- [x] 4.3 Facade refusal text in `slayer/core/errors.py` (and `docs/interfaces/pg-facade.md`): "no SQL query representation". Verify: the facade conformance test passes.

## 5. Gate calibration

- [x] 5.1 Run the local test scope (`la-affected-tests --base main`, plus the gate, strict-binding, vocabulary, stored-upgrade, MCP, CLI and client suites). Verify: green, with every remaining strict xfail naming DEV-2677.
- [x] 5.2 Dispatch `ossie-compliance.yml` on the branch (`gh workflow run ossie-compliance.yml --ref <branch> -f corpus=vendored`). A server cell that newly fails is a finding to fix, or to raise with the user if no issue owns it. Failures that also occur on `main` (BigQuery, DEV-2669) are left undeclared. Verify: every server job passes except those pre-existing failures.

## 6. Docs

- [x] 6.1 `docs/interfaces/ossie-layer-3.md`: the `filters` list, `result_binding` per surface, both result bindings with examples (`a27`, `a25`), the 18-row §8 table with `E_NAME_COLLISION` as the JSON binding's error, the decline rule, and the superset caveat for two entries sharing one alias. Verify: the docs tests and the compliance-page check pass.
- [x] 6.2 `docs/interfaces/ossie-compliance.md`: the Layer 3 claim per the declarations (SQL Server pending DEV-2677). Verify: `tests/test_dev2220_compliance_page.py` passes.
- [x] 6.3 Every doc, example and notebook spelling the native query part says `filters`; notebooks are re-executed in place; the deprecation of `filter` is documented where 2.x deprecations are. Verify: a grep for the query part `"filter":` in `docs/` finds only the deprecation note, and the notebook suite passes.

## 7. Finish

- [x] 7.1 `openspec validate dev-2666-ossie-layer-3-alignment-a-filters-list-result --strict`, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline) and `poetry run la-arch-check`. Before archiving, archive DEV-2662 first and re-validate (design: Risks). Verify: all green.
