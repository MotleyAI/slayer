Standing conditions for every stage:

- A spec scenario the engine cannot deliver, or one that shows a gap outside this change, goes to the user. It is
  never dropped, narrowed or marked xfail unasked (design.md, Risks).
- No `architecture/` file changes. If one seems needed, a new arrow in `model.c4` included, stop and present the
  exact edit.
- Expected values come from the composite shop (`tests/_composite_shop.py`) and `qb`, the query-backed dataset of
  `specs/models/field-expressions/spec.md`. Add `qb` and its variants to the shop fixture as helpers.
- Composite text is translated only through `core.syntax` (system principle 8); internal names are minted (16).
- This change closes DEV-2386 as well as DEV-2807: the PR body says so.
- Local test scope: the composite, query-backed, variables, field-expression, join-key and save suites
  `la-affected-tests --base main` prints; the full suite is CI's.

## 1. Failing tests

- [x] 1.1 `tests/_composite_shop.py`: helpers for `qb` and its declared-field variants. Verify `qb` alone saves
  and returns `(1, 150)`, `(2, 70)`, `(NULL, 5)` on SQLite and DuckDB.
- [x] 1.2 `tests/test_query_backed_declared_fields.py` (specs `models/field-expressions` › A query-backed dataset
  declares derived fields): every scenario, on SQLite and DuckDB. Verify they fail: the save refusal, or
  `UnknownReferenceError`.
- [x] 1.3 The same file (specs `models/join-keys` › A query-backed dataset's key is judged as any dataset's): the
  three scenarios.
- [x] 1.4 `tests/test_field_reads_query_backed.py` (specs `queries/query-backed-inline` › A field definition
  reading a query-backed dataset is a read of it): the seven scenarios. The stored-dataset case writes the
  document with `storage.save_dataset(..., _validate=False)`. Verify the reads fail with "not in source bundle".
- [x] 1.5 `tests/test_field_variables.py` (specs `queries/variables` › A field's portable expression binds
  variables): the seven scenarios. Write these first among the variable work: they decide design.md's first risk.
  Verify they fail with `UnresolvedPlaceholderError` at save.
- [x] 1.6 `tests/test_composite_model.py`, `tests/test_composite_save_rules.py` (specs
  `models/composite-datasets` › A field that reads only a composite's rows is a column of them; › A composite's
  own fields bind variables as any field's): every scenario. Verify the saves are refused today.
- [x] 1.7 `tests/test_composite_datasets.py` (specs `queries/composite-datasets` › A composite's own fields are
  fields of the dataset it is read as): every scenario. The bare-own-field and no-respelling cases fail today; the
  rest pin behaviour that must not change.
- [x] 1.8 `tests/test_composite_filters_unchanged.py` (design decision 13): for each row definition a filtered
  composite whose rows and member counts are asserted before and after: `key` with a `complete` member and with a
  computed key; `shared` with a member that binds no `customer` and with a time-axis filter; `base` with an
  `inner` member, a filter on a joined member, and a grouped base whose grain holds NULL; `relation` with a filter
  over two aliases. These pass on `main` and must pass unchanged after 4.x.
- [x] 1.9 `tests/test_law_composites_are_ordinary.py`: add that no query entry is changed by the composite check
  (the entry returned is the entry given), and that no module reads `definition_variables`.
- [x] 1.10 One test per reader of `fields` (design A8) for a query-backed dataset holding a declared field: Ossie
  render and reload round trip, search index, type refinement, schema drift (a removed output column a declared
  field reads is reported; a declared field is never compared to the live schema), `inspect`, the SQL catalog,
  GraphQL. Put each beside the surface's existing query-backed test.
- [x] 1.11 `tests/integration/test_integration_composites.py`: add the reading scenarios of 1.7 (specs
  `queries/composite-datasets` › Composites run on every Tier-1 database).
- [x] 1.12 Check the format-freeze corpus and migration fixtures for a stored query-backed dataset whose field
  carries an expression. If one exists, stop and ask (design.md, Risks).
- [x] 1.13 Align existing tests, as approved in the plan:
  - `tests/test_composite_model.py::test_two_composites_defaulting_a_variable_differently_leave_it_undefined`:
    expects `(10, "pro-a", "free-b")` with no variables and `(10, "pro-z", "free-z")` with `k = -z`; renamed to
    say each keeps its own default.
  - `tests/test_query_backed_models.py::test_rejects_user_columns_on_query_backed`: its field
    `{name: x, expression: x}` is refused because `x` is no output column; assert that error.
  - `tests/test_mcp_server.py` (the case supplying `fields` to a query-backed dataset, near line 2516): same.
  - `tests/test_api_server.py` (near line 397, field `{name: amount, expression: amount}`): if `amount` is an
    output column of that dataset the save succeeds and the test asserts it; else as above. Its second case, a
    field with no expression, stays as it is.
  - A test asserting `UnresolvedPlaceholderError` at save for a `{var}` in a portable field expression, if
    `tests/test_mode_b_variables_exec.py` or `tests/test_mode_b_placeholder_parse.py` holds one: the save succeeds.
  - A test pinning the emitted SQL of a filtered composite, if one exists: re-blessed, values unchanged.
  Any other existing test that contradicts the plan: stop and ask, naming the file and the change.

## 2. Query-backed datasets declare derived fields

- [x] 2.1 `slayer/core/models.py`: a query-backed dataset's field with an expression is a declaration, one without
  a generated column; `awaits_fields` is "no generated column yet"; construction checks follow (design A1).
- [x] 2.2 One builder of the dataset a query-backed dataset is read as, used by
  `ir/source_bundle.dataset_from_stage_schema` and `engine/population/stage_reading`: output columns, then
  declarations (design A1). Remove the second definition.
- [x] 2.3 Resolve declared fields with `engine/definitions.resolved_dataset` in every reading context, including
  `plan.resolve_rebound`, which skips query-backed datasets today (design A1, decision 15).
- [x] 2.4 `engine/query_engine.py` save: keep declarations, regenerate output columns, run the table dataset's
  save-time checks on the result; refuse a supplied field with no expression; edit and re-save paths (design A2).
- [x] 2.5 Readers of `fields` (design A8): bring each in line; tests of 1.10 pass.
- [x] 2.6 Tests of 1.2 and 1.3 pass.

## 3. A field definition is a read; variables

- [x] 3.1 Bind a field definition that reaches a query-backed dataset after its splice, demanded as a
  query-written reference is; no stored binding error for "not spliced yet"; cycles detected (design A3). Tests
  of 1.4 pass.
- [x] 3.2 Portable field expressions keep and bind `{var}` (design A4). Tests of 1.5 pass.
- [x] 3.3 Delete `SlayerQuery.definition_variables`, `with_definition_variables` and their readers in
  `engine/bundle_builder.py`, `engine/plan.py` and `engine/query_engine.py`.

## 4. The composite's reading

- [x] 4.1 `slayer/core/composite.py`: `Resolution.columns` gains the fields that read only the rows;
  `check_relationship`, `target_columns` and the `base` join check judge by it; the refusal's wording follows
  (design A7).
- [x] 4.2 `slayer/engine/composite_reading.py`: one translation function for own fields, filters and metrics; the
  reading declares own and flattened fields, `filters` and `metrics`; base fields read by row-only fields are
  projected under minted names; a restricted member reading only where a restriction applies (design A5).
- [x] 4.3 Run 1.8 before deleting anything. If a row definition cannot keep its results with dataset-level
  filters, stop and ask.
- [x] 4.4 Delete `own_field_expressions`, `_Reduction.expanded`, `filtered`, `routed`, `stored_edge`, the rewriting
  in `member_filter`, the filter branch of `wrapped` and the expansion in `own_metric`.
- [x] 4.5 `slayer/engine/composite_queries.py`: `_Respeller` becomes the boundary check; delete `own_field`,
  `default`, `defaults`, `columns`, `changed`, `item_aliases`, `trusted`, `respell_items`, `respell_clauses`, the
  `Written` attachment and `_CLASH`; rename `respelled()` and the class for what they do with `trmv:rename-move`
  (design A6).
- [x] 4.6 The composite save's dry run no longer refuses an own field whose `{var}` has no default (decision 11).
- [x] 4.7 Tests of 1.6, 1.7, 1.9 and every existing composite test file pass.
- [x] 4.8 The engine's composite save refuses an own field stating `String` whose definition evaluates to another known
  type (`models/composite-datasets` › A composite's own field takes its definition's type unless it states another).

## 5. Docs

- [x] 5.1 `docs/concepts/composite-datasets.md`: own fields as relationship keys and in filters; which fields are
  columns of the rows; variables per composite.
- [x] 5.2 The datasets concept page and `slayer/help/content/01_datasets.md`: declared fields on a query-backed
  dataset.
- [x] 5.3 The variables page: `{var}` in a field's portable expression.
- [x] 5.4 MCP, REST and client reference wherever they say a query-backed dataset's fields are generated; MCP
  surface text stays within `tests/test_mcp_surface_report.py`'s budget.
- [x] 5.5 Grep `docs/` for "auto-generated" and "definition_variables".

## 6. Gates

- [x] 6.1 Live run of `tests/integration/test_integration_composites.py` on Postgres, and on Presto, Trino and
  ClickHouse (design.md, Risks).
- [x] 6.2 `poetry run ruff check slayer/ tests/`, `trmv-typecheck`, `la-check-conventions --base main`,
  `la-arch-check`, `npx -y likec4@1.47.0 validate architecture`, the Sonar pre-check.
- [x] 6.3 Merge `origin/main`, push, and ask before opening the PR.
