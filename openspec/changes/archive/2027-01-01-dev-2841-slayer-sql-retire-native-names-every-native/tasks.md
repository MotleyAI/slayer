## 0. Base

- [x] 0.1 Confirm PRs #881 (DEV-2914), #886 (DEV-2913) and #887 (DEV-2916) are merged, merge `origin/main`, and run `openspec validate dev-2841-slayer-sql-retire-native-names-every-native --strict`. If one is still open, STOP and ask. If a MODIFIED requirement here no longer lines up with the merged corpus (`lang/relations`, `lang/statements`, `lang/measures` are the likely ones), STOP and present the exact delta edit for approval; verify by a green validate.
- [x] 0.2 Re-read the three merged changes' scenarios against design.md "Built on" items 1 to 4; list any further scenario of theirs this change alters and STOP for approval before aligning it. Verify: the list is empty or approved.

## 1. Tests (written first, failing)

- [x] 1.1 `lang/relations`: capture, every reference kind, alias captures only the head, column over declared name, unknown name refused with the database sealed, a hidden relation name refused (never passed on), correlated name, `ossie`; a select alias in every clause incl. window partition (DEV-2938's repro on `tests/_list_fix_fixtures.py`) and a cycle; a CTE as a dataset. Verify: each scenario has a test that fails today.
- [x] 1.2 `tests/test_law_one_name_reader.py`: for each reference kind `queries/references` lets a JSON query read, the same text in a statement whose `FROM` does not capture it converts to that text unchanged. Verify: fails today on the DEV-2573 shapes (reverse-side path, revisiting route, quoted head, declared name with its dataset, stale stage-column spelling, model-scoped metric inside an aggregate).
- [x] 1.3 `lang/measures`: the ten scenarios of "A plain aggregate reads the rows of FROM" on the shop fixture (`tests/_slayer_sql_shop.py`), the two new scenarios of the warning requirement, a row that reaches nothing and a NULL key, both conformances. Verify: `(16, 10)`, `(open 7, paid 7, void 2)` and the refusal fail today.
- [x] 1.4 `lang/conformance`: an aggregation named `nvl`, `round`, `to_date`, `dow`; another dataset keeping the library function; a literal argument keeping it (`test_a_literal_argument_keeps_the_library_function` must stay green); a windowed metric in three spellings; a passed-through name aggregate-valued or not; `asc`/`desc` sort keys with and without an aggregate inside. Verify: fail today.
- [x] 1.5 `lang/statements`: concatenation as one literal with equal generated SQL; each value kind (integer, float, boolean, text with a quote, text with `%` and `_`, list); a hostile value; a parameter as a date unit and a bad unit; the `IN` list; the deprecated setting changing no reading. Converter-level tests plus one run through MCP. Verify: fail today.
- [x] 1.6 `lang/extensions`, `ontologies/concept-queries`, `facade/session-settings`: `ontology` alone with and without `FROM`, a concept CTE beside a dataset query, a dataset refused in a concept statement; the deprecated key inert, its warning naming each construct, a non-boolean value refused; `slayer.native_names` shown, inert, not listed in the `22023` text. Verify: fail today.
- [x] 1.7 `lang/printer`: every scenario of the three modified requirements, with and without a catalog; round trips for `SUM(field)`, `COUNT(*)`, nested aggregates, `FILTER`, windows and each clause on one dataset and on a join; an equal-SQL test for every kind of written-out name (alias read in a metric, filter, order entry, dimension, transform argument; a model-scoped metric; an entry with a declared type; a stage; a name headed by a dataset an alias hides, printed as its alias-qualified path). Rewrite the 45 `native_names` expectations in the eight test files that hold them as the before-and-after corpus: each flagged statement and its explicit spelling return the same rows. Verify: fail today.
- [x] 1.8 Regression targets that must stay green unchanged: the Ossie Layer 2 suites (`tests/test_ossie_l2_differential.py`, the compliance cases, `tests/test_law_one_sql_front_end.py`), `tests/test_slayer_sql_repeated_rows.py`, `tests/test_slayer_sql_reached_paths.py`, `tests/test_joined_relations_count_once.py`. Verify: listed in the test stage's scope and green before any production change.
- [x] 1.9 Existing tests that pin behaviour this change alters need approval before they are aligned: any test asserting a native count for a plain aggregate over a path in one relation, `SUM(<to-many path>)` running, `ontology` refused without the flag, a statement carrying `native_names` printed, the `no column` refusals of the DEV-2573 shapes. List each file and what changes; STOP for approval.

## 2. One question to the engine

- [x] 2.1 PROBE FIRST: answer "is this expression aggregate-valued, and is it known" for a model-scoped metric, a stage column, an `EXTEND` metric, a sibling alias and a composite's metric, from `bind_dataset_expression`, `bind_expr(..., names=QueryNames)` and the prebind normalisation, reading no database. If it cannot be one function on the existing binding (system Principle 10), STOP and ask. Verify: a scratch probe returning the right answer for all five, quoted in the PR.
- [x] 2.2 Add the question to the catalog protocol (`slayer/lang/catalog.py`) and implement it in `slayer/engine/slayer_sql.py`; no import from `slayer.lang` into `slayer.engine` beyond today's, none the other way. Verify: `poetry run la-arch-check` green.
- [x] 2.3 Replace `looks_aggregate` / `_aggregating_metric` (`slayer/lang/lower.py:364`, `:403`) as the source of "aggregate or row value" for a select item, a condition and an order key; a call naming an aggregation its dataset declares is that aggregation under its written name (`core/syntax.py:3261`, `:4367`; casts included); `asc`/`desc` are known in `check_call` (`engine/slayer_sql.py:193`). Verify: tests 1.4.

## 3. Capture

- [x] 3.1 Rewrite `Binder._reference` and remove `_unbound` / `_unresolved` / `_native` / `names_metric` (`slayer/lang/bind.py:414-602`): captured head rewritten, the rest and every uncaptured name passed through; a relation name its alias hides refused before pass-through (design.md decision 25); own `FROM`, enclosing `FROM`s, then pass-through; under `ossie` a passed-through name is the existing extension refusal. Verify: tests 1.1, 1.2, 1.8.
- [x] 3.2 A select alias while the select list is bound (today aliases are set after it, `lower.py:1237`), rewritten to the item's native alias (`native_aliases`, `lower.py:1346`); cycles refused as the JSON query refuses them. Verify: tests 1.1.
- [x] 3.3 A star over a reached dataset passes through (`lower.py:1368`); a CTE not in `FROM` is not refused; a pass-through over a composed subquery reads only what that subquery projects (the leak at `lower.py:2109`). Verify: tests 1.1 and a test that a name the subquery does not select is refused.
- [x] 3.4 Map the engine's refusal of a passed-through name to `SlayerSqlColumnError` with the listing, guess and fixes of `lang/relations` › A name that names nothing…, and DEV-2914's three tailored refusals; no minted name in any text (Principle 17). Verify: the existing guess tests and `tests/test_law_errors_speak_query_language.py`.
- [x] 3.5 An aliased single dataset keeps converting to its dataset as the population; a JSON query whose population is one aliased dataset does not round-trip, and is listed with the law's exceptions (task 8.4).

## 4. Plain aggregates

- [x] 4.1 Refuse a plain aggregate whose argument reads a path, in any `FROM`, before any database is read, placed and fixed as `lang/measures` states; no `SELECT` is restated over raw rows for a path. Verify: tests 1.3 with the database sealed.
- [x] 4.3 Withdrawn by decision 2 (2026-12-31): no path warning.
- [x] 4.4 A path a subquery selects is that subquery's column: stop merging it back into the native aggregate. Verify: the subquery scenario returns `(open 7, paid 7, void 2)`.

## 5. Parameters

- [x] 5.1 PROBE FIRST on SQLite, DuckDB and Postgres: fold a concatenation of string literals and placeholders to one literal before SQL is generated, for integer, float, boolean and text values. If a value's text differs from the JSON in-string result on any of them, STOP and ask. Verify: tests 1.5.
- [x] 5.2 Accept a placeholder where a function takes a date-unit literal; keep `IN` lists holding placeholders as one list (`core/syntax.py:1930`). Verify: tests 1.5.

## 6. The setting and concept queries

- [x] 6.1 Delete the second reading: `native_query` … `native_order_key` (`lower.py:2292-2370`) and its call sites, `Conversion.native_named` / `native_final`, the native branches of `staged_joins.py`, `options.py:77-81`. Verify: `grep -rn native_names slayer/` finds only the deprecated-key handling.
- [x] 6.2 `native_names` accepted, boolean, inert, with one deprecation warning naming 3.0 and each construct found (a placeholder in a string, a plain aggregate over a path, a name a column captures) with its spelling, in statement terms; the same for `slayer.native_names` (`slayer/facade/statements.py:93`). Verify: tests 1.6.
- [x] 6.3 `ontology` on its own: relation names and name heads are concepts, datasets not visible; with and without `FROM`. Verify: tests 1.6 and `tests/test_dev2476_concept_queries.py`.

## 7. Printer

- [x] 7.1 Never write `native_names`; `AGG(<call>)` in every query; a one-reference metric bare; `GROUP BY` as specified; an aliased single dataset. Verify: tests 1.7.
- [x] 7.2 In-string placeholders as parameters, a doubled brace as one. Verify: tests 1.7.
- [x] 7.3 The optional catalog and the written-out name (an entry with a declared type as its cast); `slayer/inspect/learnings.py` `printed_statement` and the SQL-flavour `inspect` / `search` pass it. Verify: tests 1.7 and the `mcp/flavours` scenarios "A memory's example query…" and "A query-backed dataset…".
- [x] 7.4 PROBE FIRST: a non-final stage's unaliased item printed `AS` its JSON column name generates identical SQL; if not, STOP and ask. Then alias only items sharing a column name. Verify: the stage scenario of 1.7.
- [x] 7.5 The printer prints a stage's unaliased items unaliased; the lowering names a CTE's unaliased items that share a column name as the JSON stage does. Verify: the new `lang/relations` scenario and the amended printer scenario; the harvest ids of `test_alias_equal_to_field_name`, `test_dev2219_stage_inheritance` and `test_linked_dimension_anchor` pass.
- [x] 7.6 The lowering reads a `GROUP BY`-named item whose aggregates read only per-partition values as a grouping key, asking the engine. Verify: the new `lang/conformance` scenario; the harvest ids of `test_dev2436_ranked_keys_and_supply` pass.

## 8. Harness and CI

- [x] 8.1 `tests/_slayer_sql_roundtrip.py`: compare against the JSON-reloaded query; run the converted side through `_engine_queries`. Verify: `test_slayer_sql_repeated_rows` under the harvest loses its `_r1` / `_r2` label differences.
- [x] 8.2 The harvest skips a query carrying runtime-only row filters, and its dry runs emit no telemetry spans. Verify: `tests/test_query_row_filters.py` and `tests/gql/test_otel.py::test_two_root_fields_are_two_queries_under_one_request` pass under the harvest.
- [x] 8.3 Guard the spies in `tests/_inferred_host_fixtures.py` (`observing`) and `tests/test_law_stage_dataset_parity.py` (`readings`) with `harvesting_now()`, as `tests/_dev2000_fixtures.py:106` does. Verify: both files pass under the harvest, save the three composite `EXTEND` cases and the two set-query cases, which then show as DEV-2945 and DEV-2570.
- [x] 8.4 Update the workflow comment and the law's exception list to DEV-2570, DEV-2945 and DEV-2961. Verify: no mention of DEV-2571, DEV-2572, DEV-2573 in `tests/` or `.github/`.
- [x] 8.5 PROBE FIRST: find why harvest shard 4 crashes its workers locally (two runs on `6d2f81183`, with 6 and with 3 workers). Then give `.github/workflows/slayer-sql-harvest.yml` enough shards or time that every shard uploads its report. Verify: a `workflow_dispatch` run with four (or more) JUnit artifacts.

## 9. Docs, the SQL-flavour surface, architecture

- [x] 9.1 `architecture/system.arc42.md` Principle 13: apply the approved wording of design.md decision 13 verbatim. Verify: `poetry run la-arch-check`.
- [x] 9.2 `slayer/help/content/sql/00_sql_queries.md`: "Paths and joins" states one rule (an aggregate that reads another dataset, by a path or a `JOIN`, goes inside `AGG`), with one example of `AGG` over a path and one of the `UNNEST` form; no query-object term; the page no longer than today. Re-run every example. Verify: the `mcp/flavours` text and example tests; no wording test added.
- [x] 9.3 `slayer/help/content/json/08_sql_queries.md`, `docs/interfaces/slayer-sql.md` (names, measures, settings, the shortcuts table), `docs/interfaces/pg-facade.md`, `docs/concepts/ontologies.md`: drop the flag, state the one reading, add an entry under `docs/upgrading/` for the changed plain aggregate. Verify: `tests/test_docs_guards.py` and `tests/test_doc_examples.py`.
- [x] 9.4 A stored statement carrying the flag that no longer converts to its stored JSON shows the existing "save the statement again" warning on `inspect` and `search`. Verify: a scenario test.

## 10. Gates

- [x] 10.1 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the baseline, `poetry run la-arch-check`, the local test scope. Verify: all green.
- [x] 10.2 Run the harvest over the files this change names and compare with the 2026-12-30 baseline (shard 1: 242 failures, shard 2: 530, shard 3: 349). Verify: what remains is set-query printing, DEV-2945's six and the fill refusal of DEV-2961; anything else is reported before the PR; the 244 failures that also fail on `main` are listed on DEV-2952 (deferred there by Egor, 2027-01-01).
- [ ] ~~10.3 Hand the build to the evals session for the `slayer-sql` profile, tune and hold-out, and compare passes and tokens per task with DEV-2916's last run. If either is worse, STOP and report both numbers. Verify: the numbers quoted in the PR.~~ Deferred: Egor runs the `slayer-sql` eval himself after merge (2027-01-01).
- [x] 10.4 After the PR: comment on DEV-2926 adding the to-many plain aggregate as a case, if not done at plan time. Verify: the comment exists.
