## 1. Tests (pr-tests stage; every test fails before the fix)

- [ ] 1.1 Engine exec tests (SQLite and DuckDB; unit, not `integration`) for each `queries/variables` scenario of "Each saved metric binds on its own wherever its dataset is read". Fixture: `orders` with `big_orders` (`{floor}`, default 25) and `tagged` (`'{st}'`, no default), from `tests/_dev1739_fixtures.py`. Cover: the issue's reproduction with the value and with the default (reverse); forward through `orders.customers`; filter and order positions; an unread metric at the population and joined; a read metric with a missing value, quoted included, refused with the undefined-variable error; a metric through another metric; a field's missing variable not blocking; a query-backed dataset's own metric (default and value); a splice that does not read `tagged` under two `st` values. Verify each fails on the current code.
- [ ] 1.2 Copy-path tests: the deferred failure still raises the undefined-variable error, never the unresolved-placeholder one, when the metric is read through a named stage, a spliced stage, a rebound (stage-rebound) dataset, and a query extension's metric. Verify they fail before the fix.
- [ ] 1.3 "Saving a query-backed model requires every variable": an unread source metric does not block the save, and the saved dataset's column types inspect without an error; population inference picks the same population with an unread undefaulted metric present.
- [ ] 1.4 The REST reproduction of the issue on `POST /query` (DuckDB), with and without `variables`, answers 200 with the values; the `UnresolvedPlaceholderError` suggestion no longer mentions relationships (assert the escaped-braces case still points at `variables` and `{{` / `}}`).
- [ ] 1.5 GraphQL schema tests for the `graphql/schema` deltas: nullable metric-only root variables ("A metric that needs a variable", "Required and optional variables"); a root SQL/filter variable stays non-null; reached metric variables are nullable fields; a metric with an unnameable variable is a `kind="metric"` skip and its dataset is exposed; the save-warning text; the metric-variable description.
- [ ] 1.6 GraphQL request tests for the `graphql/requests` deltas: "A required variable is missing" (a root field reading no metric that needs the value runs; one that reads `status_revenue` gets `BAD_QUERY`), and "A metric with a variable through a relationship" (rows with the default and with `floor: 100`; `BAD_QUERY` naming `wanted`).
- [ ] 1.7 Ask the user's approval (naming each file and change) to align the existing tests that pin the old behaviour, then align them: `tests/gql/test_variables.py::test_a_metric_with_a_variable_through_a_relationship` and `::test_a_reached_datasets_metric_variables_are_not_fields`; the GraphQL tests pinning non-null metric-only root variables, the whole-dataset `needs a variable` skip for a metric and the save-warning wording; any test pinning an eager refusal for an unread metric (find them by running the tests of 1.1–1.6's files and `la-affected-tests` after implementing).

## 2. Engine

- [ ] 2.1 `slayer/core/models.py`: `MetricBase` carries the private `_binding_error: Optional[VariableError]` with a read accessor; it survives `model_copy`. Verify with 1.2.
- [ ] 2.2 `slayer/ir/variables.py`: `_substituted_metrics` binds each metric on its own and keeps the template plus the caught `VariableError` on failure, never raising; metrics bind independently of the Mode-A surfaces (also on a variable-free call, after DEV-2680 drops the early return); `bind_extension_metrics` gets the same per-metric rule. Verify with 1.1.
- [ ] 2.3 `slayer/engine/binding.py`: `_resolve_saved_metric` raises the carried `VariableError` beside `_check_evaluable`. Verify the read-refusal scenarios of 1.1.
- [ ] 2.4 `slayer/engine/plan.py`: population and joined binding never raise for a metric; the joined-dataset fallback returns the dataset with its metrics bound; calibrate which dataset object `_resolve_saved_metric` receives for a query-backed dataset's own metric and bind its metrics there under its `query_variables` and the query's layers. Verify with the query-backed scenarios of 1.1 and 1.3.
- [ ] 2.5 `slayer/engine/plan.py`: the splice footprint (`_prepare`, `_read_placeholders`) counts a saved metric's variables only when the splice reads that metric, from binding's record of reached metrics. Verify with the splice scenario of 1.1.
- [ ] 2.6 `slayer/core/errors.py`: drop the relationship parenthetical from the `UnresolvedPlaceholderError` suggestion. Verify with 1.4.

## 3. GraphQL

- [ ] 3.1 `slayer/graphql/catalog.py`: split each dataset variable's demand by the surface kind that reads it (SQL/filters, field, saved metric); `DatasetEntry.variables` adds reached datasets' metric variables and marks a field non-null only for a root SQL/filter/field variable with no default. Verify with 1.5.
- [ ] 3.2 `slayer/graphql/names.py`: `_variable_problem` skips a dataset only for an unnameable undefaulted variable of its SQL, filters or fields; a metric needing one is a `kind="metric"` member skip, absent from every type, `where` and `orderBy`; the save warning says the metric is left out. Verify with 1.5.
- [ ] 3.3 `slayer/graphql/types.py`: a variable field's description names the saved metrics that need it when only metrics use it. Verify with 1.5.

## 4. Docs

- [ ] 4.1 `docs/concepts/datasets.md`: the variables scope and saved-metric paragraph state per-metric binding and the read-time refusal; `docs/reference/graphql.md`: the `needs a variable` row, the dataset-skip paragraph and the "Query variables" bullets (nullable metric variables, related metric variables, no relationship limit). Verify `poetry run pytest tests/test_doc_examples.py` passes.

## 5. Finish

- [ ] 5.1 Run the local test scope (`la-affected-tests --base main` plus 1.x files), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check`, `npx likec4 validate architecture/`, and `openspec validate dev-2681-a-saved-metric-that-uses-a-query-variable --strict`; all pass.
- [ ] 5.2 Before the PR, merge `origin/main` (DEV-2663, PR 772, once merged; DEV-2680 if it landed first, reconciling the overlapping `graphql/*` and `queries/variables` deltas and the shared `_binding_error` code).
