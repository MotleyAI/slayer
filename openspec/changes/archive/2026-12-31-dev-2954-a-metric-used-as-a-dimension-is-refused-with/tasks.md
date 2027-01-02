## 1. Tests (pr-tests)

Fixture: the shop catalog (`tests/_slayer_sql_shop.py`); the partitioned and row-level saved metrics of
`tests/_dev2420_fixtures.py`. Pin the error type, the reference as written, the remedy kind and its references, never
the sentences (design.md › Wording).

- [x] 1.1 `queries/computed-dimensions` › An ungrained aggregate behind a name is refused by that name: one test per scenario, plus a quoted reference and a routed dotted reference to a metric. Verify: each fails today on the reference not being named or on the remedy kind.
- [x] 1.2 The written-aggregate scenario captures today's text from this checkout before any change and compares byte for byte, in the grain, transform and raw-row arms. Verify: passes today and must stay green.
- [x] 1.3 Precedence: a name under a transform gets the transform arm's type and reference; a name in a raw-row query gets `DistinctDimensionValuesError`, never the grain arm. Verify: fails today on the reference.
- [x] 1.4 `queries/computed-dimensions` › A dimension naming a query metric's alias never fails internally: the three scenarios. Verify: the two bare forms fail today with `RecursionError` and the planner's internal error; "Other aliases keep their reading" passes today.
- [x] 1.5 `lang/entry-point` › A statement's refusal of an ungrained aggregate behind a name is in statement terms: catch the engine's refusal of the native query and hand it to `in_sql` with the conversion of the matching statement (whole item, nested, transform, raw rows, CTE stage). No test asserts that a statement is refused: DEV-2841 makes the root-less `SELECT revenue_per_customer` run. Verify: fails today on the summary or the fix.
- [x] 1.6 Every new `RemedyKind` has a statement rendering. Verify: `tests/test_law_errors_speak_query_language.py` covers it by its own parametrization; add nothing there unless a new kind is skipped.

## 2. Implementation (pr-implement)

- [x] 2.1 PROBE FIRST: show that binding can hand each reference it resolved to a metric or a metric-entry alias (spelling as written, kind, key) to `_declared_computed_dimension`, `_check_time_dimension` and `_declared_dimension`, written at the point of resolution, without entering the equality, hashing or interning of a bound expression. If the bare-alias loop has a cause beyond the router, or the record cannot reach the three readers, STOP and report (design.md decisions 3, 11). Verify: a scratch probe printing the record for `revenue`, `orders.revenue`, `customers.customer_count`, `revenue_per_customer`, an alias, and an alias shadowing a metric.
- [x] 2.2 Add the record and write it in the binder's name resolution. Note the replaced spelling in `convert_query` and `expand_model_scoped`, for dimensions and time dimensions. Verify: 2.1's probe as a unit test; the parity suite `tests/test_dev2420_metric_name_parity.py` stays green.
- [x] 2.3 Add the remedy kinds with native texts (`slayer/core/errors.py`) and statement texts and summaries (`slayer/lang/remedies.py`); lay out their references so a statement spells them as written. Verify: 1.5 and 1.6 pass.
- [x] 2.4 `check_computed_dimension`: in the transform, raw-row and grain arms, word the refusal by the record when the offending aggregate came from a name; leave the arms' order and a written aggregate's text alone. Verify: 1.1, 1.2, 1.3 pass.
- [x] 2.5 `_declared_dimension`: route by the record a reference that resolved to a saved or model-scoped metric or to a metric entry's alias; touch no other caller of `_names_saved_metric`. A bare dimension naming an ungrained metric's alias reaches the refusal of the name before the name collision. Verify: 1.4 passes; `tests/test_query_namespace.py` stays green.
- [x] 2.6 Raise ledger: add rows for the new wordings to `tests/_dev1871_raise_ledger.py`. Verify: `tests/test_dev1871_raise_parity.py` passes.
- [x] 2.7 Goldens: `tests/golden/dev1740_regroup_baseline.json` and `tests/golden/dev1824_sql_baseline.json` hold the old text five times each. Verify: their suites pass unchanged; if one pins a metric's name in dimension position, STOP and ask before re-blessing.
- [x] 2.8 Docs: grep `docs/` and `slayer/help/content/` for the old advice beside a metric's name. Verify: no page tells a writer to add `partition_by=` to a metric's name; notebooks under `docs/examples/18_first_principles/` show a written aggregate and are not re-run unless their cells change.
- [x] 2.9 Gates: the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the baseline, `poetry run la-arch-check`. Verify: all pass.
