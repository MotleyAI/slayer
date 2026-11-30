## 1. Tests (pr-tests stage — each fails before the fix)

- [x] 1.1 New `tests/test_dev2530_window_frames.py`, Snowflake emission: every row of design Decision 3 (default, written and single-bound spellings), the peer-group form over multiple order keys, NULL keys, both directions, stated `NULLS FIRST` / `LAST` and partitions; `NTH_VALUE` with a bound placeholder `n` reused in both windows; measure-level `LAST_VALUE(SUM(…))` and `NTH_VALUE(SUM(…), n)` with grouping, a partition and a bound `n` rewritten with no nested aggregate or window SQL; each refused `NTH_VALUE` `RANGE` frame raises a typed error naming Snowflake; an orderless ranking / offset / value function and an orderless frame get the constant key, an orderless aggregate with no frame does not; `FILTER` on an aggregate window under the default and an explicit `RANGE` frame is kept — verify each fails on the current code
- [x] 1.2 Same file, BigQuery emission: no `NULLS` clause in any `RANGE`-framed window (explicit `RANGE`, default frame of `SUM` / `FIRST_VALUE` / `LAST_VALUE` / `NTH_VALUE`, `FILTER` included); the NULL `CASE` key present for Ossie's default placement in both directions and absent for a stated `ASC NULLS FIRST` / `DESC NULLS LAST`; `ROWS` windows and ranking / offset functions with no frame keep their `NULLS` clause; offset `RANGE` with a differing placement refused naming BigQuery; orderless `RANGE` frame dropped; orderless ranking, `NTILE`, value and offset functions and a non-whole orderless `ROWS` frame refused naming BigQuery, while `ROW_NUMBER()`, orderless aggregates and whole-partition `ROWS` frames stay native; measure-level windows covered — verify each fails on the current code
- [x] 1.3 Same file: a window over a windowed field through materialisation on Snowflake and on BigQuery — the full emitted statement holds no `RANGE`-framed `LAST_VALUE` / `NTH_VALUE` (Snowflake) and no `NULLS` clause under a `RANGE` frame (BigQuery) — verify both fail on the current code
- [x] 1.4 Align `tests/test_dev2457_dialect_windows.py::test_snowflake_ordered_value_window_states_the_running_frame` per design Decision 13 (user-approved) — verify it fails on the current code
- [x] 1.5 `tests/integration/test_integration_snowflake.py`: the scenarios "Value functions over RANGE frames on Snowflake", "A frame Snowflake cannot run NTH_VALUE over is refused", "An orderless window on Snowflake" and "The matrix" offset-function values, executed — verify locally with `SLAYER_SNOWFLAKE_CONNECTION=slayer_test` that the rewrite-dependent ones fail on the current code
- [x] 1.6 `tests/integration/test_integration_bigquery.py`: the scenarios "A RANGE frame on BigQuery places NULLs through a sort key" and "An orderless window on BigQuery", executed (CI `bigquery-example` job; skip locally without credentials) — verify they are collected
- [x] 1.7 Orderless scenario on DuckDB ("An orderless window on Snowflake" also names DuckDB) as a unit test — verify it passes (DuckDB already runs it) or fails for a real gap

## 2. Shared frame and order-item contract

- [x] 2.1 `slayer/sql/render/window.py`: one helper giving the frame governing a key's value (design Decision 6); `window_order_items` passes `range_frame` — verify 1.1–1.2 ranking / offset cases stay off the `RANGE` path
- [x] 2.2 `SqlDialect.window_order_item(…, range_frame, range_offset, …)` and every override / caller on the new contract (design Decision 7) — verify `poetry run basedpyright` shows no new error and the existing NULL-placement tests pass
- [x] 2.3 `stating_nulls` takes the dialect; BigQuery leaves windows as written (design Decision 9); generator call site updated — verify 1.3 BigQuery passes

## 3. Snowflake

- [x] 3.1 `SnowflakeDialect.finish_window`: the narrow constant key (Decision 10), the rewrites and refusals of Decision 3 built from the rendered window, the injected `RANGE` frame removed — verify 1.1, 1.3, 1.4 pass
- [x] 3.2 Run 1.5 against live Snowflake (`SLAYER_SNOWFLAKE_CONNECTION=slayer_test poetry run pytest tests/integration/test_integration_snowflake.py -m integration`) and the gate rows `SLAYER_GATE_ENGINES=snowflake SLAYER_SNOWFLAKE_CONNECTION=slayer_test poetry run pytest tests/integration/test_integration_ossie_gate.py -m integration -k "VALUE or RUNNING or RANGE"` — verify all pass

## 4. BigQuery

- [x] 4.1 `slayer/sql/dialects/bigquery.py`: no-clause route under `RANGE` (Decision 8), orderless rules (Decision 11) — verify 1.2, 1.3 pass
- [x] 4.2 After the PR exists: CI `bigquery-example` runs 1.6 — verify green; a failing BigQuery premise is a plan change to raise, not to route around

## 5. Docs

- [x] 5.1 `docs/database-support.md` § Window functions: the Snowflake bullet states the rewrites and refusals and the constant key for orderless windows; a BigQuery bullet states the `RANGE` NULL placement and orderless rules; the NULL-placement bullet names BigQuery under `RANGE` — verify `poetry run pytest tests/test_doc_examples.py` passes

## 6. Gates

- [x] 6.0 `.github/workflows/ossie-compliance.yml`: nightly cron `17 3 * * *` → `17 18 * * *` (weekly `41 5 * * 1` unchanged) — verify the workflow file parses (`yq` / `actionlint` if present)
- [x] 6.1 Local test scope per the flow (`la-affected-tests --base main` + the files above), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` — verify all green
- [x] 6.2 Before merging: dispatch `ossie-compliance.yml` on the branch — verify green on all seven server engines
