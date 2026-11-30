## Why

The scheduled Ossie compliance run has been red since 2026-11-27: Snowflake and BigQuery reject window SQL SLayer emits (Snowflake: a cumulative `RANGE` frame on `LAST_VALUE` / `NTH_VALUE`; BigQuery: a `NULLS` clause under a `RANGE` frame). Live probes show these are instances of a class — each engine rejects further window shapes SLayer emits today (value functions under other `RANGE` frames, orderless windows) — which breaks `queries/window-functions`' "No window SHALL reach a database as SQL it rejects".

## What Changes

- Snowflake: value functions over a `RANGE` frame Snowflake refuses are rewritten exactly — `LAST_VALUE` over the running frame (written or default), `FIRST_VALUE` over `CURRENT ROW → UNBOUNDED FOLLOWING`, `NTH_VALUE` over the running frame (written or default) and over `RANGE CURRENT ROW` — and `NTH_VALUE` over any other `RANGE` frame but the whole partition is refused with a typed error naming the frame and Snowflake. The injected `RANGE` frame goes.
- Snowflake: an orderless ranking, offset or value function, and an orderless window with a frame that changes its value, order by one constant key (all rows peers).
- BigQuery: under a `RANGE` frame (written or the default of an ordered function) no order item writes a `NULLS` clause; a placement differing from BigQuery's own is stated by a NULL sort key, as on MySQL and SQL Server, also through the windowed-field round trip; an offset `RANGE` frame needing such a key keeps its typed refusal.
- BigQuery: an orderless `RANGE` frame is dropped (whole partition); an orderless ranking (but `ROW_NUMBER`), offset or value function, and an orderless `ROWS` frame other than the whole partition, are refused with a typed error naming the function or frame and BigQuery.
- Docs: `docs/database-support.md` § Window functions states the Snowflake and BigQuery rules.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/window-functions`: every database runs or refuses each window — orderless windows treat all rows as peers; Snowflake and BigQuery return values in the matrix; Snowflake's value functions over `RANGE` frames and BigQuery's NULL placement under `RANGE` frames gain scenarios.

## Impact

- Code: `slayer/sql/render/window.py` (the frame governing a window's value; the order-item hook's RANGE flag), `slayer/sql/dialects/base.py` (`window_order_item` contract, `stating_nulls` dialect-aware), `slayer/sql/dialects/snowflake.py` (`finish_window`), `slayer/sql/dialects/bigquery.py` (order items under RANGE, orderless windows), the `window_order_item` overrides and callers, `slayer/sql/generator.py` (`stating_nulls` call).
- Tests: new `tests/test_dev2530_window_frames.py`; `tests/test_dev2457_dialect_windows.py` (one Snowflake test aligned); `tests/integration/test_integration_snowflake.py`, `tests/integration/test_integration_bigquery.py`.
- CI: the scheduled `ossie-compliance.yml` turns green on all seven server engines. The nightly schedule moves to 18:17 UTC, clear of daytime PR CI.
