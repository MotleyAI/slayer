## Why

An explicitly grained aggregate is accepted as a computed dimension and inside `year(…)`, but refused as soon as it
is bucketed: as a `time_dimensions` field, as a `date_trunc` dimension, nested in any expression, or as a measure.
This blocks the standard cohort query (orders grouped by the month of each customer's first order), and makes
legality depend on which date function wraps the value — a closure violation (semantics Axioms 9, 13; Law 4).

## What Changes

- A time bucket `date_trunc(unit, x)` takes its operand's phase, like every other scalar: a row value over a
  row-level operand, an attached value over an attached one, a measure value over an aggregate. It is legal wherever
  `year(x)` is.
- A time dimension's field may be any expression legal in dimension position: an explicitly grained aggregate (or a
  transform over such aggregates) is broadcast onto its home's rows and bucketed per row, in `time_dimensions`
  entries and `date_trunc` dimensions alike. The cohort-month query works, and every time position (`date_range`,
  `whole_periods_only`, time-ordered transforms, `window=`, `first` / `last`, downstream stages, the spine) treats
  such a bucket as it treats a column's.
- A time dimension is typed as a computed dimension: an ungrained aggregate in it, or an aggregate in it under raw
  rows, fails with the computed-dimension typed errors.
- A `date_trunc` order key with no matching projected time dimension whose operand reads an aggregate is an ordinary
  expression order key.
- Retired refusals: "A time dimension is row-level; its expression reads an aggregate or transform." and the
  wrong-shape error for a well-shaped `date_trunc` over an aggregate.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/time-dimensions`: a time dimension's field may read grained attached values; functional form, error
  surface and order-key rules follow; a new requirement covers buckets of attached values in every time position.
- `queries/time-points`: a granularity call takes its operand's phase in every position.
- `queries/date-functions`: `date_trunc` is the same bucket in every position its operand is legal in.

## Impact

- Engine: the time-bucket key's phase; the binder's `date_trunc` refusal and the time-dimension row-level check
  (removed); time dimensions in the dimension-position typing and regroup discovery; one prebound key rewrite carrying
  the active time bucket; walks over the bucket; bucket provenance (granularity, zone) typed through value-picking
  aggregations; the `date_trunc` order-key fallback.
- Tests: a new executed suite (SQLite, DuckDB); one aligned `test_dev2119` test; the raise ledger.
- Docs: `docs/concepts/time.md`, `docs/concepts/queries.md`.
- Architecture: enforced-test lines on semantics Axiom 13 and engine Principle 6.
