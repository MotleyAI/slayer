## Why

A newcomer run on Postgres (Dec 2026) found silent wrong answers: `sum(CAST(x AS NUMERIC))`, `x::numeric` and the
common `ROUND(AVG(x)::numeric, 2)` returned integers (`3.00` for `2.55`). The spec read a bare `DECIMAL` / `NUMERIC`
as `DECIMAL(38, 0)`. Agents write `::numeric` on Postgres to keep the fraction, and Postgres itself keeps it.

## What Changes

- A bare `DECIMAL` / `NUMERIC` keeps the value's fraction. Postgres renders its unconstrained `NUMERIC`. Every other
  dialect reads it as `DECIMAL(38, 9)`. **BREAKING** for a query that relied on a bare cast rounding to an integer.
- `DECIMAL(p)` stays `DECIMAL(p, 0)`, as in ANSI and Postgres.

## Capabilities

### Modified Capabilities
- `queries/casts`: "CAST has one meaning on every dialect" — the bare decimal rule and its scenario.

## Impact

- `slayer/sql/dialects/base.py` (`build_author_cast`, `BARE_DECIMAL_SCALE`, `unconstrained_decimal`),
  `slayer/sql/dialects/postgres.py`.
- Docs: `docs/concepts/references.md`, `docs/upgrading/2.0.md`.
