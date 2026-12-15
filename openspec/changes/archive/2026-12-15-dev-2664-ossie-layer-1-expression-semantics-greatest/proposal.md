## Why

Ossie's frozen 0.3.0 expression language fixes the meaning of `GREATEST` / `LEAST` (NULL if any argument is NULL, SQL:2023 T054) and of `ROUND` ties on exact binary values, and refuses a query written as a portable expression. SLayer contradicts it on these points, and the re-vendored gate carries them as strict expected failures naming DEV-2664.

## What Changes

- **BREAKING (results):** `greatest` / `least` return NULL when any argument is NULL, on every dialect that translates them, in every position. Before, NULL arguments were skipped. No stored file is rewritten; the release note states the change.
- **BREAKING (results):** `round(x, d)` breaks an exact tie of a DOUBLE / FLOAT value, as stored, away from zero on every Tier-1 dialect (MySQL and ClickHouse rounded such ties to even). `round(x)` means `round(x, 0)`.
- The native validity check refuses an `OSSIE_SQL_2026` field or metric expression that is a query (a `SELECT`, a set operation, a `VALUES` list, a projection list, a clause, or a subquery), as upstream's validator does. The `SELECT` carve-out is removed.
- `::` stays a SLayer spelling under the default conformance; it remains refused in Ossie portable SQL and under both strict conformances.
- The Layer 1 gate gains rows that discriminate `GREATEST` / `LEAST` with a NULL argument, `ROUND` of exact DOUBLE ties, ISO `DAYOFWEEK` on a Sunday, `DATEDIFF` boundary counting, and the grammar's refusals, on every Tier-1 engine. Every gap attributed to DEV-2664 is removed.
- Docs: `docs/concepts/references.md` and `docs/upgrading/2.0.md` state the new `greatest` / `least` and `round` meaning.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/scalar-functions`: `greatest` / `least` NULL semantics; `round` tie rule for floating-point values and the one-argument form.
- `models/semantic-model-documents`: the native validity check refuses a query in a portable expression, as upstream's validator does.
- `compatibility/ossie-compliance`: Layer 1 rows pin the re-vendored expression semantics on every Tier-1 engine.
- `queries/expression-grammar`: the grammar's refusals hold under both strict conformances; `::` stays a SLayer spelling under the default.

## Impact

- `slayer/sql/dialects/` (the extremum builder and per-dialect flags; MySQL and ClickHouse rounding), `slayer/sql/render/row_expr.py` (one-argument `round`), `slayer/core/ossie_validity.py` (query-shape rule).
- Tests: the Ossie gate declarations, the Layer 1 manifest, the validity parity tests, scalar-function and dialect emission tests.
- Users: results change where a `greatest` / `least` argument is NULL, and where `round` meets an exact floating-point tie on MySQL, ClickHouse and (one-argument form) Postgres. A stored Ossie document with a query in a portable expression becomes unloadable with the error, as any tightened validity rule does.
