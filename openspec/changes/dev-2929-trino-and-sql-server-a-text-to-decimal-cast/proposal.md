## Why

Trino, Presto, Athena and SQL Server cannot cast exponent text (`'1e30'`) to `DECIMAL`, so SLayer shifts its digits as
text, and Redshift's `TRY_CAST` does the same through its own copy of the shift. A scalar SQL expression cannot name a
value, so every step of the shift is pasted in full wherever a later step reads it, and the copies multiply: one cast
over a column emits about 131 KB of SQL on Trino, 140 KB on SQL Server and 88 KB for Redshift's `TRY_CAST`. About 11
such casts in one query exceed Trino's 1,000,000-character limit (`QUERY_TEXT_TOO_LARGE`), so the cast matrix no longer
runs as one Trino query (DEV-2929, found on DEV-2853).

## What Changes

- A dialect hook computes a value once: on Trino, Presto and Athena a one-element `transform` lambda; elsewhere the
  value is written out at each read, as today.
- One shared digit shift, built on a fixed-width zero pad, replaces the three-branch shift and Redshift's own copy; each
  of its steps reads the input a fixed number of times, and the cast's input is bound once.
- On Trino, Presto and Athena a text-to-DECIMAL cast's input appears once in its SQL; on SQL Server and in Redshift's
  `TRY_CAST` a fixed number of times, so the SQL grows linearly with the input.
- Fixed: an exponent outside `INT` (`'1e-2147483649'`, `'1e2147483648'`) no longer fails the cast or yields NULL where
  the value rounds to 0, and no longer raises an internal error on Trino; a huge positive exponent overflows as any
  value past the precision does.
- Fixed: on Presto a `CHAR` value casts to `DECIMAL` (it failed for every value: `strpos` refuses `CHAR`).
- No cast's value, type or error changes otherwise.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/casts`: a text-to-DECIMAL cast's SQL grows linearly with its input (ADDED requirement); an exponent of any
  size reads exactly, rounding to 0 or overflowing as its value does.

## Impact

- `slayer/sql/dialects/base.py`: the `bind` hook, the shared shift, `build_decimal_cast`.
- `slayer/sql/dialects/trino.py` (Presto family, Athena included): the lambda `bind`; the input read as `VARCHAR`.
- `slayer/sql/dialects/redshift.py`: `_exponent_plain` removed; `_decimal_text_try_cast` uses the shared shift and
  reads the shifted text a fixed small number of times.
- `slayer/sql/dialects/tsql.py`: unchanged hooks; its emitted cast SQL shrinks.
- Tests: `tests/dialects/test_exponent_decimal_text.py`, new emission-size tests, `tests/test_law_ast_dialect_hooks.py`
  coverage, live Trino / Presto / SQL Server / Redshift suites.
