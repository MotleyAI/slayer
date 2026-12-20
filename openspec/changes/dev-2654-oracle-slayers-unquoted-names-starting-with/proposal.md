## Why

On Oracle, any statement holding an unquoted name that starts with `_` fails with `ORA-00911: invalid character`
(DEV-2654). SLayer mints such names in many places: derived-table and CTE aliases (`_outer`, `_stage_inner`,
`_cm_<dataset>_windows`, `__slayer_spine`, `__slayer_stage_<name>`), columns (`__slayer_row_id`, `__slayer_id_<i>`,
`_w_value`, …), and the aliases of statements rendered outside the query pipeline (type probes, validation wraps,
column-type probes, row/distinct counts). Oracle accepts every one of them quoted.

The cause is structural: sqlglot's Oracle generator quotes an identifier only when it is reserved or starts with a
digit; it does not know that Oracle reads unquoted only a name that starts with a letter. Every render path that targets
Oracle inherits the gap, so renaming minted names at their sources would need dozens of edits and recur with the next
one.

## What Changes

- An identifier SLayer emits for a database that declares the names it reads unquoted (Oracle) and cannot read it
  unquoted is emitted quoted, exactly as written, at
  every occurrence and on every render path (the query statement, probes, validation and introspection statements).
- Oracle declares the names it reads unquoted (a letter of any script, then letters, digits, `_`, `$`, `#`); every
  other name is quoted on Oracle: leading `_`, `$`, `#`, a digit, or any other non-letter.
- On Oracle, a `SELECT` without a `FROM` (the `_base` placeholder of a query whose only metrics live on related
  datasets) reads `FROM dual`: Oracle before 23ai refuses it (`ORA-00923`).
- No other dialect's emitted SQL changes; no minted name changes.

## Capabilities

### New Capabilities

### Modified Capabilities
- `sql/statement-assembly`: gains the requirement "An emitted identifier is one the database reads".

## Impact

- `slayer/sql/dialects/base.py`: the per-dialect declaration of the names a database reads unquoted.
- `slayer/sql/dialects/oracle.py`: Oracle's declaration (its existing plain-identifier rule, shared with
  `apply_session_overrides`).
- `slayer/sql/dialects/__init__.py`: the idempotent installer, beside `install_reserved_keywords`, that makes sqlglot
  quote such names for the dialects that declare them.
- `slayer/sql/dialects/base.py`, `oracle.py`, `__init__.py`: a per-dialect declaration that a `SELECT` needs a `FROM`,
  Oracle's, and an idempotent installer adding `FROM dual` through sqlglot's `Select` transform.
- Tests: a new unit test file for the emission rule; `tests/integration/test_integration_oracle.py` gains the four
  shapes live; any existing test pinning unquoted Oracle text is aligned (with approval).
- No API, storage or result-shape change.
