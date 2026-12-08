## 1. Tests (pr-tests stage; all fail before implementation)

- [x] 1.1 Parser unit tests: `x in y` / `x not in y` equal `contains(y, x)` / `not contains(y, x)` as nodes and carry the list-membership marker; `x = ANY(y)` carries it too; `nonossie_spellings` records `IN <list>`; `(a, b)`, `[…]`, `'…'`, `{var}` and `({var})` right-hand sides parse as before; `x in y and z` groups as `(x in y) and z`; `x in (y)` and `x in (y + z)` fail naming `x in y`; `x in (a, b)` with non-literals keeps today's message; `x in f(y)` parses as membership. Verify: they fail before 2.x.
- [x] 1.2 Text-writer tests: canonical, statement and identity text write a marked call (from `in`, `not in` and `= ANY`) as `x in y` / `not x in y` and re-parse to the marked tree; the legacy result-name seed equals `contains(y, x)`'s. Verify: they fail before 2.3.
- [x] 1.3 Contractors fixture (DuckDB, unit): `'go' in skills`, `'go' not in skills`, `'go' = ANY(skills)` equal the `contains` forms (Dee's NULL list included); `'A' in team`, `'A' = ANY(team)` and `1 in id` raise `ListTypeError` naming the spelling and suggesting `contains`; `contains(team, 'A')` keeps its substring meaning; on SQLite `'go' in skills` raises the same list error as `contains(skills, 'go')`; `conformance="ossie-l3"` refuses `'go' in skills` with `E_INVALID_QUERY`. Verify: they fail before 2.x.
- [x] 1.4 Jaffle demo (DuckDB, unit): `'<sku>' in orders.item_skus` (a SKU present in the demo) as a filter equals `contains(orders.item_skus, '<sku>')`; with population `customers`, `'cancelled' not in collect(orders.status, partition_by=customers.id)` equals `not contains(...)` and hand SQL; on the contractors fixture, `1 not in collect(assignments.id, partition_by=contractors.id)` keeps contractor 4, whose collected list is empty (the demo has no customer without orders). Verify: they fail before 2.1.
- [x] 1.5 Stored definitions: a derived field `'go' in skills` keeps its meaning through canonicalisation (root-relative rewrite); a derived field `'A' = ANY(team)` stays refused after save and reload (at save where list typing runs then, else at query). Verify: they fail before 2.x.
- [x] 1.6 SLayer SQL: `SELECT … WHERE 'go' IN contractors.skills` runs, prints with `in`, and the printed statement returns the same rows. Verify: it fails before 2.x.

## 2. Implementation

- [x] 2.1 `slayer/core/syntax.py`: a dedicated non-identity list-membership field on `ScalarCall` (not `written`); `_IN_LIST`'s last alternative `_concat_level` building the marked `contains(y, x)` via `_spelled_call("IN <list>", …)`, negated for `not in`; the `= ANY(…)` rewrite marks its call. Verify: 1.1 passes.
- [x] 2.2 `slayer/core/syntax.py`: the `x in (y)` refusal for exactly one non-literal item names `x in y`. Verify: the hint tests in 1.1 pass.
- [x] 2.3 `slayer/core/syntax.py` `_render`: CANONICAL, STATEMENT and IDENTITY write a marked call as `x in y`; LEGACY writes `contains(y, x)`; check every tree rewrite keeps the marker. Verify: 1.2 and 1.5's canonicalisation test pass.
- [x] 2.4 List-only check: one helper in `slayer/engine/binding.py` (bound first argument, field-type function, written spelling → `ListTypeError` unless `list_valued`), called from `_bind_scalar` for a marked call before list coercion; the marker never reaches `ScalarCallKey`. Verify: 1.3, 1.4, 1.5 and 1.6 pass.

## 3. Docs and gates

- [x] 3.1 `docs/concepts/filters.md` "List fields": the `in` spelling beside `contains`; `in` and `= ANY` take only lists. `docs/concepts/references.md` lists section: one line on the synonym. Verify: the pages build in the docs nav unchanged.
- [x] 3.2 Run the local test scope (`la-affected-tests`), `ruff check slayer/ tests/`, `basedpyright` (no new errors vs baseline) and `la-arch-check`. Verify: all green.
