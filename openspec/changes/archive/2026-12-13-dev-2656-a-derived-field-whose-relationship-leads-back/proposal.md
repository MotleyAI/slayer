## Why

A derived field whose definition follows a relationship back into the query's population breaks when it is reached over
the reverse of that relationship. From population `customers`, `orders.ccred` (defined `customer.credit` over the
many-to-one edge `customer`) fails in the database (`Table "customer" does not have a column named "credit"`), and when
the owner has a same-named column the field silently reads the owner's column instead. A canonical path spells a hop by
its edge name in both directions, so the `orders` occurrence is aliased `customer`, and the expansion door reads a stored
definition's leading qualifier that equals the owner's query alias as a self-reference — a query-frame artifact leaking
into a stored definition's namespace (semantics Axiom 1, §4 Principle 3).

## What Changes

- A stored definition's qualifiers (a field's expression and filter, a windowed field, a dataset filter) are read from
  its declaring dataset only: at most one leading hop naming the dataset itself, else a relationship path. The owner's
  query alias is never a qualifier — in SQL emission and in the planner's reference closure alike.
- The Mode-A door's separate raw pre-scan for relationship paths is removed; the expansion's crossed-path sink is the
  one discovery (sql Principle 4).
- The issue's query answers: under `associate`, `sum(customers.credit)` by `orders.ccred` gives `(10, 10)`, `(20, 20)`,
  `(NULL, 40)`; under `error` it stays refused.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/column-definitions`: "Revisits are frame-local" states that a definition's references are read from its
  declaring dataset whatever the spelling of the path it is composed onto, with scenarios reading back into the
  population.

## Impact

- `slayer/sql/field_expansion.py` (`_resolve_qualifiers`, `_process_reference_site`), `slayer/sql/scope.py` (the
  Mode-A door's pre-scan, `_register_relationship_paths`); every caller of the expansion door, including
  `slayer/engine/reference_closure.py`, benefits unchanged.
- Tests: a new module executing the scenarios on SQLite and DuckDB; the dual-scan test in
  `tests/test_dev1745_mode_a_door.py` is renamed and re-documented (assertions unchanged).
- No API, storage or documentation change (`docs/concepts/datasets.md` already states the behaviour).
