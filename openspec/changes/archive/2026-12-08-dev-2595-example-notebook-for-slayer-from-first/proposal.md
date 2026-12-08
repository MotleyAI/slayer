## Why

The fourth post of the "SLayer from first principles" series (population and association: which rows a query returns,
and how to-many joins are crossed) needs a notebook that runs its examples on the demo and asserts its claims. Probing
them found two defects the post would show: `to_many_handling: "error"` refuses an associated dimension with an untyped
`SlayerError` in retired "broadcast" wording, raised outside the checker, and the `semi_join_pushed` warning of a
query-declared INNER join names its filter by an internal label (`_arith_is not`).

## What Changes

- New notebook `docs/examples/18_first_principles/4_association_nb.ipynb` running every example of DEV-2595 with each
  check an `assert`; not in the docs nav (`NAV_EXEMPT`).
- Under `to_many_handling: "error"`, an implicit dimension the aggregate's home does not determine is refused in the
  checker with `AssociationError` (a `QueryTypeError`), worded without "broadcast"; the refusal in the query engine is
  removed.
- A query-declared INNER join's `semi_join_pushed` warning names its filter `<dataset>.<relationship>.<key> is not null`.
- Parts 1–3 notebooks re-executed; outputs unchanged except reworded refusal text.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None: `queries/attribution-modes` already requires a typed error under `to_many_handling: "error"`; the fixes bring the
code into line with the specs (`skip_specs: true`).

## Impact

- `slayer/engine/elaborate_env.py`, `slayer/engine/compile/stages.py`, `slayer/engine/query_engine.py`,
  `slayer/engine/bind_inputs.py`, `slayer/core/errors.py` (docstring).
- Tests: two regression tests; existing tests pinning the old refusal text aligned; `tests/_dev1871_raise_ledger.py`;
  `tests/golden/dev1900_sql_baseline.json` regenerated; `tests/test_docs_guards.py`.
- Docs: `docs/examples/18_first_principles/`.
- Callers catching `SlayerError` are unaffected (`AssociationError` subclasses it).
