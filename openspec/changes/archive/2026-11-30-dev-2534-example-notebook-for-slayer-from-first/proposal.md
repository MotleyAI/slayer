## Why

The first post of the "SLayer from first principles" blog series shows SLayer queries and their results and makes
claims about them (no fan-out, compositionality, fail closed). A notebook that runs every example and asserts every
claim keeps the post honest: its tables come from the notebook, and the notebook suite fails if a claim stops holding.

## What Changes

- New notebook `docs/examples/18_first_principles/first_principles_nb.ipynb` running every code example of the post
  on the shared Jaffle Shop demo, with the post's claims as `assert`s and executed outputs saved.
- `tests/test_docs_guards.py`: the notebook joins `NAV_EXEMPT` — it stays out of the docs nav for now.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None — docs-only change (`skip_specs: true`).

## Impact

- `docs/examples/18_first_principles/` (new), `tests/test_docs_guards.py`.
- Runs in the integration job via `tests/integration/test_notebooks.py` with no harness change.
- No production code changes.
