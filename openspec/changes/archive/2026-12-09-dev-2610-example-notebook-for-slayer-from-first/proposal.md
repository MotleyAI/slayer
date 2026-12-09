## Why

The fifth post of the "SLayer from first principles" series (how one expression is treated as a metric, an order key,
a dimension and a filter, and the three kinds of filter) needs a notebook that runs its examples on the demo and asserts
its claims, so the post's tables and errors come from current `main` and the notebook suite fails if a claim stops
holding. The draft's numbers were taken on a stale checkout and four of its examples did not exist yet.

## What Changes

- New notebook `docs/examples/18_first_principles/5_positions_nb.ipynb` running every example of DEV-2610 with each
  check an `assert`; not in the docs nav (`NAV_EXEMPT`).
- No engine change: every example runs on `main` as the post states. The one gap found (a population-less query
  reading a sibling stage in a filter or metric is refused) is DEV-2612; the notebook names its population there.
- Parts 1–4 notebooks re-executed; outputs unchanged.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None: documentation examples only (`skip_specs: true`).

## Impact

- Docs: `docs/examples/18_first_principles/5_positions_nb.ipynb`.
- Tests: `tests/test_docs_guards.py` (`NAV_EXEMPT`); the notebook runs in `tests/integration/test_notebooks.py`.
- Outside the repo: the post's draft is updated from the notebook's outputs.
