## Why

The second post of the "SLayer from first principles" blog series (expressions: fields, aggregates and grain) shows
SLayer queries, their results and three refusals, and makes claims about them. A notebook that runs every example and
asserts every claim keeps the post honest: its tables come from the notebook, and the notebook suite fails if a claim
stops holding. The series gets one folder, with notebooks named by part.

## What Changes

- Rename `docs/examples/18_first_principles/first_principles_nb.ipynb` to `1_semantic_layer_nb.ipynb` (content
  unchanged), so the series folder lists in series order.
- New notebook `docs/examples/18_first_principles/2_expressions_nb.ipynb` running every code example of the part-2 post
  on the shared Jaffle Shop demo, in the post's order, with the post's claims as `assert`s and executed outputs saved.
- `tests/test_docs_guards.py`: `NAV_EXEMPT` names both notebooks in place of the old path; neither is in the docs nav.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None — docs-only change (`skip_specs: true`).

## Impact

- `docs/examples/18_first_principles/` (one rename, one new notebook), `tests/test_docs_guards.py`.
- Both notebooks run in the integration job via `tests/integration/test_notebooks.py` with no harness change.
- No production code changes.
- The post's text changes this requires (one query, the stores-without-orders prose, the tax bound wording, notebook
  paths) are recorded on DEV-2552.
