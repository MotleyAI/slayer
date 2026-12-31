## Why

Compiling a query on a wide query-backed dataset takes 5–13 s on `main`, a repeat costs the same, and executing the
SQL takes 0.1–0.6 s. A profile (DEV-2950) puts the time in work repeated inside one statement: the store deep-copies
every dataset on each of 16 identical loads, the SQL builders deep-copy the whole SELECT once per column, and facts
derived from a dataset are recomputed on every lookup. DEV-2948 will read query-backed datasets through SLayer on
every read, so this cost lands on each of them.

## What Changes

- One store load per statement: the bundle build remembers its `load_datasets` result, failures included.
- SQL builders are called once per clause, not once per column; `copy=False` only at sites still hot afterwards whose
  arguments are built fresh there.
- Facts derived from a dataset or bundle (the dataset map with list children, field indexes, windowed names, the
  default time dimension) are computed once per statement, in the existing statement-scoped memo.
- A dataset is bound once per variable layering per statement; a derived reference is expanded once per distinct
  request.
- Count-based tests pin each of the four; before and after timings are measured and reported on the issue.
- No behaviour changes: no requirement is added or modified (`skip_specs: true`).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. This is a performance change; every specified behaviour stays as it is.

## Impact

- Code: `slayer/engine/bundle_builder.py`, `slayer/engine/plan.py`, `slayer/engine/reference_closure.py`,
  `slayer/sql/generator.py`, `slayer/sql/naming.py`, `slayer/sql/zoned_reads.py`, `slayer/sql/field_expansion.py`,
  `slayer/ir/source_bundle.py`, `slayer/core/relationship_walker.py`, `slayer/core/models.py`,
  `slayer/core/source_names.py`.
- Architecture: no arc42 or model edit; no new import edge is planned (the memo already lives in `core`).
- Tests: new count-based and memo-on/off tests; no existing test is expected to change.
- No API, storage or dependency changes.
