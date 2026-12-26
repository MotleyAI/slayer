# Contributing

The development guide lives in the repository's [CONTRIBUTING.md](https://github.com/MotleyAI/slayer/blob/main/CONTRIBUTING.md). It covers setup, tests, the living-architecture workflow and the pull request checklist.

## Adding a name to the expression language

A stored dataset, query or memory must keep working when SLayer reserves a new name in Mode B, the expression
language. `tests/test_library_growth.py` checks these rules.

- **A new function, or a new spelling of one,** needs nothing more. A dataset's own aggregation of that name still
  wins over it.
- **Any other new name**, such as a transform, date part, granularity or aggregation, needs a stored-upgrade migration
  that renames it in old stores. Register the migration in `MIGRATED` in `tests/test_library_growth.py`. A new
  built-in aggregation that a dataset's own aggregation of that name can shadow goes in `SHADOWABLE_AGGREGATIONS`
  there instead.
- **Every new name, functions included,** needs a granularity rename gate in `RENAME_GATES`, in
  `slayer/storage/granularity_rename.py`. Set it above every earlier gate, so the release raises the stored versions
  of datasets, queries and memories.
