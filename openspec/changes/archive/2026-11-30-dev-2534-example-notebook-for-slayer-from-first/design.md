## Context

The post draft is `external-brain-prototype/SLayer blog series/1 What a semantic layer is for.md` (notes vault).
A probe on `main` against the 3-year notebook demo ran every query in it: all run; `cumsum` with no time dimension
raises `TimeAxisError`. The notebook demo has 3 years of data (5 stores with sales) where the post's tables came from
the 2-year CLI demo; regenerating the post from the notebook is DEV-2533's job.

No `slayer/` code changes, so no architecture element or arc42 principle applies.

## Goals / Non-Goals

**Goals:**
- Every query of the post runs in the notebook, in the post's order, with saved outputs.
- Every claim of the post is a plain `assert` in the notebook, so `tests/integration/test_notebooks.py` fails if it
  stops holding.

**Non-Goals:**
- No `.md` companion page and no docs nav entry.
- No separate pytest for the claims.
- No change to the post itself (DEV-2533).

## Decisions

- **Metric entries use `alias`, not `name`** (default): `name` is deprecated and emits
  `DeprecatedInputFutureWarning`; the notebook must not demonstrate deprecated input.
- **Re-aggregation partitions by `stores.id`, not `stores.name`** (default): a store name is not a key, so
  `partition_by=stores.name` correctly emits `AssociatedGrainWarning` (the name does not determine the region);
  `stores.id` gives identical values with no warning.
- **Claims are asserted inside the notebook** (default): the issue says so, and the notebook harness already runs
  them — no new test code.
- **Notebook added to `NAV_EXEMPT`** (default): the issue keeps it out of the nav, and
  `test_every_docs_page_is_in_the_nav` fails otherwise. Terse comment, no issue key.
- **Filter threshold stays at 1,000,000** (default): on the 3-year demo it still removes a store (New Orleans).
- **Naive SQL runs first, via `duckdb` on `setup_jaffle.DB_PATH`, in a closed `with` connection** (default): avoids a
  same-process connection-configuration clash with the engine's DuckDB connection.
- **The filtered result is asserted to be a non-empty proper subset of the unfiltered rows** (codex): otherwise the
  "filter only removes rows" check could pass vacuously if the demo data changed.

## Risks / Trade-offs

- [Demo data drift changes the numbers] → claims are asserted relationally (greater-than, equality, subset, sums to 1),
  never against literal values.
