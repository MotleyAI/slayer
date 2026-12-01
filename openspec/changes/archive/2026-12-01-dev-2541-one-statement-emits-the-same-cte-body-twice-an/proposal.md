## Why

Some statements hold two CTEs with identical bodies under different names: results are correct, but the database
computes the same relation twice. A census of the unit suite finds 277 such statements in 86 tests, from three causes:
an aggregate planned twice because its grain is spelled two ways, a producer planned twice because it carries a moved
spine frame it never reads, and separate plans that each render an equal row relation that nothing shares.

## What Changes

- Every emitted statement shares its relations: a CTE equal to an earlier one (body, column list, quoting) is dropped
  and every reference to it — in other CTEs and in the final select — reads the survivor. A recursive CTE is never
  shared.
- An aggregate whose grain is defaulted to its producer's own grain is planned once, as its bare spelling; a written
  grain keeps its own spelling and diagnostics, and aggregates needing a ranked or windowed kernel keep their grain.
- A plan carries the spine frame only when it reads the spine, so `time_shift`'s moved-frame evaluation reuses an
  axis-free producer instead of planning a second identical one.
- A suite-wide test law fails any test whose emitted statement holds two shareable CTEs with an equal definition.
- `architecture/python.sql.arc42.md` P11 states that each distinct relation is emitted once per statement, enforced by
  that law.

## Capabilities

### New Capabilities

### Modified Capabilities
- `sql/statement-assembly`: adds "Each distinct relation is emitted once per statement".
- `queries/partitioned-aggregates`: "Structurally identical producers render once" — a defaulted grain is the same as
  the bare spelling, and only a frame-bound rewrite that restricts the producer's rows keeps producers
  separate.

## Impact

- `slayer/sql/generator.py`, `slayer/sql/render/cte_assembly.py`: relation sharing at the statement's outermost
  assembly, before reachability, kept-stage and splice-conflict bookkeeping.
- `slayer/engine/compile/stages.py`: one canonical grain spelling in producer synthesis; the spine factor stamped only
  on plans that read the spine.
- Emitted SQL: fewer CTEs and different allocator suffixes in some statements; golden SQL baselines change. Executed
  values are unchanged.
- Tests: a new harness law in `tests/conftest.py`, case tests, re-blessed goldens.
