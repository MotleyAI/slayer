## Why

When an attached aggregate keys another attached aggregate, the statement holds the inner producer twice, under two
CTE names with identical bodies: once for the outer plan, once inside the producer that reads it. Results are correct,
but the database computes the aggregate twice. The cause is structural: a producer's root is stored relative to the
plan reading it, so one producer reached from two plans gets two reuse identities.

## What Changes

- A producer's root is no longer stored relative to its reader. `RegroupAttachPlan.producer_root_dataset` is removed;
  a derived `producer_root` names the producer plan's own dataset, and an attach whose producer plan has none is
  refused when built.
- Producer reuse identity is the producer's kernel and planned body only, so one producer read from several plans is
  rendered once and shared.
- The producer render bundle and the statement-read root walk read the same derived root, with one rule each instead
  of a host-relative and a target-rooted branch.
- Engine principle 4 states that a producer interns by its body alone, enforced by a new test.

## Capabilities

### New Capabilities

### Modified Capabilities
- `sql/statement-assembly`: adds the requirement that a producer is emitted once per statement and read from every
  plan that reads it.

## Impact

- `slayer/ir/planned.py` (attach plan shape, producer identity, keys-by-root walk), `slayer/engine/compile/stages.py`
  (attach construction), `slayer/sql/generator.py` (producer render bundle).
- Emitted SQL: fewer CTEs where a producer is read from two plans; no result changes.
- Tests reading `producer_root_dataset` move to `producer_root`.
- `architecture/python.engine.arc42.md` principle 4.
- Remaining duplicate CTE bodies with other causes are DEV-2541.
