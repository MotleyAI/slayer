## Why

The engine refuses a key it should accept when the grain it is judged against determines the key but the key is not spelled as a member. This applies to an aggregation's `partition_by=`, a rank-family transform's `partition_by=`, and a measure-level window's partition and order keys. Examples: `partition_by=lower(orders.city)` beside the dimension `orders.city`, a key with an attached aggregate, `customers.region` beside `customers.id`, the year bucket beside a month time dimension. The same key spelled as a declared dimension already runs, and the same aggregate already runs as a computed dimension. So the refusals are about spelling (semantics Axiom 2.7) and position (Axiom 13, Law 4), not typing.

## What Changes

- A partition key is a row-level expression like any other column-valued parameter (Axioms 2.3, 2.4, 13): the binder stops refusing keys that carry an attached aggregate or transform.
- One determination predicate (semantics Axiom 5) decides when a grain determines a key. It covers:
  - a member;
  - a literal;
  - a calendar-coarser bucket of a member bucket;
  - a field the members pin over provably to-one hops;
  - an aggregate whose grain it determines;
  - a transform whose result grain it determines;
  - a row-level combination of these.
- Which keys it judges:
  - Combined-consumer partition keys must be determined by the query grain, not be query dimensions.
  - Rank-family `partition_by=` keys must be determined by the operand grain, not be operand-grain members (Axiom 11.2).
  - Measure-level window partition and order keys must be aggregate-valued or determined by the operand grain (Axiom 11.7).
- How a determined key that is not a member is evaluated:
  - The reader evaluates it at each of its cells as a hidden field, and the partitioned producer joins back on that value. The query grain stays as written: no other term sees the key.
  - Rank and window operand domains carry the key the same way.
  - A calendar-coarser key is re-bucketed from the member bucket it nests over.
  - A key pinned across an untrusted to-one hop follows the existing to-one input policy.
- Undetermined keys keep the existing typed errors. The transform and window errors say "determined by" in place of "member of".
- `architecture/semantics.arc42.md`: the preamble and Axioms 5, 11.2 and 11.7 are reworded to define determination and order grains by it.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/partitioned-aggregates`:
  - Combined-consumer keys are judged by determination.
  - Keys may carry attached aggregates and transforms.
  - Transform keys bind like aggregate keys without the aggregate-bearing refusal.
  - A determined key executes as its by-name spelling.
- `queries/transforms`: rank-family partition keys are judged by determination against the operand grain.
- `queries/attribution-modes`: the transform partition-key scenario is reworded for determination.
- `queries/window-functions`: window partition and order keys are judged by determination against the operand grain.

## Impact

- Code:
  - `slayer/engine/binding.py`: the partition-key binding.
  - `slayer/engine/bind_inputs.py`: partition-key validation.
  - `slayer/engine/elaborate_env.py`: the partition-key, transform-key and window-key checks.
  - `slayer/engine/cardinality/relationship_safety.py`: the determination predicate.
  - `slayer/engine/compile/`: carrying a determined key at the reader.
  - `slayer/sql/generator.py`: the join-back on a value slot.
- Docs: `docs/concepts/expressions.md` and `slayer/memories/help_content/04_transforms.md`.
- Coordination: a parallel filter-typing change calls the same non-raising determination predicate as its "valid as a measure" arm.
