## Context

See proposal.md (Why). Every key judged against a grain of cells is checked either for membership or for spelling:

- `binding._bind_partition_keys` refuses an aggregate- or transform-bearing key unless it is identical to a declared dimension.
- `bind_inputs._validate_partition_keys` requires a transform key to be a query dimension or time dimension.
- `elaborate_env.check_combined_partition_keys` requires each combined-consumer key to be a query dimension.
- `check_transform_partition_keys_in_operand_grain` and `check_window_keys_in_operand_grain` require operand-grain membership.

The by-name spelling of every refused key runs. A combined consumer whose key is no host grain slot fails in `generator` at "Combined regroup attach is missing a host / producer grain slot for its join-back".

The engine already has a determination predicate, `cardinality.relationship_safety.undetermined_witness` / `grain_determines` (Axiom 1 over dependency closures; it treats an aggregate as determined through its partition keys). Aggregation parameters and re-aggregation outer keys already use it.

## Goals / Non-Goals

**Goals:**
- One predicate decides "this grain determines this key", and every key check calls it.
- A determined key is read at the reader's cells. The grain stays as written.

**Non-Goals:**
- Result-key naming of aggregate-bearing keys (DEV-2522).
- Ranking keys (DEV-2436, done).
- Filter typing order (DEV-1997, which consumes the predicate).

## Decisions

Decisions log. Tags: `(user)` the user's choice; `(default)` an obvious default; `(codex)` a Codex finding folded in; `rejected (codex)` a Codex finding rejected.

1. **Structural fix over instance fixes.**
   - Symptom: a partition key is refused unless it is spelled as a dimension, and aggregate-bearing keys are refused outright.
   - Cause: membership and spelling checks stand where the algebra asks for determination (Axioms 1, 2.3, 2.7, 10, 13; Law 4). Aggregation parameters and re-aggregation outer keys already use determination.
   - Fix: one determination predicate, called by every key check, plus a carrier that reads a determined key at the reader's cells.
   - Deleting the binder refusal also restores engine Principle 9: user-facing algebra type errors raise in the checker. (default)
2. **"Determined" is the full Axiom 1 predicate.** It includes fields the members pin over provably to-one hops, not only row-level expressions of dimensions. Options: the issue's literal cases with a narrower predicate; or the one predicate. (user)
3. **Rank-family `partition_by=` is in scope.** Its keys are judged by determination against the operand grain (Axiom 11.2). Options: include; or leave for a separate issue. (user)
4. **Keys may carry transforms.** Axiom 2.3 defines attached constituents as "an aggregate or transform". The predicate judges a transform by its result grain (Axiom 11), as it judges an aggregate by its grain. (default)
5. **Calendar-coarser buckets count as determined.** A member bucket determines every bucket of the same source whose granularity it nests into (the existing `nests_into`, custom granularities included). Week does not nest into month. Options: include, amending E2; or a separate issue. (user)
6. **Measure-level window partition and order keys are in scope.** Axiom 11.7. Options: include; or a separate issue. (user)
7. **Carrier value, not hidden dimension.** The reader evaluates a determined non-member key at each of its cells as a hidden field (Axiom 13). The partitioned producer joins back on that value, so the query grain stays as written. The same applies to rank and window operand domains.
   - The alternative was adding the key to the query grain as a hidden dimension. It was rejected because it changes the grain other terms read: default grains, full-grain classification, row supply, population inference and transform domains (Codex F1).
   - (user; reverses an earlier default after Codex F1)
8. **Settle nested grains first.** Every aggregate nested in a key is grained before the key is judged: an ungrained one takes the original query grain. This avoids the Axiom 9 self-reference, and the "ungrained inner" scenario is tested by execution. (codex)
9. **Untrusted to-one pins.** A key pinned across a to-one hop that is not trusted follows the existing to-one input policy: one matching value per row by default, refused under `to_many_handling: "error"`. It never splits or multiplies a cell on data violating the declared cardinality (Axiom 4). (codex)
10. **Cross-dataset coordinates.** A cross-dataset aggregate's determined key is carried in both the reader's and the home's coordinates, and keeps the Axiom 8 mode gate exactly as the by-name spelling's key does. (codex)
11. **Coarser buckets are re-bucketed from the member bucket.** A calendar-coarser key is computed from the member bucket it nests over, never from the raw source, so synthetic spine cells carry it. (codex)
12. **Tightened scenarios.** Filter, order and sibling scenarios assert row order, exact columns and metadata, unchanged row count and sibling values, and parity with and without an explicit population. (codex)
13. **Explicit window frame.** The window order-key scenario states SQL's default `RANGE … CURRENT ROW` peer-inclusive frame. (codex)
14. **Spec deltas already cover the specs.** The transforms and window-functions specs still require membership. Rejected: this change MODIFIES both. rejected (codex)
15. **Undetermined keys keep the existing error wording.** That is "is not a query dimension", and "bucket … is not one of the query's time dimensions". The transform error becomes "is not determined by the transform's operand grain (…)", with the same remedy; the window error says "determined by". (default)
16. **One non-raising legality predicate.** It returns the first undetermined sub-key; each raising check wraps it. DEV-1997's filter typing calls it as its "valid as a measure" arm, as agreed with that change's session. (default)
17. **Align three existing tests.**
    - `tests/test_dev1953_partition_alias.py::test_aggregate_element_names_the_computed_dimension_remedy` asserts the two formulas bind.
    - `tests/test_dev1953_partition_membership.py::TestNonMemberRejected::test_dimension_position_computed_dimension` moves to accepted, asserting the oracle ranks.
    - The `check_transform_partition_keys_in_operand_grain` row of `tests/_dev1871_raise_ledger.py` gets the "is not determined by" wording.
    - (user)
18. **arc42 wording, applied verbatim to `architecture/semantics.arc42.md`.**
    - E1, §1 preamble: replace "grains form a lattice under set inclusion, and broadcast is the coercion from coarser to finer." with "grains are ordered by determination (Axiom 5), and broadcast is the coercion from coarser to finer." (user, approved wording)
    - E2, Axiom 5, inserted after "One combination of grain values is a cell.": "A grain **determines** a key with one value per cell: a member, a literal, a coarser calendar bucket of a member bucket, a field its members pin over provably to-one hops (Axiom 1), an aggregate or transform whose grain it determines (2.3), or a row-level combination of these (2.2). A grain is coarser than any grain determining each of its members; adding a key it determines changes none of its cells." (user, approved wording)
    - E3a, Axiom 11.2: replace "must name operand-grain members." with "each key must be determined by the operand grain (Axiom 5)." (user, approved wording)
    - E3b, Axiom 11.7: replace "each key is aggregate-valued or an operand-grain member" with "each key is aggregate-valued or determined by the operand grain (Axiom 5)". (user, approved wording)
    - E4: append `[enforced: test:tests/test_dev2426_determined_partition_keys.py]` to the tag lists of Axioms 5, 11 and 13. (user, approved wording)

## Risks / Trade-offs

- [The join-back's host side becomes a value slot. A key with an attached aggregate must be attached at the reader before the producer joins on it, which may need a later stage (engine P6).] → The planner assigns the stage per value. The scenarios with attached and transform keys pin execution on SQLite and DuckDB.
- [Operand domains: a key that only the union of several inner grains determines cannot be pushed into any one inner aggregate.] → The domain carries the key evaluated per domain cell. The union-only scenario pins it.
- [Overlap with DEV-1997 in `elaborate_env` typing.] → Whichever change lands second merges `type_position_conjunct`. The predicate's contract (non-raising, returns a witness) is fixed here.
- [Raw-rows mode (`distinct_dimension_values=False`).] → Verify during implementation that the carrier never adds a column or row there. If partitioned aggregates are legal in raw rows, stop and ask.
