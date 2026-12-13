## Context

See proposal.md › Why. Current state:

- The elaborator's `default_nested_grains` gives every aggregate nested in another aggregate's source, parameters or
  partition key a grain, written or defaulted to the query grain (semantics Axiom 5).
- `_strip_redundant_partitions` (top level only) rewrites every row-attach root partitioned by exactly the query grain
  to `ungrained()`, through the deep `substitute_value_keys`, and carries its home by `rebuilt` → `homes.carried`.
  Nested occurrences are rewritten too, which breaks the invariant above:
  - q1: the outer aggregate's cross-dataset producer joins on an inline, ungrained `K` whose weight the regroup rewrote
    to an attached value; that rebuilt key has no home, and `_assert_total_routing` raises a bare `RuntimeError`.
  - q2: the parameter-grain check finds an ungrained aggregate as a weight's grain member and reads it as undetermined.
  - The user-written ungrained `K` fails identically: it is defaulted to `region`, then stripped.
- Producers express the same decision as a routing disposition: `_route_producer` passes `_producer_nesting_rule`, and
  a row-attach root at exactly the producer grain is routed `inline` with its key unchanged.
- The emitter never renders `AggregateKey.partition_keys` for an inline aggregate, so a grained root routed inline
  emits the same SQL as its stripped form.

Applicable principles: semantics Axioms 5 (ungrained takes the query grain) and 9 (closure), Law 6 (lowering
soundness: the inline route is a pure optimisation); `python.engine` P1 (typed pipeline), P4 (interning: one producer,
attached once per phase), P9 (algebra type errors raise in the checker); `python.ir` P3 (terms annotate keys; keys stay
the identity spine). No harness edits.

## Goals / Non-Goals

**Goals:**
- One mechanism for "compute this root inline at the enclosing grain": the routing disposition, at the top level as in
  producers. No key changes identity for it.
- A total-routing invariant that names exactly the roots routed inline.

**Non-Goals:**
- The transform-input position (`rank(sum(orders.amount, partition_by=K))`): every aggregate key fails there on main,
  a separate cause tracked by DEV-2655 and pinned here as a strict xfail.
- The regroup's general hand-carried homes (`rebuilt` → `homes.carried` at its other sites): no failing shape is known.
- Spine-specific scenarios: the issue's shapes carry no time dimension.

## Decisions

1. **Fix the routing mechanism, not the instance (user).** Options: carry the missing home at the cross-dataset
   join-pair site (band-aid: the nested ungrained form still arises and q2 still fails); restrict the strip's rewrite to
   positions read at the query grain (M, ~7 lines, but a second hand-kept copy of the nested-position rule beside
   `default_nested_grains`); make the strip a routing disposition (D1). Taken: D1 — one mechanism, no identity-changing
   rewrite, the invalid form cannot arise. Both D1 and M were prototyped: same values, no golden SQL drift.
2. **Inline set.** `_strip_redundant_partitions` becomes `_inline_at_query_grain(env) -> FrozenSet[ValueKey]` with the
   strip's eligibility (aggregate, row-attach root, not target-rooted, grain equal to the query grain), minus roots that
   need their own producer: kernel-requiring (ranked or windowed) or row-restricted (a FILTERed custom aggregation). A
   producer at its own grain keeps exactly these roots nested, and both read one shared predicate (coderabbit, found by
   probe: inlined, `first(…, partition_by=<query grain>)` and a filtered custom aggregation fail where `main` computes
   them). The set also drops roots a row-phase disposition already answers: such a root is read from that producer at
   every phase (engine P4); without the exclusion, `K` and `sum(orders.amount, partition_by=K)` in one query leave `K`
   undisposed. (default, found by probe)
3. **Top-level nesting rule.** `_route_top_level` passes `nests(root, phase) = not (phase == "combined" and root in
   inline)` to both `discover_roots` and `_plan_regroups`, replacing `lambda _root, _phase: True`. (default, follows
   from 1)
4. **Inline identity carried through the regroup (codex).** The invariant cannot tell inline roots apart by grain once
   the regroup rewrites keys. `_Regrouped` carries the final keys of the inline-disposed roots, each mapped through the
   regroup's own `rebuilt`; `_assert_total_routing` accepts a grained aggregate only when it is in that set — never any
   aggregate merely grained at the query grain.
5. **Transform-input gap → strict xfail naming DEV-2655 (user).** Filed under DEV-2415 with the user's approval.
6. **Scope extended to the bug class (user).** The ungrained twins, the filter / order / sibling positions and the
   computed-dimension combinations (codex, folded as coverage), and a key spelled inside an expression with two regions
   sharing one value (codex, folded: it fails on main with the same `RuntimeError`).
7. **Test alignments (user).**
   - `tests/test_dev1903_producer_flag.py::TestTopOnlySteps::test_redundant_partition_strip`: assert both entries keep
     the written grain `{sales.region}` and the top-level plan computes the root inline (no attach answers it).
   - `tests/test_transform_operand_grain.py::test_stripping_a_grain_clears_the_marker`: deleted (no rewrite remains).
   - `tests/test_transform_operand_grain.py::test_no_ungrained_aggregate_carries_the_marker_after_stripping`
     (`nested`, `beside-the-written-grain`, `second-order`, `beside-the-ungrained`): same metrics and assertion, read
     from the top-level `plan_query` output's slot keys; renamed `…_after_planning`.
   - `tests/test_transform_operand_grain.py`: drop `_strip_redundant_partitions` from its import (mechanical; it also
     unblocks `test_degenerate_reaggregation.py`, `test_reagg_combined_inputs.py`,
     `test_transform_domain_in_aggregation.py`, which import helpers from it).
8. **Fixture.** `tests/_dev2420_fixtures.py` orders on SQLite and DuckDB. (default)
9. **Spec attachment.** MODIFIED requirement in the existing cross-cutting `queries` capability; no new capability.
   (default)
10. **Spec claims transform input while DEV-2655 is open — rejected (codex).** The violation predates this change for
    every aggregate key and is tracked with a strict xfail; an exception written into the normative requirement would
    weaken it for every shape.
11. **Spine / empty-cell scenarios — rejected (codex).** The issue's shapes have no time dimension; the prototype's
    ~22,300-test run, spine suites included, showed no regression.

## Risks / Trade-offs

- [The inline set must follow the regroup's key rewrites] → Decision 4 maps it through the regroup's own `rebuilt`; a
  rewrite site that does not record `rebuilt` surfaces as an invariant `ValueError`, never as wrong SQL.
- [Retiring the strip changes plan internals some tests pin] → the approved alignments in Decision 7; golden SQL
  baselines stay byte-identical (prototype).
- [The hand-carried home class remains at the regroup's other rewrite sites] → out of scope (Non-Goals); this change
  removes the strip's own site.
