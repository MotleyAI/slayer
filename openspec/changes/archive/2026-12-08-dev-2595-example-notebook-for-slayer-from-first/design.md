## Context

See proposal.md for motivation. The probe ran on a fresh 3-year demo at `main` `54496ab5a`. Facts it established:

- The demo shifts its dates so `max(orders.ordered_at)` is today on every `ensure_jaffle_shop()`; a hard-coded date
  drifts, so the cutoff is derived from the data and stays relative to the last order; a calendar month varies in
  length, so the counts can still move.
- Every customer has an order; 166 customers have no tweet; 4,750 orders have no items (`order_total` 0, so the NULL
  `products.type` cell is 0.00 and the NULL customer cell is 260); Los Angeles is the one store with no orders.
- Probe numbers (cutoff = last order date − 1 month): existence 2,055 vs naive `JOIN` 29,912; disjunction with gold
  2,078 (23 gold customers without a recent order); `not orders.status = 'cancelled'` 2,588 vs "no cancelled order"
  149; `orders.id is null` 0 on customers, Los Angeles on stores; `sum(orders.order_total)` by `products.type`:
  beverage 7,005,693.46, jaffle 4,124,565.63, NULL 0.00, total 7,266,797.43; customers by type 2,588 / 1,681 / 260;
  windowed customer counts 999 (2024-12) and 2,588 (last month); `products.type` × `promotions.id` 8 pairs; INNER
  extension 2,422; contrast `EXISTS` slice 7,005,693.46 vs `JOIN … GROUP BY` beverage cell 11,349,177.75.
- `partition_by=products.type` with that dimension associates (values equal the plain association, no warning) and is
  `PartitionKeyError` under `"error"`; a key no dataset determines (`orders.order_total * supplies.cost` as a computed
  dimension) is refused as a dimension with `UnsafeRelationshipInputError` in every mode.
- A product of unconnected groups needs a dataset no relationship reaches; the only query-scoped one is a stage, and
  a stage-based product is refused (`PopulationInferenceError`: name the sibling stage as population; naming it gives
  `UnrelatedDatasetError`).
- Error mode: only two sites record a would-be broadcast: the plain cross-dataset arm of `compile/stages.py` (~2687)
  and the re-aggregation arm (~3686), which already refuses under `"error"` in the checker
  (`check_reaggregation_dims_attributable`) before recording. `query_engine._raise_on_error_events` raises base
  `SlayerError` for the first, for emitted stages only.
- INNER: `bind_inputs` step 4 appends `None` as the restriction's filter text; `compile/stages.py` (~1956) then
  displays `_canonical_name(cj)` = `_arith_is not`.

Principles that apply: engine §3.9 (every user-facing algebra type error raises in the checker, as a `QueryTypeError`),
engine §3.1 (typed pipeline: the fix adds a text, rewrites nothing), system §3.6 (Pydantic, no dataclasses). The
notebook is example code, not production.

## Goals / Non-Goals

**Goals:** every example and check of DEV-2595 in the notebook; the two defects fixed at their source.

**Non-Goals:**

- Tests for the notebook (it is its own check; the notebook suite runs it).
- Qualified dimension names in warnings and errors (`products.type`, not `type`): DEV-2597.
- The partition-key auto-name leak for computed keys: reported on DEV-2522.
- A product-of-unconnected-groups example (no clean demo shape).

## Decisions

1. The notebook holds every check of the issue as an `assert`; no tests are written for the notebook. (user)
2. `NAV_EXEMPT` gains the notebook: the docs guard requires it. (default)
3. Error mode: a checker function in `elaborate_env.py` beside `check_reaggregation_dims_attributable` raises
   `AssociationError` when `policy.refuses` and an implicit (`not explicit`) dimension is unattributable; the plain
   cross-dataset arm records it on its attach, and `compile_query` calls it once the stage is compiled, so every
   refusal that holds in every mode is raised first.
   The `query_engine` raise is removed once both recording sites are shown covered. Wording has no "broadcast". (user;
   checker placement per engine §3.9: user; precedence: codex)
4. `AssociationError` over a new class; its docstring widens to "Distinct-entity association that cannot be applied,
   or that `to_many_handling: "error"` forbids." Alternative: a dedicated `QueryTypeError` subclass — a new public
   class for one site, inconsistent with the re-aggregation refusal using its family's class. (user, codex finding)
5. Full dimension names deferred to DEV-2597 (filed, empty worktree). (user)
6. INNER label fixed here: the text is `".".join(restriction.parts) + " is not null"` (e.g.
   `customers.tweets.id is not null`). No extra tests for several INNER joins or dedupe: that logic is unchanged.
   (user; exact text: codex; extra tests rejected (codex))
7. Regression tests: error mode at the execute boundary, parametrized over a local dimension the home does not
   determine and a cross-dataset one, `pytest.raises(AssociationError)`; INNER asserts the exact
   `semi_join_pushed.filter_text`. Explicit-key and pushed-filter behaviour stay covered by existing tests. The golden
   records `AssociationError`. (codex)
8. "No orders" shown on customers (0) and on stores (Los Angeles). (user)
9. Dice contrast: hand SQL `EXISTS` slice vs `JOIN … GROUP BY` dice, asserted different. (user)
10. Computed-partition-key name leak reported on DEV-2522, proposing to widen it. (user; done)
11. The cutoff is derived from the data and interpolated as a literal. (default)
12. Disjunction uses the issue's preferred case, a gold customer with no recent order; none lacks orders. (default)
13. Sibling metric uses the issue's fallback: `count(tweets.*)` by `customers.id`, then add `count(orders.*)`. (default)
14. No product-of-groups cell; the post states the rule only (issue's fallback). (default)
15. Partition-key `??` resolved as in Context; the draft's "fans out from its own home" line becomes "no dataset
    determines it". (default)
16. `AssociatedGrainWarning` is ignored in this notebook (association is its topic); `response.warnings` is asserted.
    `DeprecatedInputFutureWarning` stays an error. (default)
17. `skip_specs: true`. (default)

## Risks / Trade-offs

- [The refusal moves from the emitted-SQL pass to the checker, so a stage pruned from the SQL is now refused too] →
  the error-mode, unrelated, spine, transform and product-anchor suites run in scope; a behaviour change there is a
  finding to raise, not to absorb.
- [Parts 1–3 outputs] → re-execute and diff; any change besides reworded refusal text is a finding.
