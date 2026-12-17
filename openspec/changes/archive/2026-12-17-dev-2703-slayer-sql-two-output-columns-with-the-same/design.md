## Context

See proposal.md for the motivation. Probes on `main` at the time of planning, on the shop catalog of
`tests/_slayer_sql_shop.py` (DuckDB):

- The issue's literal query (`cumsum(sum(orders.amount))` as the only metric) runs, natively and as SLayer SQL.
- With dimensions `orders.status` and `customers.region AS status` it fails with
  `AssertionError: ['status', 'status', 'created_at']`, as a JSON query and as SLayer SQL alike, when the metrics are
  `cumsum(sum(orders.amount))` plus `max(customers.tier)` (or plus `revenue_per_customer`), or
  `time_shift(sum(orders.amount), -1)` over a month time dimension.
- It fails the same way with `time_shift` for: a time dimension aliased `status` beside `orders.status`; a
  dimension aliased `created_at` beside the time dimension; and `customers.tier` beside
  `orders.orders_to_customers.tier` (`['orders_to_customers__tier', 'orders_to_customers__tier', 'created_at']`).
- Without a transform every one of these runs. Native result keys are `orders.status` and `status`; through
  `execute_slayer_sql` the columns are `status` and `status_1`.
- Named `s` and read by a later stage, the query is refused with `NameCollisionError`, as `queries/references`
  specifies.

Structural cause: `_regroup_producer_prebound` (`slayer/engine/compile/stages.py`) takes its grain column names
from its callers and asserts they are distinct. Six callers pass names; three pass the consumer's declared names
(the order wrap, the shifted attaches, the local and cross-dataset regroup units), which are not unique across a
grain: an unaliased `orders.status` declares `status`, like another entry's alias. The other three (operand cells,
spine rows, the outer re-aggregation) pass names a row-supply reader later reads by name.
`_answer_slots` also resolves a projected answer by declared name before key.

Principles that apply: `system` §3.4 (database SQL is built as AST), §3.13 (one SQL front end: the fix is in the
engine, so every door gets it); `python.engine` §3.4 (interning is the dedup mechanism: one value is one grain
column), §3.5 (stages compose only through schemas: the named-stage refusal is untouched). No arc42 or model edit.

## Goals / Non-Goals

**Goals:**

- The producer builder owns the uniqueness of every name it emits, so no caller can violate it.
- Names that are distinct today stay byte-identical, so no golden SQL moves.

**Non-Goals:**

- No new typed error.
- No change to the named-stage collision rule or to the refusal of two equal aliases.
- No change to how `convert` assigns aliases.
- No scenario for the SQL catalog: a synthesized producer is not a catalog object.

## Decisions

1. **Keep both columns; never refuse.** Options: keep both under distinct result keys / refuse with a typed error.
   Taken: keep. `queries/references` already makes the query valid (an alias only one entry declares), and
   refusing would break queries that run today without a transform. `(default)`
2. **Fix in the producer builder, not at its call sites.** Options: builder-owned uniqueness / a dedup at each
   caller. Taken: the builder; one code path makes the bug class impossible. `(default)`
3. **Acceptance uses the crashing shapes.** The issue's literal query does not reproduce the bug, so the
   `@example` on `test_a_generated_query_round_trips` is that query plus `max(customers.tier)`. Options: replace
   the issue's query / keep it and add the crashing shapes beside it. Taken: replace. `(user)`
4. **Scope is the engine.** The JSON path and the `time_shift`, time-dimension-alias and two-spellings shapes are
   the same defect and are covered. `(user)`
5. **Pin the behaviour with an ADDED requirement** rather than `skip_specs`. Options: add / skip. Taken: add; the
   specified-valid shape had no scenario and crashed. `(default)`
6. **Declared names claim in grain order.** The builder pre-reserves every declared name today, so sending grain
   names through its uniquifier unchanged would suffix the first holder too. The first entry of a name keeps it, a
   later one gets the suffix, and synthesized names are assigned after all declared ones. `(codex)`
7. **A repeated grain key is dropped once, at the builder's entry.** Callers pair producer columns with the
   returned key order by position, so the returned order and the emitted columns are deduplicated together.
   `(codex)`
8. **A by-name reader reads the name the builder assigned,** never one it recomputes. This binds the operand-cell,
   spine-row and outer re-aggregation callers. `(codex)`
9. **Tests assert result keys and distinct column values,** not only row equality with the twin query, because
   `_answer_slots` can resolve two entries declaring one name to one slot. Any by-name lookup over a consumer's
   declared names that the twin tests expose is in scope. `(codex)`
10. **Every caller of the builder gets a colliding-name test where the shape is reachable.** The plan first named
    three callers of six. `(codex)`
11. **The requirement is titled "An alias may equal another entry's field name"** and scoped to that and to one
    value under two spellings; the first title read as admitting two equal aliases. `(codex)`
12. **The suffix is internal.** The requirement says it never appears in a result key or stage column, and a
    scenario pins the unchanged named-stage refusal. `(codex)`
13. **No SQL-catalog scenario.** Codex asked for one; a synthesized producer is not a catalog object.
    `rejected (codex)`

## Risks / Trade-offs

- [A reader of a producer's grain column by name misses a suffixed name] → Decision 8, and Decision 10's tests on
  each caller.
- [Dropping a repeated key misaligns a positional pairing] → Decision 7, and the two-spellings tests under
  `time_shift`, under `cumsum` with a second dataset's aggregate, and under an order key the query does not return.
- [Path-coverage shapes added for Decisions 7 and 10 may already pass before the fix] → they are regression
  guards; the requirement's first five scenarios are the ones that must fail before the fix.
