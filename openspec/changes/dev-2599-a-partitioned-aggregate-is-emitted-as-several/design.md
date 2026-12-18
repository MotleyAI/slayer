## Context

See proposal.md › Why. Probed on `main` at `549bb1af6`, shop fixture (`tests/_slayer_sql_shop.py`), DuckDB. The issue's
query plans `sum(orders.amount, partition_by=orders.status)` three times:

| Route to the producer | Inherited filters |
|---|---|
| The host stage (`_synthesize_local_regroup`) | `and(created_at >= lo, created_at < hi)` marked as a date range (`n_date_range=1`), `buyer matched` |
| The association producer for `customers.count`, and the `orders`-rooted cells plan | `created_at >= lo`, `created_at < hi`, `buyer matched`, `n_date_range=0` |
| The `customers`-rooted cells plan (`_plan_operand_cells`) | none |

Three structural causes:

1. **A producer's inherited filters have no single spelling.** The host route hands a conjunction whole — a date
   range marked, a one-string `a and b` filter unmarked — and the cross-dataset and cells routes split it
   (`_producer_row_conjuncts`) and zero the mark. `regroup_producer_identity` keys on the spelling, so rows one and
   two are two identities for one body. The duplicate exists without the extension relationship and with the range
   written as one filter string.
2. **Sharing does not see final bodies.** At `share_relations` the two bodies differ by parentheses
   (`(a AND b) AND c` against `a AND b AND c`). `project_untrusted_hops` runs afterwards inside
   `build_planned_statement`, rebuilds the `WHERE`, and makes them equal — which is why the law trips only with the
   inner join.
3. **Two code paths dispose one filter differently.** `_cells_filters` sends every conjunct the cells' dataset
   cannot attribute to a correlated `EXISTS` on that dataset (`_cross_dataset_inherited_filters`), while the cells
   read their dimensions through an unfiltered join. The metric's own association producer keeps the same conjunct
   inline on the joined rows. The cells then supply rows the metric has no value on, and a nested aggregate in a
   cells dimension inherits no filter (row three).

The date-range mark is passed along through shift and window framing (`_PopulationMasks.n_date_range`,
`_ShiftedFrame.n_date_range`, `MovedFrame.n_frame`) and read at plan level in one place, `_plan_src_row_filters`,
which keeps marked masks out of a windowed metric's `_src` WHERE; ordinary filters get the same treatment there
through `strip_frame_bounds`. Probe: with that reader ignoring the mark, 1,811 tests in 20 window, frame-bound, shift
and spine suites pass unchanged.

Principles that apply: sql P6 (declared dependencies), P9 (fail closed), P10 (structural identity), P11 (each
distinct relation once); engine P1 (typed pipeline), P4 (interning; a producer interns by its body alone), P10
(dependencies are closures — filter disposition); ir P1 (representation only); semantics Axioms 12.4 and 14, Laws 3
and 5. No arc42 edit: engine P4 and sql P11 already state the rule the code breaks.

## Goals / Non-Goals

**Goals:**
- One producer identity for one aggregate over one set of rows, whichever route plans it and however its inherited
  filters were written.
- Relations compared for sharing as `build_planned_statement` returns them.
- A row-supply cells plan and the association producer dispose a filter conjunct by one shared rule.

**Non-Goals:**
- Sharing after render-time rewrites (dialect `rewrite_statement`, name encoding, identifier fitting, session
  policy): Codex finding 4, rejected below.
- Changing how a stage's own masks are split (decision 5).
- Deduplicating inherited filters (Codex finding 2).
- The handling of spine bounds, product-crossing conjuncts, linkage `matched` filters and spine witnesses in a cells
  plan.
- DEV-2659 (a derived-field filter pushed as a semi-join where inline would do).

## Decisions

1. **The wrong-rows bug is fixed in this change** (user). Weighed: a new issue for it / in scope. In scope: with it
   fixed, the third producer inherits the same filters as the other two and the issue's "emitted once" holds as
   written. Condition agreed with it: if more than about 15 golden files change, stop at `pr-tests` and ask again.
2. **Producers carry no date-range mark; inherited filters are flat conjuncts** (user). Weighed: keep the mark and
   carry it on every route (no windowed `_src` scope can change, but the positional invariant stays and a
   `date_range` and the equal filter still plan different producers). Taken: `n_date_range_masks` leaves
   `PlannedQuery`, the pass-along counts leave shift and window framing, frame bounds are recognised structurally.
   `PreboundQuery.n_date_range` stays for the query's own bind product (whole-period snapping, elaboration).
3. **`tests/test_dev1909_population_pushdown.py` is aligned** (user):
   `TestDateRangeMaskAccounting.test_pushed_date_range_leaves_no_producer_frame_bound` drops its two assertions
   reading `n_date_range_masks` and its docstring follows; `pp.semi_join_filters` and `len(pp.masks) == 1` stay.
4. **The spelling is canonicalised where a producer is synthesized, not in the fingerprint** (default). A
   spelling-insensitive fingerprint keeps two spellings alive downstream, as DEV-2541 D4 rejected.
5. **A stage's own masks keep their split** (default). Elaboration splits a stage's filter by how its conjuncts
   route; only producers are interned.
6. **Sharing runs after every body rewrite made while building the statement** (default). Leaving the order has no
   merit beyond a smaller diff, and sql P11 then holds only by luck.
7. **Cells and the association producer share one disposition rule** (default). Two rules that must agree by hand
   are the cause.
8. **The suite-wide one-relation law is unchanged** (default). With decisions 2 and 6 it sees any route that
   disagrees; plan-level identity tests cover what equal bodies would hide.
9. **MODIFIED requirements, no new one, no arc42 edit** (default).

### Codex review

- **F1 — `_window_producer` builds its bind product directly and bypasses the synthesis entry** — folded (codex):
  the canonical spelling is one function applied at both `PreboundQuery` constructors in `engine/compile`
  (`_regroup_producer_prebound`, `_window_producer`).
- **F2 — "duplicates dropped" is unsafe beside a `row_restriction` filter** — folded (codex): no deduplication.
  Only the population's field filters are split; an aggregate's `FILTER (WHERE …)` restriction stays whole, in
  place, with its flag. A test holds one predicate as both.
- **F3 — one test for removing the mark is too thin** — folded (codex): a matrix over trailing window and time
  shift with the range on the frame field, on another projected time field, on an unprojected time field, written
  as one combined filter, and under `whole_periods_only`; rows compared with `main`'s.
- **F4 — other rewrites run after sharing** — partly folded (codex): the boundary is stated — bodies are compared
  as `build_planned_statement` returns them, the statement the law, the type probe and EXPLAIN see; hop projection
  is the only body rewrite inside it. rejected (codex): moving sharing into the render. `_finish_statement` and the
  engine's session-policy rewrite run after the kept-stage and reported-name bookkeeping that sharing feeds, and no
  known shape needs it once decision 2 lands.
- **F5 — C3 does not say when inlining differs from `EXISTS`** — folded (codex): only the general branch of
  `_cells_filters` changes; its spine, product-crossing, linkage and witness branches stay. Tests: a null-accepting
  predicate with a home row that has no joined row, a conjunct reading the key route and a second branch, unchanged
  rows for product-anchor, linkage and spine-backed cells.
- **F6 — no test reaches the aggregate through the other producer routes** — folded (codex): the plan-level
  identity test is parametrised over an order key, a ranked metric, a windowed metric and a shifted metric.

## Risks / Trade-offs

- [A windowed metric's `_src` rows change where a `date_range` sits on a time field that is not its frame field] →
  the F3 matrix compares rows with `main`'s; any difference stops the stage and goes to the user.
- [Inlining a conjunct in a cells plan keeps or drops a home row `EXISTS` treated differently] → the oracle "rows =
  the union of the rows each metric alone returns" on the null-accepting and two-branch cases; the existing
  row-supply, population-pushdown and law suites.
- [Golden SQL changes widely] → decision 1's condition; each re-blessed file is approved at `pr-tests`.
- [Hop projection before sharing needs something only the assembled statement has] → it rewrites one SELECT at a
  time from marks on its own joins; applied per entry and to the final select, then left in place at render, where
  it is already idempotent.
- [Removing a `PlannedQuery` field breaks a serialized plan] → plans are not stored; the query cache keys on the
  query.
