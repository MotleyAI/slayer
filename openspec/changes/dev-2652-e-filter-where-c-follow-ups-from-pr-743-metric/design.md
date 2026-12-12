## Context

See proposal.md › Why. Every item reproduces on `origin/main` @ `c2b13ca9e`. No spec, arc42 or `.c4` change: each
item is a bug against behaviour already specified (`aggregations/functional-form` › "`E FILTER (WHERE c)`", saved
metric checks, `to_many_handling`). Principles that apply: system P8 (one reader of Mode B — fixes stay in
`core.syntax`), P11 (fail at save time — items 1, 2), core P3 (traversal total by construction — items 1, 2, 3/4, 7),
engine P1 (typed pipeline) and P10 (dependency closures — item 5).

## Goals / Non-Goals

**Goals:** fix each item by its structural cause, so the bug class cannot recur; pin each acceptance case below.

**Non-Goals:**
- Rejecting binding errors when saving a filtered definition: unknown references stay a query-time error, as
  `sum(amuont)` is (not a defect, per the issue).
- Changing a derived field's value where its dataset has no row (decision 2): it stays its expression over the
  NULL-filled columns.
- Checking window `PARTITION BY` / `ORDER BY` names at save (decision 4).

## Items: cause → fix → acceptance

### 1. A filtered metric term skips the metric dependency checks

Cause: `_metric_refs` falls through to `_operands`, a row-level-composite helper returning `[]` for `Filtered` and
`WindowCall`. Fix: explicit `Filtered` case (operand walked as a metric context; condition checked by the rule an
aggregation's own `FILTER` inputs get, `_aggregation_input_problem`) and `WindowCall` case (function walked).
`AGG(m)` parses to an evaluated `Ref`, so `AGG(a) FILTER (…)` is covered by walking the operand.

Acceptance: `metric_dependency_problems` reports the cycle `a → a` for `a FILTER (WHERE status = 'paid')` and for
`AGG(a) FILTER (WHERE status = 'paid')` inside `a`; `'x' is not a saved metric` for `x FILTER (…)`; with `fields`
known, a condition naming a non-field is reported as `sum(amount) FILTER (WHERE nope = 1)`'s is; `SUM(x) OVER ()`'s
aggregation input `x` is checked against `fields` like `sum(x)`.

### 2. `BETWEEN` yields a shared node twice

Cause: `BETWEEN` reads as a conjunction whose two comparisons share one node object; `walk_parsed` and
`walk_parsed_refs` yield it twice. `filtered_spans` collects duplicate spans (the item); `respell_references` has a
hand guard; usage reporting counts it twice; the OSI exporter's `_with_agg` would edit one span twice. Fix: both
walkers visit each node object once (by identity); the guard in `respell_references` is retired.

Acceptance: `filtered_spans("m FILTER (WHERE orders.status = 'paid') BETWEEN 1 AND 2")` is one span; a stored dataset
metric `AGG(orders.total_revenue) FILTER (WHERE orders.status = 'paid') BETWEEN 1 AND 2` saves (no
`ModelMetricReferenceError`) and answers like its written-out form; `respell_references` writes one edit per
`BETWEEN` operand; usage features over `sum(x) BETWEEN 1 AND 2` count one aggregation; the exporter writes
`AGG(d.m)` once for a metric reference under `BETWEEN`; `literal_comparisons` and
`walk_parsed_refs(conditions=False)` over a shared node are unchanged in content.

### 3 & 4. The FILTER visitor stops at kinds it does not list

Cause: `_FilterDistribution.visit` enumerates where it descends: an aggregation over cells maps only `source`
(item 3); `WindowKey` is opaque (item 4). Fix: the visitor descends into every semantic child of every key — of an
aggregation its source, args, kwargs, partition keys and ranking key, never its own `FILTER` (a condition, which never
holds an aggregate); of every other key `map_children`. It conditions each `AggregateKey` that reads rows (in its own
frame, as today) and counts only those as applied; an aggregation over cells takes no condition, its children are
visited. `AttachedKey` stays opaque: it names its producer, it does not hold it. By the spec's letter ("every
aggregation inside `E` that reads rows"), aggregate-valued partition keys, window `PARTITION BY` / `ORDER BY` keys and
transform partition keys inside `E` take the condition too. A row-level window holds no aggregation, so `FILTER` on
one is still refused.

Acceptance (orders fixture, by region):
- `(weighted_avg(sum(amount, partition_by=city), weight=count(*, partition_by=city))) FILTER (WHERE status = 'ok')`
  → North 41.67, South 42.5, equal to the written-out form; `corr(…, other=…)` likewise equals its written-out form.
- Dataset metric `tot = SUM(SUM(amount)) OVER ()`: `orders.tot FILTER (WHERE orders.status = 'ok')` and
  `(SUM(SUM(orders.amount)) OVER ()) FILTER (…)` equal `SUM(SUM(orders.amount) FILTER (…)) OVER ()` — 170 on every row.
- A row-level window under `FILTER` → the same `AggregationFilterError` as today.
- An aggregate-valued aggregation partition key, an aggregate-valued window `PARTITION BY` / `ORDER BY` key and an
  aggregate-valued transform partition key inside `E` each take the condition, equal to the written-out form.
- `(E FILTER (WHERE d)) FILTER (WHERE c)` equals `E FILTER (WHERE d AND c)` with a parameter that is an aggregate.
- A condition on a dataset joined one-to-one to the aggregated rows is accepted, and one on a fanning dataset is
  judged as the written-out form is (today: accepted as a filter on which aggregated rows qualify).

### 5. A constant derived dimension slips the to-many grain check

Cause: when a derived field fails its own determination, `undetermined_witness` falls back to its definition's
operands, dropping the field's own row from its dependency closure (engine P10). An operand on the field's own dataset
carries that row; a definition reading no column of its own dataset (`sql="1"`, `'k'`, other datasets only) loses it.
Fix: in that case the field's own row — a `*` at the field's own path — is its operand, judged by the context's
predicate like any `*` (attributable from the root; a grain member). A field on the anchor dataset itself (empty path)
passes, so host constants stay determined.

Acceptance (customers 1→3 orders, 2→1, 3→none; credits 10/20/40; `orders.one` `sql="1"`, `orders.kst` `sql="'k'"`):
- `error`: `sum(customers.credit)` by `orders.one` or `orders.kst` → `AssociationError`, as by `orders.status`;
  `sum(customers.credit, partition_by=orders.one)`, with or without that dimension → `PartitionKeyError`.
- `associate`: by `orders.one` → `(1, 70)`; by `orders.kst` → `('k', 70)`, never 90;
  `partition_by=orders.one` by `orders.one` → `(1, 70)`; `partition_by=orders.one` with no dimensions →
  `PartitionKeyError`, as `orders.status` gives, never a database error.
- A derived field of `orders` reading only a related dataset's column behaves as `orders.one`.
- Unchanged: a host constant `customers.cone` (`sql="1"`) as a dimension, and
  `sum(sum(customers.credit, partition_by=customers.customer_key))` by `customers.cone` → `(1, 70)`; a derived field
  over a column the grain holds stays determined; a cyclic derived field still fails closed.

### 5b. A constant partition key with no dimensions fails in the database

Pre-existing (also on `f82c9c4f0^1`). `sum(customers.credit, partition_by=customers.cone)` with no dimensions → DuckDB
`Binder Error: … "customers.cone"`. Non-constant keys the grain determines and a constant beside another dimension
already work. Fix: binding drops every partition key the empty grain determines (`[k]` → `[]`), before naming and
planning.

Acceptance: that query → 70 in both modes, equal to `partition_by=[]`, and its dry-run SQL is valid; with
`customers.customer_key` as a dimension → 70 on every row; with `customers.cone` as the dimension → `(1, 70)`.

### 6. Help text

`slayer/memories/help_content/04_transforms.md`: "`time_shift(cumsum(x), -1, 'year')` is the prior year-to-date, the
shifted year's running total from its first month" becomes "`time_shift(cumsum(x), -1, 'year')` is the running total
over the query's range moved back a year — the prior year-to-date under a year-to-date range", matching
`05_time.md`. No test for wording.

### 7. Two partial re-rooters

Cause: `_onto_path` stops at aggregations, transforms, windows and `Filtered` (only a top-level `AggCall` source is
patched by hand, so `count(*) FILTER (WHERE status …)` leaves `status` bare); `onto_path` (via `map_refs`) misses `*`.
Fix: one total re-rooter: `onto_path` reads every reference and `*` (handled explicitly; `map_refs` does not see it),
at any depth, under the path, keeping each segment's quoting; an already-qualified reference is prefixed, as today.
`metric_text_at_path` and the method-call twin use it; `_onto_path` / `_onto_path_node` retire.

Acceptance at `customers`: `(count(*)) FILTER (WHERE status = 'paid')` →
`(count(customers.*)) FILTER (WHERE customers.status = 'paid')`; `count(*) FILTER (WHERE status = 'paid')` →
`count(customers.*) FILTER (WHERE customers.status = 'paid')`; `cumsum(sum(amount))` →
`cumsum(sum(customers.amount))`; `SUM(SUM(amount)) OVER ()` → `SUM(SUM(customers.amount)) OVER ()`; the method-call
twin `customers.count(*)` → `count(customers.*)`; `tests/test_canonical_text_quoting.py` stays green.

## Decisions

1. Fix 5b (constant partition key, no dimensions) here. Options: in scope / file a new issue / leave untracked.
   Taken: in scope — same bug class as item 5, same determination path. (user)
2. A derived field's value where its dataset has no row. Options: A, NULL like a structural column; B, its expression
   over the NULL-filled columns, as SQL. Taken: B — restores pre-#743 behaviour and changes no other derived field;
   A would change every derived field read across a NULL-filling join. (user)
3. Item 2 by walking each node once, by identity. Options: A, the walkers visit each node once; B, keep them and add a
   repeat-skipping variant for span and count consumers. Taken: A — removes the class (the exporter instance
   included); B leaves every new consumer to pick the right walker. Every caller is audited. (user; codex raised the
   risk)
4. `_metric_refs` gets explicit `Filtered` and `WindowCall` cases; the `Filtered` condition is checked as an
   aggregation's own `FILTER` is (the written-out form's check); window `PARTITION BY` / `ORDER BY` names stay for query
   time, since a bare name there may be a field. (default)
5. `_FilterDistribution` descends into every semantic child; aggregate-valued grain positions inside `E` take the
   condition (spec letter); `AttachedKey` stays opaque. (default)
6. The FILTER visitor names an aggregation's semantic children explicitly and never visits its own `FILTER`; only
   aggregations that read rows count as applied. (codex)
7. Item 5's own-row operand applies only when the definition reads no column of its own dataset — unconditionally it
   would stop a derived field over a grain-member column being determined. A field on the anchor dataset passes. (default)
8. The own row is represented as a `*` at the field's own path, judged by the existing `*` predicates. (codex)
9. 5b normalises at binding: a partition key the empty grain determines is dropped before naming and planning;
   `[k]` → `[]`. (codex)
10. Item 7 unifies the re-rooters into one total `onto_path`, `*` handled explicitly, quoting kept. (default; codex
    on `*`)
11. `skip_specs: true`: every item restores specified behaviour. (default)
12. Tests for every node-sharing consumer and for aggregate-valued window / transform keys and joined-dataset
    conditions. (codex)
13. Rejected (codex): "`AGG(a) FILTER` cycles need `AggCall` handling" — `AGG(a)` parses to an evaluated `Ref`, so
    walking the `Filtered` operand reports it (probed). Rejected (codex): a rendered-help test for the item-6 wording —
    no tests for wording.

## Risks / Trade-offs

- [A walker caller needed every occurrence] → audit all `walk_parsed` / `walk_parsed_refs` callers (task 2.2);
  regression tests per node-sharing consumer.
- [Filtering aggregate-valued grain positions changes values that were silently unfiltered] → spec letter; tests pin
  equality with the written-out form.
- [Own-row operand refuses a derived field that was accepted] → only when the definition reads no own-dataset column
  and the field is off the anchor; host-constant and grain-member regression tests.
