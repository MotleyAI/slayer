## Context

See proposal.md for motivation. Measured on `main` at `9e23b9964` (SQLite, DuckDB). DEV-2416 already fixed every
refusal the tracker issue lists: on the issue's own fixture `cumsum` / `lag` / `lead` / `time_shift` over windowed,
to-one and to-many inners, as aggregation source and parameter, equal their explicit-grain spelling. What remains is
the crash of `max(change(X))`, `max(change_pct(X))` and `max(X - time_shift(X, -1))` for `X` an ungrained aggregate
over a dataset other than the population (`slots 's5' and 's3' both render the alias 'items.qty_sum'`, raised while
rendering the combined regroup producer).

Structural cause. `default_nested_grains` (`slayer/core/keys.py`) gives an aggregate with no `partition_by=` the
query grain, marked defaulted, only under a transform inside an aggregation's inputs, in the operand of a `first` /
`last` over an aggregate, or under a transform whose operand grain differs from the query grain. Inside one
aggregation source the bare `X` keeps `partition_keys=None` while its transform-wrapped twin gets the defaulted query
grain: two keys for one value, two slots, one unwritten name. Same-dataset inners escape the crash only because they
render on another path. The same split leaves an ungrained inner of a nested second-order aggregation read at its
layer's grouping where nothing pins it (the `"broadcast"` wrong value).

Applicable principles: semantics Axioms 2.3, 5, 6, 8, 9, 10, 11.1, 11.3, 11.4 and Laws 3, 4; core P1 (a key answers
one question), P4; engine P1, P4 (interning is the dedup mechanism); system P10.

## Goals / Non-Goals

**Goals:**
- One key per value inside an aggregation's inputs: no ungrained aggregate there has a second representation.
- Every refused or crashing shape of the tracker issue, plus `change_pct` and the hand-written twin, returns its
  explicit-grain values.
- Every query that works today keeps its values, warnings and errors, except the two corrections the spec names.

**Non-Goals:**
- The `associated` warning the ungrained spelling carries and the explicit spelling does not: by design (Axiom 8,
  an explicit `partition_by=` key is a requested grain and associates without warning), the same at top level.
- Top-level positions and an aggregation's own `FILTER (WHERE …)`: unchanged (the latter holds no aggregate — it is
  refused by an existing type rule).
- Carrying the resolved grain on every aggregate key, top level included (DEV-2416 non-goal; about 60 readers of
  `partition_keys is None`); the narrower rule removes the bug class.

## Decisions

1. **Scope.** The issue's listed refusals are fixed by DEV-2416 (re-measured on its fixture); this change fixes the
   remaining crash and pins the issue's acceptance matrix as regressions. (default)

2. **Structural fix: the defaulted grain by position.** Every aggregation input is visited as pinned, so the rule
   reads — (user, approved wording):

   > An aggregate with no `partition_by` takes the query grain, marked as defaulted, when it sits anywhere inside an aggregation's source or parameters, or under a transform whose operand grain differs from the query grain — at any depth and for every kind of aggregate. A defaulted grain resolves per the mode axis and warns exactly as an unwritten one.

   It replaces DEV-2416 decision 2's rule; the `first` / `last` clause is subsumed. Rejected: making aliases injective
   over keys (two slots for one value, the duplicate value stays); carrying the resolved grain on every key (see
   Non-Goals). Probe of the edit: crashes gone, the whole matrix equals the explicit spelling, 7037 related tests
   pass, one golden changes alias names only. (default; structural-fix rule)

3. **An aggregation's FILTER clause is not an input.** `default_nested_grains` keeps visiting an aggregate's `filter`
   with the incoming `pinned`, not as an input; a FILTER condition is row-level (an aggregate there is refused). A
   comment at that line says so, and a test pins the refusal. (codex)

4. **Test matrix.** The issue's acceptance (`cumsum`, `lag`, `lead`, `time_shift`, `change` over windowed, to-one
   and to-many inners, in `max(…)` and `weighted_avg(…, weight=…)`), plus `change_pct` and the hand-written twin
   `X - time_shift(X, -1)` in source and parameter positions. (user)

5. **Mode-axis coverage of the wider rule.** Transform-free inners in source and parameter position — to-one,
   to-many and same-dataset, built-in and custom aggregation, scalar-wrapped, nested second-order, a dataset metric —
   under every `to_many_handling`, asserting values, warnings and errors unchanged and that no message names an
   unwritten `partition_by=`. Measured: unchanged on both backends but for decisions 6–8. (codex)

6. **The `"broadcast"` wrong value is corrected and pinned.** `sum(max(sum(items.qty), partition_by=orders.region))`
   under `"broadcast"` reads 10 / 11 (the inner read at region grain) with a false `degenerate_reaggregation` warning
   today, 5 / 6 after (inner at the query grain, as the default mode reads). (user)

7. **A written twin absorbs the defaulted inner.** `max(sum(customers.spend)) +
   max(sum(customers.spend, partition_by=[orders.region, orders.ordered_at]))` loses its `associated` warning and the
   duplicate degenerate warning, values unchanged — the existing requirement's "the two are one value and it SHALL
   resolve as written". Pinned. (default; codex asked for the `unmark_written_grains` test)

8. **Warning grain order.** With the edit, the `degenerate_reaggregation` message lists the defaulted grain as
   `(date_trunc('month', ordered_at), region)` instead of `(region, date_trunc(…))`. It keeps the query's dimension
   order, as today; pinned by the transform-free scenario. (default)

9. **Golden `param/ungrained_reagg` re-blessed**, 7 dialects, through `ALLOWED_DELTAS`: the ungrained weight
   `count(sales.id)` is now defaulted and named as unwritten (`_cm_sales__id_count` for
   `_cm_sales__id_count_partition_by_region`); SQL structure and executed values unchanged. (user)

10. **Test placement.** A new section of `tests/test_transform_operand_grain.py` (Axiom 11 already lists it as
    enforcing), the three-dataset seed defined there; no arc42 edit. (default)

11. **Spec placement.** MODIFIED in `queries/transforms`, an existing capability; no architecture mapping change. No
    docs change: no documented behaviour changes. (default)

## Risks / Trade-offs

- [The wider pin changes a route or warning for a working query] → decision 5's matrix under every mode on both
  backends; the related test set (transforms, re-aggregation, goldens, laws, mode axis, row supply) run locally.
- [The warning grain order needs a display change beyond the one-line rule edit] → pinned by a test; the fix renders
  a defaulted grain in query-dimension order where the message is built.
- [A FILTER condition reading an aggregate is later allowed] → decision 3's comment and test make the boundary
  explicit, so that change revisits the rule rather than inheriting a silent split.
