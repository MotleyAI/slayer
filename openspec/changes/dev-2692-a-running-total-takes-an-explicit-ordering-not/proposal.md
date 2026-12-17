## Why

`cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct` and `consecutive_periods` order by the query's time bucket only, so a running total over a ranking (Pareto: "how many customers account for 80% of revenue?", GitHub #578) needs a multi-stage workaround. The cause is structural: the function family hard-codes one axis, while measure-level windows (`queries/window-functions`, Axiom 11.7) already carry a general order and partition — two models of one thing.

## What Changes

- The seven ordered transforms take `order_by=` (one SQL order item or a list: `value [ASC|DESC] [NULLS FIRST|LAST]`) and `partition_by=` (a key or a list; `[]` is the whole result).
- With neither written, every transform keeps its time-axis meaning; `order_by=<the time dimension>` ascending equals writing nothing.
- An order that is not one time bucket with one cell per bucket per series steps over cells: it is the measure-level window over the same keys and series, with the operand grain's remaining members as implicit ascending tie-breaks.
- `time_shift`, `change`, `change_pct` and `consecutive_periods` over one time bucket whose series can hold several cells per bucket are refused with a typed error naming two remedies.
- With `order_by=` the transforms work in a query with no time dimension; the no-time-dimension error of a transform also names `order_by=`.
- `order_by=` naming one of several time dimensions selects the axis for that transform without `main_time_dimension`.
- Axiom 11.3 of `architecture/semantics.arc42.md` is replaced by the approved wording (design.md › Decisions 9–10).
- Docs: the Pareto question as a worked example; the transforms help page and concept pages describe the order and series rules.

Not in this change: `window=` on aggregates stays time-only; the rank family takes no `order_by=`; no categorical orders or collation control; no densifying of a general order.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/transforms`: ordered transforms take an explicit order and series; new requirements for the order and series rule, the calendar order, the general (cell-stepped) order, positions and dialect coverage; four existing requirements reworded where they say the axis is always the query's time bucket.

## Impact

- `slayer/core` — Mode B reader and writer (`order_by=` order items as a transform argument), the transform key (a canonical order, and a written-or-not partition).
- `slayer/engine` — binding and elaboration of order and partition keys, the calendar / general classification, the typed refusals.
- `slayer/sql` — the general order lowers through the measure-level window path; `consecutive_periods` over cells.
- `architecture/semantics.arc42.md` — Axiom 11.3.
- `docs/concepts/expressions.md`, `docs/concepts/time.md`, `slayer/memories/help_content/04_transforms.md`, MCP / GraphQL reference text that says transforms need a time dimension.
- No stored-format change: `order_by=` lives inside Mode B expression text.
