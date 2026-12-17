## Context

See proposal.md › Why. Today a transform key carries one sort key, the time bucket, and a partition grain whose empty value means both "not written" and "no keys". Measure-level windows (Axiom 11.7) already bind, validate and lower a general order and partition over the operand's cells. `consecutive_periods` is the only ordered transform with no window spelling.

Principles that bind this change:

- `architecture/semantics.arc42.md`: Axiom 5 (determination of keys), Axiom 9 (closure: no "not supported inside" refusals), Axiom 11 (11.3 replaced below; 11.6 domain and 11.7 windows relied on unchanged), Laws 3, 4 and 7 (compositionality, position parity, measure closure), Principle 2.1 (a Mode B construct means the same on every dialect).
- `architecture/system.arc42.md` §3: 4 (SQL built as AST), 8 (one reader and writer of Mode B — the existing order-item node reads and writes `order_by=`), 11 (a stored metric that cannot run is refused at save time).

The spec attaches to the existing `queries/transforms` capability (cross-cutting `queries`); no model or `index.yaml` change.

## Goals / Non-Goals

**Goals:**

- One model of an ordered transform: an order and a series, the time axis its default.
- Every non-calendar order compiles through the measure-level window path, not a second implementation.
- Existing time-axis queries keep their values and their generated SQL.

**Non-Goals:**

- `window=` on aggregates stays time-only; `order_by=` on an aggregation stays refused (Decision 7).
- The rank family takes no `order_by=`.
- No categorical orders and no collation control: a key sorts as the database sorts its type.
- No densifying of a general order.

## Decisions

1. **Order keys are any key a measure-level window takes** — aggregate-valued or determined by the operand grain — over dimension-only keys, which would leave Pareto needing a declared `ROW_NUMBER()` dimension. (user)
2. **Default series = the operand grain members that are not order keys; `partition_by=` overrides; a one-cell series is refused** with the `partition_by=` remedy. Alternative: nothing partitions unless written (the `OVER` rule) — rejected because `cumsum(x)` and `cumsum(x, order_by=<time>)` would differ. (user)
3. **Ties are broken by the remaining grain members, ascending, after the written keys.** Alternatives: refuse an order not provably total; peers share a value (only `cumsum` has a peer meaning). (user)
4. **NULL: the window rule (largest unless placed) on a general order; the "adjacent to nothing" rule only under a calendar order.** Alternative: a NULL key has no position on any order — rejected, it drops cells from a Pareto and differs from `OVER`. (user)
5. **`time_shift` on a general order is a cell shift; its unit argument is refused there.** Alternative: refuse `time_shift` — rejected, `change` would need a second definition. (user)
6. **Order items use SQL order-item syntax** (`value [ASC|DESC] [NULLS FIRST|LAST]`), the node `OVER` and `ARRAY_AGG` already use, over the `asc()` / `desc()` wrappers GitHub #578 proposes. (user)
7. **`window=` stays time-only.** A moving window over cells is the `OVER` form with a `ROWS` frame. (user, non-goal)
8. **One time-bucket order with several cells per bucket is refused for the calendar-stepped transforms**, with two remedies, over silently stepping by cell. (user)
9. **Axiom 11.3 replacement.** (user, approved wording) Replace the whole 11.3 bullet with, verbatim:

   > - **11.3 Ordered** (`cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct`, `consecutive_periods`). The **order** is the `order_by=` keys, each aggregate-valued or determined by the operand grain (Axiom 5), else the query's active time bucket, which must be in the operand grain; the operand grain's remaining members follow, ascending. A **series** is the cells agreeing on `partition_by=`, else on the grain members that are not order keys. An order of one time bucket with one cell per bucket in each series is **calendar**: a step is a calendar step, a bucket absent from the series a gap, never a neighbour, `cumsum`, `lag` and `lead` alone stepping over the domain's cells (11.6); a frame bound selects which buckets are shown, and `time_shift(E, k)` reads `E` evaluated with the frame moved by `k`, an axis-free constituent keeping its in-frame value. Any other order is the window of 11.7 over these keys and series: a step is a cell, and a calendar-stepped transform over one time bucket with several cells per bucket is refused. [enforced: test:tests/test_dev2429_moved_frame_shift.py] [enforced: test:tests/test_ordered_transforms.py]

   `tests/test_ordered_transforms.py` is created in the tests stage and holds the executed-value scenarios of the three new behaviour requirements.
10. **`cumsum` named beside `lag` / `lead` in 11.3** as cell-stepping, so the several-cells refusal cannot be read as covering it. Included in the wording of Decision 9. (codex; user, approved wording)
11. **The mixed-case refusal covers only `time_shift`, `change`, `change_pct` and `consecutive_periods`**; `cumsum`, `lag` and `lead` have no calendar step to lose. (default)
12. **The function form compiles through the 11.7 window path** — the structural fix: one binding, validation and lowering of order and partition keys. `consecutive_periods` over cells is the one new lowering, built on the same ordered series. (default)
13. **The transform key carries a canonical order and a written-or-not partition.** The single time key is replaced by an ordered sequence of items (value, direction, NULL placement); the partition distinguishes "not written" from `[]`. Both take part in identity, child traversal, re-rooting and canonical rendering, so `lag(x, order_by=k)` and `lag(x, order_by=k, partition_by=[])` are distinct values. A transform that writes neither keeps today's key, so existing goldens do not move. (codex)
14. **Implicit keys are ascending, NULL largest, in canonical-name order**; "`order_by=<time>` equals writing nothing" is stated for the ascending key only. (codex)
15. **The one-cell-series refusal is the plan-time condition** "`order_by=` written, no `partition_by=` written, no order key is an operand grain member". (codex)
16. **Existing requirements that say the axis is always the time bucket are modified in the delta**, not left to contradict the new ones. (codex)
17. **Occurring values are per series**, as `lag` steps today (Axiom 11.6). (default)
18. **A filter on an order key is a field filter**; the moved frame exists only under a calendar order. (default)
19. **Requirements live in `queries/transforms`**; no new capability. (default)
20. Codex's test-scope and help-page findings are folded into tasks.md §1 and §4. (codex)

## Risks / Trade-offs

- [A coarser `partition_by=` silently changing calendar semantics] → refused for the calendar-stepped transforms (Decision 8).
- [String order keys sort by each database's collation, so a result can differ by database] → documented as the database's order; the specified scenarios use numeric and aggregate keys.
- [Existing time-axis SQL drifting] → a transform writing neither argument keeps its key and its path; the existing transform goldens are the regression net.
- [The function form and the `OVER` form disagreeing on a general order] → one lowering path (Decision 12), and a scenario asserting equal values.
