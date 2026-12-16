## Context

See proposal.md — Why. The NULL is what the normative text said, not a planner slip:

- `queries/semantics` › Second-order aggregation: the operand's rows are its constituents' row
  supply "whatever the query's population".
- Axiom 4: a cell with no home rows takes the aggregation's empty value.
- Against them, scenario "Degenerate re-aggregation is identity plus a warning": the value equals
  the operand per cell.

The two disagree exactly in a query cell outside the operand's supply. Such a cell exists under a
named population and, with none, when a sibling measure supplies it.

**Structural cause.** `_synthesize_reaggregation_producer` (`slayer/engine/compile/stages.py`)
builds every re-aggregation as a carrier at the operand's union grain plus an outer producer
grouping it. The carrier's rows are the operand supply (`_operand_supply` →
`row_supply.operand_branches`), or the host's own groups when `_cells_are_the_carrier`. For a
degenerate re-aggregation the outer producer then has no row in a cell the supply lacks, and the
attach fills the aggregation's constant empty value.

**Principles that apply.** Semantics Axioms 2.4, 4, 5, 6, 10, Laws 3, 4, 7; engine P4 (a producer
interns by its body alone), P6, P9 (no new type error); system P4 (SQL as AST).

Probed on DuckDB at `5ecca1f62`, three-dataset seed, North April (now → after):

| Metric | Now | After |
| -- | -- | -- |
| `max(CZ)`, `sum(CZ)`, `avg(CZ)`, `median(CZ)`, grain written | NULL | 0 |
| `count(CZ)`, `count_distinct(CZ)` | 0 | 1 |
| `max(count(items.*))` | NULL | 0 |
| `wsum(CZ, weight=count(orders.*))` | NULL | 0 |
| `sum(orders.amount + max(CZ))` | NULL | 35 |
| `weighted_avg(orders.amount, weight=max(CZ) + 1)` | NULL | 35 |
| `max(CZ) + 1` | NULL | 1 |
| `max(CZ + sum(orders.amount, partition_by=orders.region))` | NULL | 205 |
| `sum(max(CZ))` | NULL | 0 |
| `last(CZ, sum(orders.amount))` | NULL | 0 |
| `max(CZ)` beside `sum(orders.amount)`, no population | NULL | 0 |
| `max(CZ)` with filter `orders.amount < 50` | NULL | 0 |
| filter `max(CZ) = 0` beside `sum(orders.amount)` | no rows | North April, 35 |

Every other value in the delta scenarios was read off the current code with the degenerate form or
its bare operand, except four not probed: the two-stage query, the
`avg(… + sum(orders.amount, G), partition_by=orders.region)` parity value 53.75, the error-mode
refusal of the associated shape, and the keyless re-aggregation over an empty dataset.

## Goals / Non-Goals

**Goals:**

- A degenerate re-aggregation reads its operand's value in every cell it is read in, in every
  position, for every aggregation, through one code path.
- The operand's cells, the rows a measure supplies and `row_sources` do not move.

**Non-Goals:**

- Transforms: `cumsum(CZ)` stays NULL outside its domain (Axiom 11.6).
- A windowed outer aggregation; an outer grain coarser or finer than the operand's; a dimension
  resolved by `to_many_handling`.
- Any per-aggregation scalar rewrite of the degenerate form.

## Decisions

1. **Which rule gives the cell its value.** Options: (A) a re-aggregation at its operand's grain
   reads the operand's value in each cell; (B) under a named population the operand's cells are the
   population's cells at the operand grain; (C) the spec stands, NULL is correct. Taken: A. It
   fixes named and inferred queries alike, keeps a value independent of the population and of
   sibling measures (Law 3), and leaves "the operand's cells never depend on the population" true.
   B reverses that scenario and does not fix the sibling-measure case. `(user)`
2. **Axiom 2.4 wording.** Added after "…at their union grain — not a model.":
   "A **degenerate** one — unwindowed, its grain its operand's — is homed on the cell itself: its
   one row is the operand's value there (Axiom 10)."
   Added to Axiom 2's tag list: `[enforced: test:tests/test_degenerate_reaggregation.py]`.
   `(user, approved wording)`
3. **Count-family values change.** `count(CZ)` reads 1 and `max(count(items.*))` reads 0 in North
   April, as consequences of decision 1. `(user)`
4. **"Degenerate" is the existing predicate**, `not broadcast_dims and union_grain == outer_grain`,
   the one behind the `degenerate_reaggregation` warning, minus a windowed outer, which reads its
   frame's cells. No second definition. `(default)`
5. **Every reading position.** The axiom homes the value on the cell and names no position.
   `(default)`
6. **A real aggregation over one row per cell, not a scalar rewrite.** Custom and overridden
   aggregations are arbitrary SQL templates, so only a real aggregation covers all of them with one
   path. `(default)`
7. **Transforms are out of scope**: Axiom 11.6 rules them explicitly. `(default)`
8. **Specs attach to existing capabilities** under the cross-cutting `queries` group; no mapping
   change. `(default)`
9. **An explicit evaluation relation, not `_window_endpoints`.** The degenerate carrier's rows are
   the concrete rows of the relation reading the value: a named population's cells at the grain, an
   inferred stage's planned supply, an enclosing carrier's rows, a home's cells for a row-level
   read. `_window_endpoints` rebuilds cells from the host and the population filters and cannot
   express the last three. `(codex)`
10. **The evaluation relation is a structural input of the producer body**, part of its interning;
    a reader's identity never enters the registry key (engine P4). `(codex)`
11. **Two relations, kept apart in the spec.** The operand's rows and `row_sources` are unchanged;
    the one row per reading cell never becomes an operand cell or a supplied row. `(codex)`
12. **Tests added from the review**: inferred alone versus beside a sibling with `row_sources`;
    filter-only and order-only occurrences; field filters and both phases; ranked shapes; reader
    shapes (dimensionless, spine, product anchor, later stage); modes; keyless; outer `FILTER`;
    positions enumerated, with computed dimension and saved metric; a direct regression for the
    removed xfail; a producer-sharing test. `(codex)`
13. **Axiom 2.5 needs no edit.** Finding: "homed on the cell itself" makes the home depend on the
    reader. The degenerate home is fixed by the node's own grain and operand type, as 2.5 requires;
    which cells exist is the population's business (2.9). `rejected (codex)`

## Risks / Trade-offs

- [The evaluation relation differs per reading position, and the synthesis runs in nested
  contexts] → the parity matrix covers each position; a position where the reader's rows cannot be
  handed to the carrier is a plan question, not a place to fall back to the operand supply.
- [A producer shared by readers with different cells] → decision 10; the sharing test pins one
  producer per distinct evaluation relation and one value per cell.
- [Existing tests or goldens pinning NULL or a 0 count in such a cell] → aligning one needs the
  user's approval, naming the file and the change.
- [The four unprobed values above] → pr-tests reads them off the bare-operand form first; a
  mismatch with the delta is a plan edit to propose, never a silent change.
