## Context

See proposal.md › Why. A re-aggregation compiles as producer-over-producer in the re-aggregation
synthesis (`compile/stages.py`): a carrier producer at the operand's union grain carries every
constituent, and an outer producer aggregates the carrier's cells by the outer grain through the
association kernel (cells as entities). Outer parameters and `first` / `last` ranking keys are
already typed against the operand grain by one determination predicate, their fields riding the
carrier and picked once per cell. `window=` and `FILTER` never got that route: the synthesis
refuses `window=` before time-dimension resolution, and the filtered-aggregation binder refuses
`FILTER` over an attached source. Over rows, a carried filter (ranked aggregations, star counts
over a joined condition) is refused beside `window=`.

Symptom → structural cause: the refusals are where two aggregation inputs fall off a path that
treats the outer aggregation as an aggregation homed on its operand dataset (Axiom 2.4, Axiom 6).
The fix routes them through that path — one input typing against the home grain, one kernel
decision (reducer × associate) for the outer producer — instead of special-casing the
re-aggregation (Axiom 9 closure).

Principles that apply: semantics Axioms 2.3, 2.4, 2.7, 4, 6, 7–8, 9, 11.3, 14; engine P1 (typed
pipeline), P4 (interning — filtered and unfiltered outers intern apart), P10 (dependencies are
closures); system §3 P4 (SQL as sqlglot AST) and P10 (one typing). No arc42 or LikeC4 edit; every
delta modifies an existing, already mapped capability.

## Goals / Non-Goals

**Goals:**
- One input-typing rule for every input of a second-order aggregation (parameters, ranking key,
  `FILTER` condition), judged against the operand grain.
- One kernel decision for the outer producer: the trailing-window reducer when windowed, ranked
  for `first` / `last`, plain otherwise, each associating over the operand's cells.
- A carried filter composes with `window=` on every aggregation, rows and cells.

**Non-Goals:**
- An aggregate, transform or metric inside a `FILTER` condition (DEV-2421, for rows and cells).
- `FILTER` restricting by association across a non-determining path for a non-star aggregation
  (rows or cells).
- `AGG(m) FILTER` (DEV-2521).

## Decisions

1. An undetermined `FILTER` condition column over an operand dataset is a typed
   `AggregationFilterError` (column, operand grain, `partition_by=` remedy) — not association, not
   re-homing: one input-typing rule with parameters and with row `FILTER`, which refuses a
   condition its home does not determine; Axiom 14's "loudly excluded" branch. Association was
   weighed (Axiom 14 allows it; star counts associate over rows) and rejected as the only non-star
   `FILTER` that would associate. (user)
2. The tracker issue's acceptance "the outer `FILTER` equals its `CASE WHEN` spelling" is replaced
   by "equals the aggregation over the passing operand cells": a `CASE WHEN` with a row-level leaf
   is a mixed source homed on the rows (Axiom 2.4) — on the DEV-1847 sales fixture,
   `sum(CASE WHEN sales.region = 'North' THEN sum(sales.amount, partition_by=sales.city) END)`
   reads North 270 (3 Alpha rows × 70 + 60), not a cell filter. (user, via 1)
3. Aggregates inside the condition stay refused here; DEV-2421 lifts them uniformly. (default)
4. A cell's window time is its bucket start — the operand dataset's own bucket column (Axiom 6).
   Overlap semantics would be a new concept; reading the cells' source rows' times would inspect
   how the operand was built (Axiom 9). (default)
5. An outer window needs the active bucket in the operand grain, else `TimeAxisError`, as for a
   time-ordered transform (Axiom 11.3); no time dimension → the row-level windowed error. (default)
6. Ranked `window=` + `FILTER` is lifted over rows and cells; no tracker issue covered it. (user)
7. The star-count windowed `FILTER` over a joined condition is lifted with it — the same refusal,
   so no ranked-only special case. (user)
8. `FILTER` keeps the `AggregationFilterError` family for its determination error. (default)
9. No arc42 / model edits; no new capability. (default)
10. One spine scenario for an outer window over a spine-backed operand (empty buckets, `count` and
    a nullable reducer); a failure traced to DEV-2517 / DEV-2527 comes back to the user for a strict
    xfail against that issue. (user, after codex)
11. The outer producer's single kernel becomes the trailing-window kernel when windowed, carrying
    the cell de-duplication in its association slot and filling its endpoints, so output buckets
    with empty intervals survive — a regroup plan has exactly one kernel. (codex)
12. The carrier's bucket start is each interval row's time; `bucket_end` still comes from each
    output endpoint — never a bucket-start-relative frame. (codex)
13. The active bucket joins the requested outer grain before an ungrained aggregate parameter is
    normalised to it, so that parameter is typed at the windowed grain. (codex)
14. `FILTER` determination runs on the whole condition through its dependency closure — the same
    complete-value predicate as parameters — never leaf by leaf. (codex)
15. Filtered and unfiltered outers side by side (named and unnamed, `first` / `last` included) are
    pinned by values and distinct producers. (codex)
16. A windowed, filtered custom aggregation reading `COUNT(*)` or a bare column is covered (the
    published scenario "Filtered custom aggregation in a trailing window" plus `dsum` over cells).
    (codex)
17. Every position is exercised by executed values: measure filter, order key, arithmetic,
    transform input, source of a further re-aggregation, parameter, computed dimension. (codex)
18. Unattributable outer dimensions under a windowed outer resolve exactly as the unwindowed outer
    does today (the existing association of operand cells), the window only narrowing the cells; a
    structural test pins that the outer reads carrier rows and never re-joins raw rows. (codex)

## Risks / Trade-offs

- [The trailing-window kernel assumes a producer-plan bucket slot read from the model rows] →
  thread the carrier's bucket column as the interval-row time explicitly; the 90-day and 1-month
  scenarios pin the frame.
- [Removing the `_carrying_filter` refusal reaches every carried-filter path] → row scenarios for
  ranked and star counts, plus the published custom-aggregation window scenario.
- [DEV-2517 (in progress) changes second-order operands on the spine] → the spine scenario may need
  a strict xfail against it, with the user's approval at that point.
- [Existing tests pin the refusals] → aligned with approval at the tests stage:
  `tests/test_dev1847_gate.py::test_outer_window_fails_closed`,
  `tests/test_dev2436_ranked_aggregation.py::TestReaggregationRefusals`,
  `tests/test_dev1976_dimension_values.py` (`reaggregation-window`, no time dimension, family
  changes), `tests/_dev1871_raise_ledger.py` (the window checker's row goes, the new checker's row
  comes).
