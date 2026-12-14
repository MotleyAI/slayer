## Context

See proposal.md — Why. The binder expands a saved metric into its bound value only where it is handed a metric-resolution context (`MetricResolutionCtx`), created by `bind_expr(allow_metrics=True)` for metric and computed-dimension expressions and dropped at every aggregation boundary, in `bind_filter` and in order binding. Elsewhere `_resolve_saved_metric` raises `_ineligible_saved_metric_error`.

A probe with that gate lifted (DuckDB; local and cross-dataset metrics; `d.m` and `AGG(d.m)`) showed:

- Equal to the longhand already: filter, order key, aggregation argument, `CASE` inside an aggregation source, transform input, root-less filter, downstream-stage filter. Partition key and `FILTER (WHERE …)` refuse with the longhand's own typed error.
- Still different, each because the position classifies a reference by its spelling:
  - a bare reference as aggregation source: `ValueError: Aggregation source must resolve to a field / star` (the `Ref`/`DottedRef` branch of `_bind_agg_source`; `_source_is_reaggregation` is syntactic);
  - a plain dimension entry: an internal "no routing disposition" error, or `RecursionError` for an ungrained metric;
  - a time-dimension field: a bare `ValueError` from `_resolve_field_ref` instead of `TimeDimensionFieldError`.
- `_aggregation_frame` picks the dataset an aggregation reads from by the source's spelling (`_source_anchors`) before the metric is expanded.
- The raw-row refusal (`slayer/engine/bind_inputs.py`) uses its own detector; its wording differs between name and longhand.
- The deprecated bare spelling (`rev`) already converts to `orders.rev` in every position.
- With `--runxfail`, both DEV-2387 strict xfails pass; twelve tests pinning the refusal fail (listed in tasks.md §1).

Principles that bind this change: semantics Axioms 9, 13, 14 and Laws 3, 4; engine P1 (no string rewriting after parsing — expansion stays on bound values), P2 (the parser resolves no saved measure), P3 (the binder is a pure function of parsed, scope, bundle — no context variables), P4 (name and longhand intern to one slot), P9 (user-facing algebra type errors raise in the checker); system P11 (a stored metric is checked at save with the same check). No arc42 principle is contradicted. No model, import-law or spec-mapping change: both capabilities stay where `architecture/` maps them.

## Goals / Non-Goals

**Goals:**

- One rule for every reference that resolves to a saved metric, in every position (specs/queries/saved-measures).
- The whole bug class removed: no position decides what a reference is before resolving it.

**Non-Goals:**

- The longhand's own refusals stay: an aggregate as a partition key, an aggregate in `FILTER (WHERE …)`, an aggregate in a raw-row query, an ungrained aggregate as a dimension.
- Raw-row error wording stays different between a name and its longhand.
- Stored fields, dataset filters and row-level-security predicates keep their reference rules.

## Decisions

1. **The two-position rule is a limitation; closure and position parity win.** Options: keep the rule and name it in Axiom 9's residue; or remove it. Taken: remove it. `(user)`
2. **Align the twelve existing tests and remove the two strict xfail markers**, as listed in tasks.md §1. `(user)`
3. **arc42 tags.** In `architecture/semantics.arc42.md`, add to Axiom 9, after `[enforced: test:tests/test_dev1919_home_rooted_attached_inputs.py]`, and to Law 4, at the end of its tag list keeping `[review]`, the tag `[enforced: test:tests/test_dev2420_metric_name_parity.py]`. `(user, approved wording)`
4. **DEV-2387 is absorbed.** Its content is in DEV-2420's description and it is closed as a duplicate. `(user)`
5. **Fix the structural cause, not the listed positions.** Symptom: a named metric is refused where its expression is accepted. Cause: positions classify a reference before resolving it, by a per-position flag or by spelling, which Axiom 9 forbids. Options: lift the gate in the four positions the issue lists; or resolve every reference to one typed value on every bind edge and let each position act on that type. Taken: the latter — `allow_metrics` and the optional context go, `_ineligible_saved_metric_error` is deleted, and the spelling-based branches (aggregation source, plain dimension entry, time-dimension field, aggregation frame, raw-row detector) classify by the bound value. `(default)`
6. **Model-scoped metric names and `AGG(d.m)` follow the same rule**; they pass through the same gate. `(default)`
7. **A plain dimension entry naming a metric keys as written** (`orders.by_status`), per "Naming and metadata of dotted references". `(default)`
8. **Name and longhand fail with the same error type; wording may differ.** `(default)`
9. **The deprecated bare spelling keeps converting in every position**, as the slack pass already does. `(default)`
10. **The rule is stated on the reference's own meaning**: its formula bound in its declaring frame and composed onto the path, equal to the longhand wherever one exists. A composing metric with no legal longhand therefore has a defined value in the new positions. `(codex)`
11. **An aggregation over a metric reference reads the dataset its longhand reads**: the frame derives from the bound source, not the source's spelling. `(codex)`
12. **Scope is query expressions and stored metric expressions** (dataset and model-scoped). Stored fields, dataset filters and security predicates are unchanged. `(codex)`
13. **The cycle chain is path-local**: one immutable context per top-level bind, extended only while descending into a metric, so `a + a` and diamonds are not cycles and a cycle through an aggregation, filter or argument is found. `(codex)`
14. **The raw-row refusal follows what a reference resolves to**, covering `AGG(d.m)`, model-scoped bare names and alias shadowing. `(codex)`
15. **Result keys are asserted**, not only rows: a metric as a bare aggregation source, `AGG(d.m)`, routed and short-form cross-dataset references, aliases, and a hidden order key adding no column. `(codex)`
16. **Dimension and time-dimension conversions get focused tests**: a row-level metric as a plain dimension and as a time dimension (datatype, granularity and zone checks kept); aggregating variants give the longhand's typed error. A row-level metric is a legal time-dimension field. `(codex)`
17. **Variables inside a metric expanded in a new position are tested**, bound and missing. `(codex)`
18. **The old requirement is REMOVED and the new one ADDED**, not MODIFIED. Options: MODIFIED, which must keep the published scenario titles "Aggregation suffix on a dotted saved measure errors" and "Ineligible positions error clearly" although they would no longer error; or REMOVED plus ADDED. Taken: REMOVED plus ADDED, so no scenario title states the opposite of its body. `(default)`

## Risks / Trade-offs

- [A query that relied on the refusal now runs] → It returns what its longhand returns; listed as BREAKING in the proposal.
- [Other consumers classify by spelling: population inference, `recommend_population`, the facade translator, bind records] → tasks.md §3 sweeps each; the parity suite runs root-less and model-scoped forms.
- [A name and its longhand intern to different slots in some position] → the suite asserts equal bound values wherever a longhand exists.
- [Goldens pinning emitted SQL for affected shapes] → none expected, since the longhand shapes already compile; any that move are re-blessed against the longhand's SQL.
