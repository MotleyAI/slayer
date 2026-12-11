## Context

See proposal.md (Why). Today a trailing `FILTER` is accepted only on an aggregation call: `core.syntax._with_filters` refuses it on an `AGG(…)` reference (`AggFilterError`) and on anything else ("applies only to an aggregation"); `storage/model_metric_rules._check_agg` and `lang/bind._measure_form` refuse it in stored model-scoped metrics and SLayer SQL. `engine/binding._bind_filtered_agg` already implements one aggregation's `FILTER` (masking every row-level input of a built-in, carrying the condition on the key otherwise).

The crash and the warning were root-caused by reproduction on hand-built DuckDB fixtures (`main` at `5b9a4ca38`):
- **Crash.** `AttachedKey.children()` returns its join coordinates (`on`), and `keys.walk_consumer_positions` walks them as measure positions, so the cohort aggregate inside a re-aggregation's coordinates takes every field mask — the cohort `date_range`, a filter on itself — and becomes a second producer. Planning (`compile/stages._rewrite_regrouped_prebound`) lowers the partition key to the row producer and the coordinates to the masked one; synthesis (`_synthesize_reaggregation_producer`) predicts the slot through the flattened `internal_map` (masked everywhere) and asserts on the miss. Five other synthesis sites predict the same way and fall back to projection position.
- **Warning.** `relationship_safety.grain_member_attributable` → `_grain_node_attributable` lists `TimeTruncKey` with the row-level leaf kinds and judges it by `key_closure`, which walks into the bucketed aggregate's interior (forbidden by Axiom 2.3) and finds its internal anchor unreachable. `undetermined_witness` ("a grain determines X") decomposes a bucket to its source and an aggregate to its partition keys and is right. One verdict drives both the association decision and the warning (`stages.py` ~2563–2683).

Principles that apply: semantics Axioms 2.3, 5, 7, 9, 14 and Law 4; engine P2 (parsing is pure syntax), P4 (interning), P6 (phase is a property of the value), P10 (dependencies are closures); system P8 (one Mode B reader), P11 (fail at save time), P13 (one SQL front end); semantics principles 3 (bare names) and 4 (Ossie superset).

## Goals / Non-Goals

**Goals:** one code path for every `FILTER`; one determination walk; one phase policy for the edges of a key; one answer-slot record read by every producer-synthesis site.

**Non-Goals:**
- DEV-2621 (a ranked aggregate as a time dimension) and DEV-2622 (a filter on a time bucket of an aggregate fails at render) — filed separately, each with its own worktree. Filter disposition (`stages.py` ~1942) treating `TimeTruncKey` as a leaf is noted on DEV-2622.
- The benchmark's `AttributeError: 'FieldSqlKey' object has no attribute 'model'`: it does not reproduce on `main` or v2.2.0; the reproduced crash is the target.
- Changing `key_closure` for its other callers (input safety, population, unrelated datasets).

## Decisions

**D1. One `Filtered(operand, condition)` parse node.** A trailing `FILTER` on any primary that is not an aggregation call parses to it; `AggCall.filter` stays for an aggregation call. Native and statement parsing produce the same node, retiring `AggOf(filtered=True)`. The parser decides nothing about what the operand is (engine P2); the binder does. Its lifecycle covers equality/hash, canonical rendering, `walk_parsed` / `map_refs`, statement validation, SLayer SQL binding and lowering, the SLayer SQL printer round-trip, nesting, and `OVER` (SQL order is `FILTER` then `OVER` on an aggregate; `FILTER` after `OVER` stays refused).

**D2. One distribution function in binding.** It binds the operand, binds `c` once in the frame where the clause is written (references principle 1: keys carry their anchor, never the population, so `c`'s keys and every aggregation's keys meet population-independently), then rewrites the bound key tree: each aggregation whose source has a row-level leaf gets `c` through `_bind_filtered_agg`'s per-aggregation masking (conjoined with an existing condition); an aggregation with no row-level leaf (second-order, ranked over an aggregate) takes none and the walk recurses into its operand; metric references are already expanded in the bound tree, so nested metrics need no special case. `_bind_filtered_agg` becomes this function's one-aggregation case. Rejected: rebinding `c` in each metric definition's own frame (Codex) — `c`'s names are the writer's, and each aggregation's legality is already judged against its own home.

**D3. Identity is structural.** A built-in's condition lives in its masked source, any other aggregation's in `AggregateKey.filter`; structurally equal keys are equal values and intern to one producer (engine P4). So `m FILTER (WHERE c)` beside its written-out form interns once, and filtered/unfiltered siblings stay apart. Rejected: a separate filter-provenance tag on producers (Codex) — it would split equal values.

**D4. Stored definitions and Ossie.** The save-time checks run the same binding as a query (expanding nested metrics), so `c` is checked against every aggregation at save. Ossie core spec Metric Scoping rules 6–7 forbid `FILTER` on `AGG`, so a definition using it is stored only in its entity's `SLAYER` extension (the existing rule for other non-Ossie `AGG` forms), and export follows. Under `ossie-l3`, the component analysis (`storage/semantic_models._component`) takes a component's `FILTER` as its own clause plus every enclosing one, and raises `E_AMBIGUOUS_MEASURE_GRAIN` when it reads another dataset than the component's home — the existing rule for an aggregate's `FILTER`. The Ossie-side analyses read each `FILTER` where it is written, from the Mode B parse; nothing is distributed at save.

**D5. SLayer SQL.** Under `slayer`, `AGG(m) FILTER (WHERE c)` and a bare measure with `FILTER` lower to the native `(<definition>) FILTER (WHERE <c>)`, so a CTE `METRIC(…)` measure needs no second distribution path. Under `ossie-l2` the reading is refused naming the `FILTER` clause: Layer 2 §6 (Argument) leaves "a measure whose input set is modified" to a later extension.

**D6. One determination walk.** `grain_member_attributable(key, home)` becomes `undetermined_witness` with the leaf test "attributable from the home" for field, field-SQL and star leaves; `_grain_nodes` / `_grain_node_attributable` are deleted. A bucket defers to its source and an aggregate to its partition keys (Axioms 2.3, 5). Leaf closures use the existing opaque mode (`opaque=(AggregateKey, *TRANSFORM_KINDS)`), so no check reads an aggregate's interior; `key_closure`'s default and its other callers are unchanged (Codex: narrower than making it opaque globally).

**D7. One phase policy for a key's edges.** One function names each edge's phase: `AttachedKey.on` coordinates, an aggregation's source, arguments, ranking key, `FILTER` condition and `partition_by` keys are row-phase (a partition key is read as a dimension value, Axiom 13); a transform's operand is read at the operand's own phase. Producer discovery, `_walk_attached_reads` and the substitution law all read it, so a coordinate is never a measure position and one producer serves each value (engine P4, P6).

**D8. One answer-slot record.** `compile_synthesized` returns, for each declared root, its answer slot keyed by root and phase; every producer-synthesis site in `stages.py` reads it, replacing prediction through `internal_map` / `at_grain` / `canonical_of` and the projection-position fallback.

**D9. Docs.** `help.aggregations` (FILTER on measures; empty input under `FILTER` vs `sum(iif(…))`), `help.transforms` (`time_shift` of `cumsum` is prior year-to-date), `docs/concepts/datasets.md` (FILTER on metrics; `percentile` is `PERCENTILE_CONT`), `docs/concepts/semantic-models.md` (drop the refusal), `docs/concepts/expressions.md`, and the `metrics` field description in `core/query.py`.

### Decisions log

1. `FILTER` follows any aggregate-valued operand: a metric reference, `AGG(m)`, a parenthesised expression, a transform, a query alias of another metric entry — over the narrower "metric references only", for closure (Axiom 9) and one SLayer SQL path. (user)
2. `c` is conjoined into every aggregation that reads rows; a cell-reading aggregation (second-order, ranked over an aggregate) takes none and its operand is treated in turn. (default — "restricts every row its formula reads", functional-form FILTER requirement)
3. An existing condition is conjoined: `d AND c`; nested `FILTER`s conjoin. (default)
4. Legality and errors are each aggregation's own, so the term equals its written-out form, errors included. (default — the issue's acceptance)
5. An operand with no aggregation that reads rows is refused with a typed error naming the clause. (default)
6. Result keys follow the existing expression-naming rule; filtered and unfiltered never share a key or value. (default)
7. Stored definitions accept the form, `c` is checked at save, and a document keeps it only in the `SLAYER` extension, Ossie rules 6–7 declaring it invalid. (default — the model-scoped-metrics precedent for non-Ossie `AGG` forms; system P11)
8. Under `ossie-l3` an `AGG` call's or enclosing `FILTER` is judged per component; another dataset raises `E_AMBIGUOUS_MEASURE_GRAIN`. (default — the existing rule for an aggregate's `FILTER`)
9. SLayer SQL accepts the form under `slayer` and refuses it under `ossie-l2`. (default — `lang/conformance` and Layer 2 §6)
10. The ranked-aggregate time dimension and the filter on a bucketed aggregate went to DEV-2621 and DEV-2622, each with its own worktree. (user)
11. Crash: one phase policy plus one answer-slot record. (default — structural; engine P4, P6)
12. Warning: one determination walk; leaf closures opaque to aggregates and transforms. (default — structural; Axioms 2.3, 5, 7; engine P10)
13. arc42 tags — `semantics.arc42.md` Axiom 9 gains ` [enforced: test:tests/test_filter_on_measures.py]` after `[enforced: test:tests/test_dev2420_metric_name_parity.py]`; Axiom 7 gains the line `   [enforced: test:tests/test_aggregate_bucket_attribution.py]` after `[enforced: test:tests/test_dev2013_expression_attribution.py]`; `python.engine.arc42.md` P4 gains ` [enforced: test:tests/test_coordinate_phase.py]` after `[enforced: test:tests/test_dev1964_dual_phase_consumption.py]`. (user, approved wording)
14. Test files carry no issue numbers. (default — owner's rule)
15. The benchmark's `AttributeError` does not reproduce; acceptance is on the reproduced crash. (default — the issue)
16. Existing tests pinning the refusal are aligned: the `filter` cases leave the refusal tables of `tests/test_dev2243_model_scoped_metrics.py` (`AGG_QUERY_REFUSALS`, the model-scoped and stored-dataset-metric save refusals) and `tests/test_dev2394_agg_shapes.py`; `tests/test_slayer_sql_measures.py`'s `AGG(sum_sal) FILTER` statement leaves `REFUSALS` for an `ossie-l2` refusal and a `slayer` answer. (user)
17. `c` is bound once in its written frame; per-frame rebinding rejected. (rejected (codex), see D2)
18. Second-order, windowed, `partition_by` and ranked shapes get the explicit recursive rule and tests. (codex)
19. `key_closure` unchanged; the determination walk uses the opaque leaf closure; filter disposition noted on DEV-2622. (codex)
20. A typed phase policy for every key edge, with a single-producer test. (codex)
21. The answer-slot record is keyed by root and phase. (codex)
22. The `Filtered` node's full lifecycle is a task list. (codex)
23. Filter provenance in producer identity rejected; structural identity kept, with sibling and dedup tests. (rejected (codex), see D3)
24. `c` is per source row; filtered empty cells keep their place in transform domains and window buckets. (codex)
25. Save-time validation expands nested metrics; `ossie-l3` judges an enclosing `FILTER` per component. (codex)
26. A test matrix over positions and shapes, with position parity against the written-out form. (codex)
27. A model-scoped metric's `FILTER` legality at save comes from the query binder, through one check shared with dataset metrics (placeholders bound as NULL), from the first member dataset the expression names; the Ossie-side analyses read one tree built from the Mode B parse, and the token rewrite is deleted. (user — review round 1, Q1)
28. The one-Mode-B-reader law test also catches sqlglot's tokenizer; dialect-SQL readers are allowlisted, and `core/portable_sql.py` is a known violation pointing at DEV-2627. (user)

## Risks / Trade-offs

- [The phase policy and the answer-slot record touch every producer-synthesis site] → the compile suites (`test_dev1964_dual_phase_consumption`, `test_producer_cte_sharing`, re-aggregation and transform-domain suites) pin the current plans; run them with the change's local scope, and CI the rest.
- [The determination walk now decides every attributability call] → its callers' suites (association, attribution, row supply, input safety) pin today's verdicts; any change outside time buckets of aggregates is a regression to fix, not to re-bless.
- [`rank(sum(x)) FILTER (WHERE c)` reads as filtering ranks] → the help text states it ranks filtered sums; a filter on ranks is a query filter.
- [A stored definition using the form cannot round-trip through plain Ossie] → it is kept in the `SLAYER` extension, as other non-Ossie `AGG` forms are.
