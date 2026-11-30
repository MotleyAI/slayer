## Context

See proposal.md for motivation. The current state:

- `query_engine._infer_population_of` runs before the bundle exists. It calls `population/row_supply.py` (`plan_rows`, `plan_spine_rows`), which reads the query's text and returns a host, a `RowSupply` whose branches are dimension-only `SlayerQuery` cells, `row_sources` and the reported population. `plan.py` `_plan_cells` parses and binds each cells query again.
- `compile/stages.py` `_operand_supply` / `_operand_branches` / `_operand_cells` build a second-order operand's rows from bound keys.
- Axiom 12.3 therefore has three implementations (first-order text rule, the carrier's bound rule, the DEV-2511 interim for a second-order metric) and Axiom 12.2 has two (`dimension_anchor`, `_grain_anchor`).

Constraints:

- The import law (`architecture/model.c4`): `population` imports only `cardinality`. `plan → compile`, `plan → elaborate` and `compile → population` exist; `plan → population` does not. `query_engine` is the engine root and may import any child.
- Engine P9: the compiler never reads `core.syntax`. A supply planner in `compile` therefore cannot read query text.
- Engine P1: no stage writes query text from a later stage's output.
- Engine P3: binding is a pure function of (parsed, scope, bundle); storage is read once.
- The host an inferred stage is bound under depends on its metrics' homes in three cases: one full-grain home with no anchor need, the unit, and several branches with no single anchor.

Principles that apply: semantics Axioms 2.4, 2.5, 2.9, 12.2–12.4, 14, 15 and Laws 4, 7, 8, 10; engine P1, P3, P9; system P4.

## Goals / Non-Goals

**Goals:**

- One implementation of Axiom 12.3, over bound values, for the query's rows and every operand's rows.
- One implementation of Axiom 12.2's anchor rule.
- The same hosts, rows, values, `row_sources`, reported population, warnings and refusals as today, outside the DEV-2517 shapes.

**Non-Goals:**

- A host that does not depend on metrics (DEV-2525).
- The text reading that stays in `population/inference.py`: dimension references for the anchor, dataset heads for datasource scoping, saved-metric filter references for scoping, spine factoring. All of it runs before a bundle exists.
- Merging `_plan_domain` (a transform producer's rows) with the supply builder.
- A dimension anchor spanning unconnected datasets beside a metric homed in one of them. It stays refused as today (probed: `UnrelatedDatasetError`, from the product-split refusal for query dimensions and from Axiom 3.1 for a partition key). An operand grain therefore never reaches a product anchor in this change.

## Decisions

1. **Type first, then host.** An inferred stage is bound in part under a provisional host, its rows are planned from that bind, and the stage is then bound in full under the host the row plan picks. Weighed against a host fixed from the dimensions alone, with today's "planned straight from the home" SQL recovered by a lowering: that keeps one bind but makes SQL parity depend on a new lowering, and is filed as DEV-2525. (user)

2. **Bound cells end to end.** A supply branch's cells are built from bound dimension keys, the binder's field-typed filter conjuncts and bound witnesses, by one cells builder shared with the second-order operand. `RowSupply.branches`, `RowSupplyBranch`, `bound_supply`, `_plan_row_supply` and `_plan_cells` are removed. Weighed against keeping cells as dimension-only queries assembled from the query's own entries: that keeps cells SQL identical but leaves two cells builders and a witness written as text from bound values (against P1). Golden SQL changes need the user's sign-off one by one. (user)

3. **DEV-2517 folded in.** Both repros and the nested approximation are fixed here, and DEV-2517 closes with this PR. Weighed against a shared builder parameterised to keep today's three behaviours for an operand with no full-grain constituent. (user)

4. **The resolver roots a rootless query at the dimension anchor, else the provisional host, and binds nothing.** Weighed against asking the engine's bound planner, which would make entity extraction fail wherever binding fails. (user)

5. **One anchor rule for every grain.** `_grain_anchor` is removed. Weighed against keeping it for operand grains. (user)

6. **`tests/test_dev2218_spine_rows.py` `test_a_saved_spine_pin_refuses_a_product_split_as_direct_execution_does`** drops its `stored_rows` import and assertion. In their place the stage is stored as a query-backed dataset (written straight to storage, since saving through the engine refuses it) and a query reading that dataset must raise `UnrelatedDatasetError`. The direct-execution assertion stays. (user)

7. **The supply rule.** For a term `T` at grain `G` with dimension anchor `A(G)`:
   - A constituent typed at `G` whose home determines or associates every key of `G` is full-grain and supplies its home's cells, by its own route, whatever its `FILTER`.
   - A transform or second-order constituent supplies its own operand's rows, by this rule at its own union grain, read on `G`.
   - With no full-grain constituent, `T` supplies the union, over its constituents, of `A(G)`'s cells agreeing with that constituent's cells. Axiom 12.3 states the union and Law 4 requires it.
   - An aggregate-free term supplies `A(G)`'s cells.
   - On the spine, a constituent's cells are its tuples with a cell in a visible bucket, judged with every `window=` and `time_shift` between it and the term's root. A witness is a bound key: the count of the home's rows under those windows and shifts.

   The query's rows are this rule for each metric at the query's dimensions, united. A second-order operand's rows are this rule at its union grain. (default)

8. **Pipeline.**
   1. Before the bundle (`query_engine`, `inference.py`): datasource, dimension anchor, reported population, the `unit` / `product` / `anchor` flags, and the provisional host. Raw rows and metric-free queries are fully decided here, as today.
   2. Typing bind (`plan.py`, inside `_StagePlanner._attempt`): the stage's dimensions and metrics, with no filters, order or checks, bound under the provisional host; homes resolved.
   3. Row plan (`compile/row_supply.py`): the host, whether the rows are the host's own cells, `row_sources`, and the product-split refusal.
   4. Full bind under the final host, re-rooting the attempt's bundle when the host moved; then elaborate and compile once. The supply's branches are built during compile.
   5. `row_sources` come back on the planned stage; `query_engine` reads them from the planned root. The reported population comes from the anchor.

   (default; steps 2 and 4 as amended by decisions 14 and 15)

9. **Host rule unchanged.** The sole full-grain home when no anchor is needed; the unit's first supplying home; the anchor otherwise. Where today's rule fell back to `first_metric_anchor`, it falls back to the provisional host. (default)

10. **Provisional host.** The dimension anchor when it is one dataset, else its first component, else the first dataset a metric names, else the first a filter names. It is today's `first_metric_anchor` head scan, moved to `inference.py`; it classifies nothing. Any named dataset serves, because an aggregation is read from its own frame (Axioms 2.5, 2.9; `queries/population` › *A named population never routes to a home*). (default)

11. **A typing-bind failure propagates.** (default)

12. **Stored inferred stages.** A query-backed dataset's `population_inferred` stage takes the same path when spliced, anchored at its pin; a pin of the spine itself re-infers its anchor from its other dimensions, as today. `stored_rows`, `SplicedRows` and `bundle.spliced_rows` are removed. `query_engine` puts each such stage's anchor on the bundle, since `plan` has no arrow to `population`. (default)

13. **IR.** `RowSupply` keeps `unit`, `product` and `anchor`. A per-stage anchor record (the anchor's datasets and its deferred inference error) rides the bundle for the root stage, each named stage and each stored inferred stage. (default)

14. **The typing bind covers only what the row plan reads.** Filters and order keys are read from the host and can be ambiguous from the provisional host while fine from the final one; dimensions and metrics cannot, by decision 10. The typing bind is therefore never reused as the stage's bind: an inferred stage with metrics is bound twice, once in part and once in full. Codex's alternative, rebinding under every candidate host, is rejected: no candidate exists before the homes are known. (codex)

15. **The typing bind sits inside the splice retry loop.** Typing bind, homes and row plan run in each `_attempt`, on that attempt's scope and bundle, and are discarded when the attempt is retried after a splice. (codex)

16. **A branch keeps agreement keys finer than the consuming grain.** `PlannedRowBranch` gains agreement keys beyond the grain it supplies: restrictions join on them, and the branch is then distinct-projected onto the grain. The generator's rule that a cells plan projects only stage dimensions is relaxed for those keys alone. (codex)

17. **One anchor solver, two adapters.** The solver takes determination items. The text adapter reads the query's dimensions before any bind. The bound adapter reads a grain's keys: the field leaves outside aggregates, an attached value contributing its partition keys. (codex)

18. **The cells builder reads the elaborated stage's own scope and bundle**: query extensions, sibling stage schemas, placeholders, zone, bound variables, the spine factor, product components read across `×`, and window fields. Variables are already bound when it runs, so no separate binding of cells is needed. (codex)

19. **Supply filters are the binder's field-typed conjuncts as bound keys, after alias resolution.** A dimension alias, a saved-metric name and a mixed conjunction are each typed by the binder, not by the supply. (codex)

20. **Anchor framing on the spine is unchanged and explicit.** An anchor component reaching an axis supplies its in-frame cells; one reaching none meets every bucket; a single anchor's cells are bucketed unless a coarser term restricts them; spine bounds stay bounds. (codex)

21. **Module boundary.** `compile/row_supply.py` holds the supply rule and the row plan. It takes the cells planner as a callable, as `_operand_branches` does today, so it does not import `compile/stages.py`. It may call `population` and `cardinality`; `population` never imports it; `plan` orchestrates. `la-arch-check` is a task. (codex)

22. **The dimension anchor stays text-read in `inference.py`.** The resolver, datasource scoping, raw rows and the saved-query pin need it before any bind. (default)

23. **No arc42 or `.c4` edit.** If `la-arch-check` asks for one, it is presented to the user as its own approval. (default)

24. **The DEV-2523 test** (`tests/test_dev2420_metric_name_parity.py::test_a_model_scoped_metric_as_an_order_key_and_inside_an_aggregation_source`, red on `main`) is in this change's test scope and passes by construction. Closing DEV-2523 is left to the user. (default)

25. **Scenario numbers were probed on today's engine** (DuckDB, `85c69d1fd`) wherever a form already works: the operand-as-a-metric results of the new `queries/population` and `queries/semantics` scenarios, in the many-to-one variant and in the variant with no declared cardinality and a keyless `customers`. The spine numbers are DEV-2517's probed table. Each second-order form's expected value is its operand's. Today the second-order forms return: (WEST, retail) NULL for the mixed operand; EAST 50 for `sum(F)`; a `PopulationInferenceError` for `sum(X)` in the keyless variant. (default)

26. **Adding an attached-value measure keeps the row count only under a stated population.** An inferred query's rows are its measures' row supply, so a re-aggregated or row-grain measure may add rows. Both `queries/semantics` requirements carrying the old clause are modified to say so. (user, approved wording)

## Risks / Trade-offs

- [Cells SQL changes shape and goldens churn] → collect every golden diff, show each to the user, re-bless only on sign-off. A diff that changes meaning is a defect, not a re-bless.
- [A home resolved under the provisional host differs from the one under the final host] → the row plan is recomputed after the full bind and must equal the first; a test pins it across host pairs differing in reachability, ambiguity and product-hop status.
- [The typing bind raises where the full bind would not] → it binds only dimensions and metrics (decision 14). Any remaining case is a defect to fix in the binder's frame reading, not to mask.
- [`_operand_cells` lacks what `_plan_cells` carries] → decision 18, with parity tests per input.
- [The spine cells builder is new at the bound level] → the existing spine suites (`tests/test_dev2218_spine_rows.py`, `tests/test_dev2015_time_spine.py`, `tests/test_dev2119_time_spine.py`) are the regression net; they must stay green unchanged.
- [Binding an inferred stage twice costs planning time] → accepted here; DEV-2525 removes the second bind.
- [`main` is red on the DEV-2523 test until this lands or DEV-2523 does] → if DEV-2523 lands first, merge `origin/main`; its `row_supply.py` edit conflicts only with a file this change deletes.
