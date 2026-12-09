## Context

See proposal.md for the motivation. `infer_rows` (`slayer/engine/population/inference.py`) has two readers of "what
anchors a stage":

- the dimension anchor, computed from the determination items (dimensions, time dimensions, a computed dimension's
  row-valued and `partition_by` references);
- sibling detection, run twice: once over the dimensions' first segments, once over the datasource-scoping set
  (dimensions, field filters, metrics, aggregate sources inside filters).

The second sweep answers a question about rows with a set built for datasource scoping. That is the structural cause:
Axioms 12.2, 12.4 and 14 give filters and metrics no say in the rows, and an order key, which the sweep never read, is
accepted today.

Probes on `main` at `709e492b5`, with the second sweep disabled by monkeypatch (no source edit), on the demo and on
the row-supply seed (SQLite and DuckDB):

- every scenario of the spec delta returns the values written there, except the two below;
- a stage with no dimensions whose first-written metric reads the sibling fails with `Dataset '<sibling>' not found`
  from `bundle_builder._resolve_source_spec`: `provisional_host` returns the sibling's user spelling, `_inferred_rows`
  writes it as the stage's inferred `population`, and an inferred population is resolved among stored datasets only
  (stage identities are minted). `[orders.total_revenue, max(isl.code)]` runs; `[max(isl.code), …]` does not;
- with several datasources and no datasource argument, a stage naming only siblings has no anchor to scope by and
  fails with `no_datasource` (read from the code, `infer_rows` after `anchors = read - siblings`; not executed).

## Goals / Non-Goals

**Goals:**

- One reader decides both the dimension anchor and the sibling refusal: the determination items.
- A sibling stage behaves as a stored dataset does in every position but a dimension.
- The result of a no-dimension stage does not depend on which dataset happens to host its plan.

**Non-Goals:**

- Inferring a sibling stage as the population from a dimension anchored at it. It stays refused
  (`TestInferredPopulationIsNeverAStage` keeps its dimension cases).
- The part 5 notebook's workaround of naming the population (DEV-2610; that notebook is not on this branch).
- A metric's `partition_by` reading an unrelated sibling: it is refused at binding as an unrelated row-level read
  (`UnrelatedDatasetError`), as for a stored dataset; unchanged.
- The memory resolver's `_inferred_host`: it roots a single query, which has no siblings.

## Decisions

1. **An unrelated sibling's metric supplies every cell of the dimension anchor.** On the demo,
   `[count(orders.*), max(island.cost)]` by `stores.name` returns all six stores, not the five the issue's table
   lists. Weighed: five rows (the rows `count(orders.*)` supplies). Taken: six, because Axiom 12.3 and the pinned
   scenario "An unrelated metric supplies the anchor's cells" give that for a stored dataset, and five would remove a
   row guaranteed today or make stages a special case. `(default)`
2. **Sibling detection reads the determination items only; the reference sweep is deleted.** Weighed: narrowing the
   sweep (dropping filters and metrics from its set). Taken: deletion, so no second set exists that could drift from
   the anchor's. The refusal's detail names the offending dimension as written and the sibling. `(default)`
3. **The no-dimension failure is fixed in this change.** It is the issue table's "metrics, no dimensions" row once the
   metric order is swapped. `(default)`
4. **A stage named like a stored dataset is read as the stage** in a filter or metric, as under a named population
   (`queries/references`, `queries/multi-stage`: a first segment naming a sibling reads the sibling). `(default)`
5. **The remaining refusal keeps the reason `sibling_stage`** and its summary; only its detail changes. `(default)`
6. **No arc42 or model edit.** Axioms 12.2, 12.4 and 14 already state the behaviour. `(default)`
7. **Two existing tests are aligned** `(user)`:
   - `tests/test_dev1866_fail_closed.py::test_measure_referencing_sibling_fails_closed` — dimensions
     `customers.region`, metric `sum(s1.total)`: inference returns the anchor `customers`, no error;
   - `tests/test_dev1966_stage_scope.py::TestInferredPopulationIsNeverAStage::test_rootless_stage_by_filter` — no
     population-inference error; the references read the stage `customers`, which has neither field, so the query is
     refused as an unknown reference of that stage.
8. **The host of a no-dimension stage is the first stored dataset it names; when it names none, the sibling it names
   first, hosted as that stage.** Weighed: always the first name written (today's rule, made to resolve a sibling);
   a fixed host unrelated to the stage. Taken: stored dataset first, so a stage is a host only when nothing else can
   be, and "an inferred population never resolves to a stage" keeps holding for every stage with a dimension anchor.
   A sibling host is carried by its stage identity, never written as a name a stored dataset could answer to, and
   never pinned at save (a unit stage has no pin). Every caller of `provisional_host` in `query_engine.py` follows it:
   `_inferred_rows` (direct run) and `_stored_stage_rows` (a stored stage run again). `(codex)`
9. **A sibling reference scopes the datasource by the datasets that sibling reads** (its population and its own
   references, through further siblings). Weighed: failing closed and asking for a datasource argument. Taken:
   scoping through the sibling, uniformly for every stage, because a query list runs in one datasource and the
   sibling's datasets already fix it; the engine already scopes a spine list this way (`_spine_list_datasource`).
   `(codex)`
10. **Determination items anchored at a sibling stay refused in every form**: a dimension, a time dimension, and a
    computed dimension's `partition_by` key. An aggregate's source inside a computed dimension is not a determination
    item and is accepted. `(codex)`
11. **A saved list is covered explicitly**: saving and rerunning a list whose stage reads only a sibling returns the
    direct run's rows. `(codex)`
12. **Rejected** `rejected (codex)`: updating `slayer/memories/resolver.py::_inferred_host` for a sibling host. It
    infers for one query with no sibling stages, so it cannot receive one.

## Risks / Trade-offs

- [The host of a unit stage leaks into a warning's wording (`… no relationship path reaches from '<host>'`)] → the
  spec pins rows, values, `row_sources` and warning kinds, not the host named in the text; tests assert those.
- [Scoping through siblings changes which datasource an ambiguous list resolves to] → it can only narrow: a list whose
  stages disagree could not execute before either. The existing datasource-scoping tests stay as they are.
- [A sibling-hosted unit stage is a new path through the bundle builder] → covered on SQLite and DuckDB in three
  metric orders, directly and through a saved dataset.
