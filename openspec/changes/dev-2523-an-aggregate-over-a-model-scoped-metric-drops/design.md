## Context

See proposal.md — Why. Traced on `main` at `85c69d1fd`, DuckDB, `tests/_dev2243_fixtures.py` `SALES` (Appendix B.1 data).

- `query_engine.py` expands model-scoped names (`expand_model_scoped`) before population inference, so row supply sees `max(AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id))`. `AGG(orders.total_revenue)` parses as `DottedRef(('orders', 'total_revenue'), evaluated=True)`.
- `slayer/engine/population/row_supply.py` has three walkers. `_top_aggregates` and `_witnessed` expand a saved-metric reference through `_saved_metric` before classifying it. `_leaf_paths`, which reads an aggregation's source, does not: every `DottedRef` there becomes a row-level leaf path. `_homes` then sees a leaf, takes the first-order branch, and homes the outer `max` on `orders` alone. The formula form has no leaf, so it is second-order, with homes `[orders, customers]` (DEV-2511, decision 13).
- The emitted SQL confirms this. The reference form's outer `_base` reads `FROM orders LEFT JOIN customers`, while the formula form's unions both datasets' keys. The inner carrier (`stages.py`, bound level) is right in both forms.
- On `7389a1883` (DEV-2420 merged, DEV-2511 not yet), both forms dropped NORTH, because a second-order aggregation took its first constituent's home. The test passed by coincidence.

Probes on `main`, each giving different rows and `row_sources` for the name form and its formula:
- `max(orders.total_revenue + count(distinct customers.customer_id))` by `customers.region` drops NORTH; so does the `AGG(...)` spelling.
- On the spine seed of `tests/test_dev2218_spine_rows.py`, with `orders.rev = sum(amount)` added, `sum(coalesce(orders.rev, 0) + coalesce(sum(returns.amount), 0))` over February to March returns region N only, with `row_sources` `['orders']`. The formula form returns N and S, with `['orders', 'returns']`.

Probe of the fix (temporary, reverted): `_leaf_paths` resolves through `_saved_metric`, returns each constituent with its own owner and reference chain, and `_homes` / `_constituent_grain` read each constituent's owner. Every probe above then returns the formula's rows. 5,087 tests pass, across `tests/golden`, the law suites and the `test_dev2015*`, `test_dev2218*`, `test_dev2419*`, `test_dev2429*`, `test_dev1866*`, `test_dev1871*`, `test_dev1847*`, `test_dev1842*`, `test_dev2277*`, `test_dev2243*` and re-aggregation files. No golden SQL changes.

Principles that apply:
- semantics Axioms 2.3 (a constituent is opaque and typed), 2.4 (a source with no row-level leaf is second-order), 2.7 (spelling-invariance), 9 (no position decides what a reference is before resolving it), 12.3, 12.4 and 15; Law 4;
- engine P2 (the parser resolves no saved measure; resolution stays in the population package);
- system P8 (Mode B is parsed only by `core.syntax`).

No arc42 principle is contradicted. The spec delta stays under the cross-cutting `queries` spec group (`architecture/index.yaml`).

## Goals / Non-Goals

**Goals:**
- No walker in `row_supply.py` classifies a reference before resolving it.
- Name and formula forms give the same rows and `row_sources` in a root-less query, on the plain and the spine path.

**Non-Goals:**
- Deriving row supply from bound values instead of re-reading the query's text (DEV-2524).
- Operands with no full-grain constituent, and windowed or shifted operands on the spine (DEV-2517).
- Any change to `stages.py`, the spine witness text or the first-order home rule; the binder changes only as decision 13 states.

## Decisions

Decisions log: `(user)` the user's call, `(default)` an obvious default, `(codex)` a Codex plan-review finding folded in, `rejected (codex)` one rejected.

1. **One resolving walk in `row_supply.py`.** A single helper walks a parsed tree and yields each aggregation that is not inside another, together with the dataset it is read on and its reference chain, plus each row-level leaf path. It first resolves every reference that names a saved metric to its formula, read on its declaring dataset: `d.m`, `AGG(d.m)`, `path.m`, and a bare name inside a stored formula. `_top_aggregates` and `_leaf_paths` both use it. `_witnessed` keeps its own walk, which tracks `time_shift` tails, and resolves through the same `_saved_metric`; its aggregations reach `_leaf_paths` through `_operands`. This removes the bug class inside `row_supply.py`, not one instance. (default)
2. **Traversal contract.** The walk follows `walk_parsed_refs` unchanged. A nested aggregation is yielded whole and never entered. A transform exposes only what `walk_parsed_refs` exposes. Only references at the current level are resolved, and a resolved formula is walked by the same contract. So a saved reference at the current level expands, while the interior of a nested aggregate stays opaque (Axiom 2.3). (codex)
3. **Each constituent is read on its own dataset.** `_leaf_paths` returns each nested aggregation with its owner and chain. `_home`, `_homes`, `_constituent_grain` and `_operands` use that owner, for `partition_by=` references too, instead of the enclosing aggregation's owner. A nested model wraps owner, chain and aggregation (Pydantic, no dataclass). (default)
4. **The cycle chain is per reference path.** The chain grows only while descending into a metric, so a metric referenced twice in sibling branches is no cycle. A metric already on its own path is not expanded again, so row supply always terminates, and the binder raises `MetricCycleError` naming the chain. (default)
5. **The bound-value refactor is its own issue.** Deriving row supply from bound values removes the duplication between `row_supply.py` and the binder. It is DEV-2524, with its own worktree, and this change does not start it. (user)
6. **The spine path is in scope.** `_spine_witnesses` reaches `_leaf_paths` through `_operands`, the probe shows the same bug there, and one scenario pins it. (default)
7. **Spec delta.** MODIFIED `queries/saved-measures` › "Position parity and resolution order". The normative text is unchanged, already requiring the formula's rows, and two scenarios are added: a root-less query and a spine query. Every published scenario is kept verbatim. (default)
8. **Tests.** On SQLite and DuckDB, each failing before the fix unless noted:
   - `test_a_model_scoped_metric_as_an_order_key_and_inside_an_aggregation_source` passes unchanged.
   - In `tests/test_dev2420_metric_name_parity.py`, all root-less:
     - `d.m` and `AGG(d.m)` beside another dataset's aggregate, in both operand orders, comparing rows and `row_sources`;
     - `max(revenue_per_customer)` comparing `row_sources`;
     - a saved metric whose formula reads another saved metric, inside such a source;
     - a template "aggregation source beside another dataset's aggregate" for every `CROSS_KINDS` and `MODEL_KINDS` kind, added in `tests/_dev2420_fixtures.py`;
     - `max(d.m + d.m + <other dataset's aggregate>)` against its written-out formula (codex);
     - a metric reached through a relationship path (`path.m`, the cross fixture's `orders.customers.aov`) beside another dataset's aggregate, in both operand orders, comparing rows and `row_sources` (codex);
     - a cycle through an aggregation source, spelled `orders.cyc_a` and `AGG(orders.cyc_a)`, raising `MetricCycleError` naming `cyc_a` and `cyc_b`. This is a guard and passes before and after. (codex)
   - In `tests/test_dev2218_spine_rows.py`, the spine scenario over February to March and March to June, in both operand orders, comparing rows and `row_sources`.

   (default)
9. **No docs, no arc42 edit.** The docs already state parity. `tests/test_dev2420_metric_name_parity.py` is tagged under Axiom 9 and Law 4, and `tests/test_dev2218_spine_rows.py` under Axiom 15. (default)
10. **DEV-2517 is out of scope.** Its cause, rows for operands with no full-grain constituent and the spine witness of an inner window or shift, is different. (default)
11. **Rejected (codex):** resolving dataset custom aggregations as saved metrics. A custom aggregation is an aggregation function, not a value a reference denotes; `_is_saved_metric_ref` lists it only to drop it from determination items.
12. **Rejected (codex):** precedence tests for a field and a metric sharing a name, and for a query alias inside an aggregation source. Fields and metrics share one namespace per dataset (`_validate_field_metric_disjoint`), so they cannot collide. A bare query name has no dataset, so `_saved_metric` never resolves it, before or after this change.
13. **A routed path back to the host binds the host's metric.** `orders.customers.aov` read under host `customers` names `customers`' own metric `aov`. The binder binds it on its declaring dataset, as it does the field `orders.customers.spend`, instead of refusing it as a circular path. (user)

## Risks / Trade-offs

- [Resolving more references could change rows of a query that is already right] → For a single-dataset metric the resolved home equals the old leaf home. The probe ran 5,087 tests green with no golden SQL change.
- [A `partition_by=` in a resolved formula, owner-prefixed, may not equal a routed query dimension's spelling] → The same holds for top-level saved metrics today (`_top_aggregates`). The routed-path test pins the case this change touches.
- [`row_supply.py` still restates the binder over text] → DEV-2524.
