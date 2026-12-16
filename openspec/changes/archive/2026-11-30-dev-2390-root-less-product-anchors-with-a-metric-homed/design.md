## Context

See proposal.md for motivation. The current state, as probed on this branch (refusal disabled):

- `plan.py` `_StagePlanner._attempt` types an inferred stage first (`_row_plan` → `elaborate.typing_bind` under the
  provisional host), then plans it under the host its row plan picks, and raises `RuntimeError("an inferred
  stage's row plan moved with its host")` when the two row plans differ.
- The typing pass receives the scope `_universe` built. On the single-stage path `_framed` returns
  `DatasetScope(population=stamped)` whenever the host is stamped with unrelated datasets, dropping `anchored=True`.
  `binding._resolve_dotted` then takes the dataset-local relationship walk: `tickets.priority` binds as
  `FieldKey(path=('tickets',), anchor=None)`, read through the population's product hop. The planning pass gets no
  scope, so `elaborate_query` uses `resolve_scope(bundle)` (anchored) and binds `anchor=('tickets',)`. One reference
  becomes two keys.
- With the unanchored key `SupplyTyping.reads` finds `customers` reading `tickets.priority`
  (`home_reading._read_leaf`, anchor = home), so `customers.customer_count` is full-grain, the row plan is the home's
  own cells (`supplied=False, product=False`), and `elaborate._check_product_hops` refuses the product dimension as a
  row-level read. On the spine the two passes disagree and the `RuntimeError` fires. `row_supply.refuse_product_split`
  was added in front of both.
- With the scope kept anchored, the producer already computes a host-group metric at the dimensions its home reaches
  (`customers.customer_count` + `tickets.ticket_count` grouped by `region` alone). Two producer paths still differ
  from the other-group path: the spine bucket a host-group home reaches through its fanning axis is dropped (region
  totals in every month), and an other-group filter beside a host-group home fails in
  `generator._render_association_producer_body` (`UnknownReferenceError`).
- Under `to_many_handling: broadcast` and `error`, every product-anchor query with a metric fails with
  `PopulationInferenceError`; dimension-only product queries answer.
- The `unrelated_dataset` warning names the planned host as the population, so it depends on which group is listed
  first.

Principles that apply: semantics Principle 1 (keys carry the anchor, never the population), Axioms 2.9, 3.1, 8, 10,
12.2–12.4, 14, 15, Laws 3, 7 and the new Law 11; engine P3 (binding is a pure function of parsed, scope, bundle), P9
(the checker raises every algebra type error), P10 (dependency closures); system P4 (SQL as AST). The specs touched
are `queries/population` and `queries/unrelated-datasets`, both cross-cutting under `queries` in
`architecture/index.yaml`; no new capability.

## Goals / Non-Goals

**Goals:**

- A query's binding scope is a function of its bundle, computed in one place.
- One rule decides the dimensions a home reaches, read by the row supply and by producer synthesis alike, whichever
  group hosts the stage.
- Product anchors answer in every `to_many_handling` mode and warn independently of group order.

**Non-Goals:**

- Lifting anchored mode's refusal of an unrelated dimension (decision 1).
- A host independent of the metrics (DEV-2525); the host stays the anchor's first group, and every result is made
  independent of that choice instead.
- Strict `conformance: ossie-l3`, which keeps `E_PARTIAL_DIMENSION_REACHABILITY` at its own front gate.

## Decisions

1. **Anchored mode keeps its refusal** of a dimension of an unrelated dataset. Weighed: keep vs lift to a population
   `P × D`. Kept: Axiom 3.1 ("× never multiplies a population") and 12.1 (a named population's rows are its own);
   the inferred form already answers. (user)
2. **Law 11, product factorisation**, is added to `architecture/semantics.arc42.md` §3, enforced by
   `tests/test_law_product_factorisation.py`. Weighed: a law vs parity tests only; the law guards the whole class
   across measure shapes. (user) Wording, verbatim: "11. **Product factorisation**: an inferred query whose dimension
   anchor is a product, measuring one measure whose aggregates are all homed in one group, returns the rows of the
   same query without the other groups' dimensions, each paired with every cell of the other groups' anchors and
   carrying its value there (Axioms 3.1, 12.3). [enforced: test:tests/test_law_product_factorisation.py]"
   (user, approved wording)
3. **The query scope is derived from the bundle, never threaded beside it.** `plan_query`, `elaborate_query` and
   `typing_bind` drop their `scope` parameter and call `resolve_scope(bundle)`; `plan.py` `_universe`, `_framed`,
   `_stage_scope_and_bundle(_unframed)` and `extensions.apply_query_extensions` return a bundle only;
   `_extended_scope` goes. Weighed: setting `anchored=True` in `_framed` (fixes the instance, leaves two inputs that
   must agree by hand at every constructor) vs one derivation (the mismatch class is unrepresentable). In every
   production path the threaded scope already equals `DatasetScope(population=bundle.population, anchored=True)`;
   any path where it does not is a finding to raise, not to preserve. (default, structural)
4. **`refuse_product_split` and `_connected` are removed**, and the refusal's test becomes the acceptance cases, per
   the issue. `_connected`'s only caller is the refusal. (user, issue brief; codex for `_connected`)
5. **One reachable-keys rule for homes.** The dimensions a home reaches — determined or associated over join paths,
   the spine bucket through its own axis (Axiom 15) — are decided once and read by the row supply's classification
   and by producer synthesis; a host-group home and an other-group home take the same path, so the spine bucket and
   the other-group filter (an uncorrelated existence test) behave alike in both. If implementation finds two
   predicates, they are unified, not patched in parallel. The spine and filter defects are in scope: they are the
   same feature, first reached once the refusal goes, and the spec already defines both. (default, structural)
6. **Product anchors resolve per mode.** Under `broadcast` and `error` the product anchor is inferred as under
   `associate`, and each metric resolves the other groups' dimensions as any unattributable aggregate does (spec:
   `queries/unrelated-datasets` › Product-anchor metrics resolve the other groups' dimensions per mode), replacing
   the `PopulationInferenceError` that main returns for both groups' metrics. Weighed: in scope vs a separate issue
   (none exists; the closest, DEV-2525, is about host choice). (user, from codex)
7. **Product-anchor warnings are one `unrelated_dataset` entry per metric home**, naming the home, the population the
   query reports and the metrics homed there, independent of group order. Weighed: per-home entries (keeps today's
   signal, mirrors the dimensionless rule) vs no `unrelated_dataset` entry in product anchors (drops a warning main
   emits). (default; the user deferred the call)
8. **The "row plan moved with its host" check stays** as the backstop for decision 3's invariant. (default)
9. **Compiled-SQL assertions** pin `queries/unrelated-datasets` › Product hops never multiply rows or work for the
   new shapes: an unrelated table occurs only in its own producers, in the anchor's product and in uncorrelated
   `EXISTS` tests. (codex)
10. **Mixed-side filters stay refused** with the typed split-conjunct error beside a host-group metric
    (`tickets.priority = customers.region`, an `OR` across groups, a derived field reading both sides); regression
    cases only. (codex)
11. **The spec delta adds requirements instead of rewriting the row-supply requirement**, so its recursive wording
    for combinations, transforms, saved and second-order metrics is not narrowed. (codex)
12. **Rejected (codex): "Law 11 collides with Axiom 11."** Laws are numbered separately in §3; Law 11 follows Law 10.
13. **Test alignment, approved:** `tests/test_dev2218_spine_rows.py`
    `test_a_saved_spine_pin_refuses_a_product_split_as_direct_execution_does` becomes
    `test_a_saved_spine_pin_answers_a_product_split_as_direct_execution_does` (both forms answer, the saved pin's
    rows equal direct execution's, the straight-to-storage workaround goes); `tests/_dev1871_raise_ledger.py` drops
    the `refuse_product_split` row. `tests/test_source_bundle_builder.py` follows `apply_query_extensions`' new
    return value mechanically. (user)
14. **The issue's agent note on `_oriented_hop_chain`** no longer reproduces: once the row plan is right the producer
    path does not reach it. DEV-2388 is merged, so its merge order is moot. (default)

## Risks / Trade-offs

- [Dropping `scope` from `plan_query`/`elaborate_query` changes signatures tests may call] → no test passes `scope`
  today (checked); `apply_query_extensions` callers in tests are updated mechanically.
- [Population inference under non-associating modes is a path not yet traced] → the mode scenarios are written first
  (pr-tests) and must fail before the change; dimension-only product queries already answer in error mode, so the
  failure is in the metric-bearing branch.
- [Unifying the reachable-keys rule could move a non-product query's producer grain] → the existing second-order,
  spine and association suites are in the local test scope; any golden SQL change must be shown equivalent.
