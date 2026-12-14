## Context

See proposal.md — Why.

Filter disposition is decided per conjunct and per producer at one seam: `_cross_dataset_inherited_filters` →
`_conjunct_disposition` (`slayer/engine/compile/stages.py`), through `key_attributable_from_root` and
`key_closure`. A conjunct either inherits inline (re-rooted) or pushes as a correlated `EXISTS` semi-join. The seam
never reads the summary.

**Structural cause.** Two classifiers of one thing. The summary is a population-relative boolean per mask with its
own fragment scan; the seam is target-relative and works on the dependency closure. They would have to agree by
hand.

**Principles that apply.**

- `python.engine` principle 10, *Dependencies are closures*: every predicate classifying a reference's
  dependencies, filter disposition included, consumes the dependency closure.
- `python.ir` principle 1, *Representation only*: the plan carries a field no consumer reads.

**Probe 1 — the seam against the summary** (fixture of `tests/test_dev1745_reachability.py`, target
`("customers",)`):

| Conjunct key | Summary `has_host_local_ref` | Seam |
|---|---|---|
| `customers.balance` (`FieldKey`) | False | inline |
| `host_derived_crossing` (`customers.balance * 2`) | False | semi-join `orders → customers` |
| `multi_dataset`, `deep_pop` | False | semi-join `orders → customers → regions` |
| `host_derived_local` (`amount * 2`) | True | semi-join `orders` |
| `host_derived_mixed` (`amount * customers.balance`) | True | semi-join `orders → customers` |

The three shapes of `tests/test_dev1832_column_filter.py::TestHostLocalFilterReachability` (host field `probe`,
fixture `dev1832_datasets`) all push as one semi-join through `orders → customers` at the seam.

The summary is the wrong input even for the one shape where it knows more (a host-declared field reading only the
target side): "not host-local" does not mean "attributable from this producer's root" — `multi_dataset` is not
inlinable into a `warehouses`-rooted producer.

**Probe 2 — the loop made inert** (`stages.key_has_host_local_ref` patched to a constant `False` in every test
process): every golden-SQL suite plus the interning, routing, closure and error suites pass, 4715 tests, no golden
differs.

**Probe 3 — plan-time errors.** Six bad-definition shapes under a filter (two cycles, unknown dataset, unknown
field across a join, unparseable SQL, a field `filter` on an unknown dataset), each planned with a plain query and
with a cross-dataset aggregate, loop live and inert: all twelve outcomes are identical. The loop is never what
raises.

## Goals / Non-Goals

**Goals:**

- One classifier of filter disposition.
- No per-plan fragment expansion whose result nobody reads.
- The old 1.x import path still fails with a located error.

**Non-Goals:**

- Inlining a filter on a host-declared derived field that reads only the producer's side. Filed as DEV-2659; the
  fix belongs in `key_attributable_from_root`.
- Any change to emitted SQL, results or errors.
- A stub at the 2.x path `slayer.engine.population.filter_reachability`.

## Decisions

1. **Remove the summary rather than give it a consumer.** Options: remove / wire the boolean into the seam so a
   conjunct with no host-local reference inlines. Taken: remove — the seam already decides, the boolean is not
   target-relative, and wiring it in leaves two rules for one decision. `(user)`
2. **The 1.x stub is re-pointed to `slayer.engine.reference_closure`.** Options: re-point / delete the stub, its
   upgrade-guide row and its test pins, with an exception clause in `compatibility/removal-tripwire`. Taken:
   re-point — the located `ImportError` that works today stays and the spec holds unchanged. `(user)`
3. **Tests: summary cases 1 and 3 move to the seam; the control and the nested-plan invariant are deleted.**
   Options: delete all four summary tests / move the two safety cases. Taken: move two. Case 1 (value crosses into
   the target, the field's `filter` reads a host field) and case 3 (no expression, `filter` crosses into the
   target) become `TestProducerInheritanceRouting` tests asserting nothing inherits inline and one semi-join pushes
   through `orders`. The control would pin today's merely conservative semi-join (DEV-2659 changes it); the
   invariant has no stored summary left to hold over. The two new tests pass before the implementation: they
   relocate coverage. `(user)`
4. **The missed inline optimisation is filed as DEV-2659**, with its own worktree; nothing here implements it.
   `(user)`
5. **The 2.x module path is deleted with no stub.** It is an internal engine module, not an integrator-kept name,
   and `raise_moved` describes only 2.0 moves. `(default)`
6. **`_expand_derived_refs_any_dialect` is deleted** as dead code. `core.scope.host_dataset_name` stays:
   `source_relation = host_dataset_name(scope)` still feeds `PlannedQuery.source_relation` and the stage schema.
   `(default)`
7. **`skip_specs: true`.** No specified behaviour changes. `(default)`
8. **Codex: "removing the field changes producer identity, so CTE sharing and emitted SQL may change."**
   `regroup_producer_identity` fingerprints every `PlannedQuery` field. Rejected: the summary is a pure function of
   fields the fingerprint already covers (each mask's slot key, `source_relation`, `render_source_dataset`), and
   probe 2 shows no golden differs. `rejected (codex)`
9. **Codex: "the deleted loop can raise definition errors at plan time; add tests proving they still come from the
   seam."** Rejected: probe 3 shows identical outcomes with the loop inert, and four of the six shapes plan today
   (they fail later, at render), so pinning them would freeze a weakness. `rejected (codex)`

## Risks / Trade-offs

- [A producer pair that differed only in its summary now shares a CTE] → not constructible (decision 8); the golden
  suites are in the implementation stage's test scope and any golden change is a stop, not a re-bless.
- ["moved to `slayer.engine.reference_closure`" overstates it for the three removed functions] → accepted with
  decision 2; they have no replacement to name.
