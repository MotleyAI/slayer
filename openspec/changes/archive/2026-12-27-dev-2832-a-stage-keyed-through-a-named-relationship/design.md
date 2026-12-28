## Context

See proposal.md — Why. The pieces involved:

- `slayer/engine/stage_edges.py` derives a stage's inherited edges (`inherited_edges`, `_inherit`), each as an
  `InheritedEdge` (`slayer/core/scope.py`) carrying its `RelationshipOrigin` (`slayer/core/models.py`: the source
  relationship's `name` and whether it is read `forward`). `_inherit` sets `name=edge.name`, and
  `_stage_condition` qualifies the condition's target side by `edge.name or edge.to`.
- `slayer/ir/source_bundle.py` turns them into `DatasetRelationship`s of the stage's dataset
  (`as_relationship().as_inherited(origin)`) and then lets declared edges absorb them (`absorb_inherited`).
- `slayer/core/relationship_walker.py` matches a hop token against edge names first, in either direction
  (`_spellings`, `matching_edges`), and spells a resolved hop by its name (`canonical_token`), which later walks
  re-resolve (`follow`). Two edges of one dataset under one name make every hop from it ambiguous, the dataset-name
  spellings included, because the canonical token re-resolves to both.
- The base branch (PR #857) already handles hops **into** a stage over an edge it inherits, in the walker
  (`own = edge.inherited and edge.declaring_dataset == edge.to`). That stays as it is.

Probed on the shop of `tests/_dev2219_fixtures.py` before planning (all fail on the base branch at `41ba65667`):
the issue's scenario with the relationship named `customers` and `buyer`; `orders -owner-> customers` with
`regions -owner-> calendar` and a stage over `orders` with dimensions `orders.customer_id`,
`orders.owner.regions.id`. A stage over `customers` reading `sum(c.buyer.amount)` works today and must keep working.
A stored dataset cannot hold two incident edges under one name: save refuses it
(`models/join-traversal` › Edge names are validated at save time).

Principles that bind this change: semantics §4 Principle 1 (a resolved path is canonical: edge name, else target —
unchanged, and sound again for stages); engine Principle 5 (stages compose only through schemas — the names are
decided in the stage's schema); system §3 Principle 17 and `queries/multi-stage` › Stage names are query-local (a
refusal spells a stage as the query does); system §3 Principle 16 (a name's role is data — the lost name travels on
the edge, never read from a spelling); core Principle 7 (`core` imports no other node). No arc42 or model edit.

## Goals / Non-Goals

**Goals:**

- A stage's inherited edges satisfy what the walker assumes: one name, one edge.
- The walker keeps its spelling rules: no change to `_spellings`, `canonical_token`, `reverse_token`.

**Non-Goals:**

- Parallel inherited edges into a stage (`c.billing.total` with `invoices` relating to `customers` twice): DEV-2847.
- A hop into a stored query-backed dataset (`orders.pc.revenue`): DEV-2848.
- Stored datasets: save already keeps their edge names unique.

## Decisions

1. **The rule lives where the stage's edges are derived, not in the walker.** Weighed: (A′) walker precedence — an
   edge inherited against its declared direction spelled by its target first, its name last; it keeps "SHALL keep the
   source edge's name" but makes a hop's canonical spelling depend on the edge's siblings, which `canonical_token`
   (one edge in, one token out) cannot express. (B′) un-name the clashing copies at inheritance; it amends that
   sentence and keeps the canonical spelling a function of the edge. Taken: B′. `(user)`
2. **Stored datasets are not in scope.** An early probe built two datasets sharing an incident edge name without
   saving them; save refuses that pair, so there is nothing to fix there. `(default)`
3. **Which edge keeps a shared name: the only one inherited in its declared direction, else none.** Picking by
   position would choose silently between two different relationships. `(default)`
4. **A lost name is refused as ambiguous, naming the edges that carried it**, not as an unknown hop. `(user)`
5. **Each stage judges from the source relationships' names and directions** (`RelationshipOrigin.name`,
   `.forward`), so a chain of stages names its edges as one stage would. `(default)`
6. **Judged before declared edges absorb.** Where a declared edge named `buyer` on other keys drops the forward
   inherited `buyer`, the reverse copy, now unnamed, is no longer dropped with it and stays reachable by `orders`.
   `(default)`
7. **The error's spelling is fixed at all five raise sites** (`relationship_walker.py` ×2, `engine/bind_inputs.py`,
   `engine/population/home_reading.py`, `engine/field_dependency.py`), not only the one the issue hit. `(default)`
8. **Parallel inherited edges into a stage: own issue, DEV-2847.** `(user)`
9. **A hop into a stored query-backed dataset: own issue, DEV-2848.** `(user)`
10. **Base: `egor/dev-2723-datasets-composed-from-several-sources` (PR #857), merged at `41ba65667`.** `(user)`
11. **The lost name travels on the oriented edge, and is looked up last.** `OrientedRelationship` has no origin
    today, so `resolve_hop` could not tell a lost name from an unknown hop. The stage's relationship carries the lost
    name, `_orient` copies it, and `resolve_hop` consults it only after edge names, dataset names, aliases and
    unrelated hops found nothing, so a declared edge or a dataset of that name keeps resolving. `(codex)`
12. **A conditioned edge's stage copy is written with the name it keeps.** `_stage_condition` qualifies the target
    side by the edge's name, and `sql/conditioned_joins.py` and `engine/statement_reads.py` read it back by the same
    rule; the condition is therefore respelled after the names are decided. `(codex)`
13. **`AmbiguousRelationshipPathError.source_dataset` / `.target_dataset` stay dataset identities.** Callers and
    tests read them (`tests/test_dev2074_save_ambiguity.py`); the spellings are separate constructor arguments used
    only for the message, the "declared on" lines included. `(codex)`
14. **`queries/extensions` is amended too**: its "carrying that relationship's name" becomes "named as
    `queries/multi-stage` defines", with a scenario for an extension-declared named relationship inherited in both
    directions. `(codex)`
15. **Tests cover the paths the rename touches**: the hop from the population into the stage over the un-named
    copy, a declared edge taking the lost name, a chain of three stages, and the error's text and identities.
    `(codex)`

## Risks / Trade-offs

- [The MODIFIED block of `queries/multi-stage` carries PR #857's sentence and scenario, which are not on `main`
  yet] → merge the base branch before each push; if `openspec validate --strict` then reports drift in that block,
  stop and ask before touching the delta.
- [An un-named copy becomes one of an unnamed parallel pair, e.g. one named relationship inherited twice on two key
  mappings] → it was unaddressable before (the name was ambiguous) and stays so; the refusal still names the pair.
- [Decision 6 keeps an edge that was dropped before] → pinned by the scenario "A declared edge taking the name leaves
  the unnamed copy reachable".
