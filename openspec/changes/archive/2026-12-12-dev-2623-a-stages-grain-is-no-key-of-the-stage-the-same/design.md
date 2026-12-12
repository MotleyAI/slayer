## Context

See proposal.md › Why. Population inference runs before any stage compiles (before prefix-strip and bundle
resolution), so it reads sibling stages statically. Today that static reading bypasses the one stage-to-dataset
builder (`slayer/ir/source_bundle.py::dataset_from_stage_schema`, introduced by DEV-1967):

- `query_engine._sibling_stage` reads a sibling as a `SiblingStage` (identity, columns, population, passes, grain);
- `extensions.stage_view` → `sibling_host` makes a stand-in with bare, key-less fields; the query's extensions apply;
- `inference._with_inherited` then grafts `inherited_edges(grain=…)` onto it and runs `absorb_inherited` (DEV-2476).

So the stand-in has grain-composed inherited edges but no grain key, and its extensions merge before, not after, the
inherited edges — the reverse of binding (`plan._known_datasets` builds via the builder, then
`apply_query_extensions` / `extend_datasets` merges extensions). Its grain rule
(`columns[:len(dimensions)]` iff distinct and no time dimensions) is a separate copy of the compiled rule
(`compile/stages._emit_stage_schema`: dimension and time-dimension positions). A stored query-backed dataset is read
by inference as stored: its grain key is persisted (verified), but no inherited edges (verified: root-less
`{pc.customer_id, customers.region}` reports no join path; `population: "pc"` runs over the one-to-one inherited edge).

Engine P5 ("a later stage reads a stage only as the dataset that schema defines", `[review]`) forbids both shapes.

**Principles applied:** engine P5 (the fix complies; the parity test enforces its agreement part); engine P3 (storage
consulted once — no pipeline reorder); system P10 (stand-in fields stay `OPAQUE`, as today); model-truth
(`engine.population` already imports `slayer.ir.source_bundle`; no model edit).

## Goals / Non-Goals

**Goals:**
- One construction of a stage-backed dataset for every reader: the builder, from a schema (compiled, or read
  statically by inference).
- One grain rule for the static and compiled readings.
- A parity law test pinning that inference's reading and binding's agree on keys and relationships.

**Non-Goals:**
- Reordering the pipeline so inference reads compiled schemas (rejected, decision 1).
- The name-only static scopes (`extensions.query_scopes`, used by storage, drift and memories): they never read keys
  or step edges, and keep `sibling_host`.
- Reader-side changes: every key reader already goes through `unique_key_sets` or the schema grain.

## Decisions

1. **How deep the structural fix goes.** Options: a shared key-stamping helper on the stand-in / one builder for
   every reading of a stage / interleave inference with compilation so it reads compiled schemas. **Taken: one
   builder, plus a parity law test.** The interleave conflicts with engine P3 (the bundle would resolve per stage) and
   reorders the pipeline; the stamping helper leaves two constructions. (user)
2. **Engine P5 edit.** Options: add a clause naming population inference's static reading / append the enforcement tag
   only. **Taken: tag only** — the existing text already states the rule; a clause on inference would mandate an
   implementation. Approved wording: "5. **Stages compose only through schemas**: every stage emits an explicit
   `StageSchema` (its columns, grain and inherited edges), and a later stage reads a stage only as the dataset that
   schema defines, bound like any other dataset. [review] [enforced: test:tests/test_law_stage_dataset_parity.py]"
   (user, approved wording)
3. **The static grain follows the compiled rule**: dimension and time-dimension positions of a distinct stage; `None`
   for a raw-row stage and for a set query (whose compiled schema has grain `None`, `plan.py` set stand-in). A plain
   sibling — no population, a failed or cyclic lend — still gets its grain from its dimensions (the compiled grain does
   not depend on the population), but no inherited edges. (default; codex)
4. **The stand-in keeps the columns its extension relationships name**, as `OPAQUE` fields with no pass-through, so no
   inherited edge is built on them (as today). (default; codex)
5. **The agreed outcome for a one-to-one stage edge is a tie refusal**, per the issue's Expected and Ossie's step rule.
   (default)
6. **Extension order follows binding**: build the stand-in by the builder (inherited edges absorbed against saved ones
   there), then merge the query's extensions with `extend_datasets`. Codex's proposed extra global `absorb_inherited`
   after the extensions is not taken: binding has none, and parity is the point. (codex, corrected)
7. **Stored query-backed datasets are in scope** (user, over a separate issue or leaving it): inference reads a stored
   query-backed dataset's final stage statically — following earlier stages of its `source_queries` as
   `_sibling_stage` follows producers — and builds its stand-in by the builder with `saved=` the stored dataset, the
   stored fields and their types kept (saved relationships then validate against the same fields the save did). Sibling
   stages pass `saved=None`: spliced stages do not exist when inference runs. (user; codex)
8. **The lender's behaviour is unchanged**, except that an inferred pin lends like an explicit population, as binding
   reads it: population lending, its failure fallback and cycle termination stay as they are; only what a lent or
   plain sibling is built into changes. (codex; CodeRabbit, user)
9. **Parity test scope** (`tests/test_law_stage_dataset_parity.py`): for a single-column grain, a composite grain, a
   grain with a time dimension, two time dimensions on one source (granularity suffix), an aliased dimension, a raw-row
   stage, a stage over a stage, a set query, a renamed pass-through key, and stored query-backed models (one stage and
   multi-stage), the dataset inference reads and the one binding reads agree on `unique_key_sets`, `constructed_keys`,
   `singleton`, and relationships after the query's extensions merge (target, columns, cardinality, name, inherited
   origin). Flatten collisions are excluded (refused when read). (codex)
10. **Rejected (codex): none.** All seven Codex plan findings were folded in (decisions 3, 4, 6, 7, 8, 9).

## Risks / Trade-offs

- [The static schema still derives a stage's facts apart from the compiled one] → the parity law test fails on any
  divergence in keys or relationships; names/types beyond those stay as today (`OPAQUE`).
- [Building stand-ins for every stored query-backed dataset on each inference] → the static reading is storage-free and
  cheap; only datasets in the inferred datasource's scope are read.
- [Existing tests pinning the one-way outcome] → the tests DEV-2463's merge widened keep their many-to-one grain; any
  other test that flips is raised for approval before it is aligned (pr-implement).
