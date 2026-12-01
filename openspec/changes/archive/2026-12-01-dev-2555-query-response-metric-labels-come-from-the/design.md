## Context

See proposal.md — Why. Today a result column's display metadata is resolved twice and differently: `response_meta`
re-derives a metric's label from its key at response time (falling back to the aggregated field's label whatever the
aggregation), while the stage schema (`_stage_field`) reads `ValueSlot.label`; `key_metadata` gives every field
aggregate the field's description. Neither path reads the saved metric's label or description, and a query metric
entry's `description` reaches nothing. All of it is held on the `ValueSlot`, which interns per value (engine
principle 4), so columns sharing a value share it, first writer winning. A declared datatype coerces the value (the
projection casts it) yet is stored as slot metadata (`type_is_explicit` / `cast_type`), so two coercions of one value
intern into one slot and are cast once to the first type.

Applicable principles: engine 1 (typed pipeline, no re-derivation downstream of bind), engine 4 (interning is the
dedup mechanism; public names a namespace separate from values), engine 9 (user-facing type errors raise in the
checker as `QueryTypeError`s), system 10 (one typing: a value's type is derived from its key). No arc42
contradiction; no harness edit. New behaviour is specified in the new capability `queries/column-metadata`, under the
cross-cutting `queries` spec group (no `index.yaml` change).

## Goals / Non-Goals

**Goals:**
- One resolution of each result column's label and description, at bind, read by the response and by stage schemas.
- Per-column metadata independent of value sharing.
- Coercing declared datatypes represented in the value's key, so interning separates them and they are cast once.

**Non-Goals:**
- Number formats (stay per value, derived as today).
- Model-scoped metrics (they declare no `label`).
- Label or description inheritance from a metric or expression source (the issue scopes inheritance to fields).
- A `description` on query dimension entries (none exists; dimensions take the field's).

## Decisions

1. **Dimensions keep per-column labels too.** Options: metrics only (the issue's wording) / all columns. Taken: all
   columns — one rule, no second path left with the bug. (user)
2. **Descriptions follow the label chain**, and the query metric entry's `description` is honoured. Options: labels
   only / labels and descriptions. Taken: both — one per-column record holds both. (user)
3. **A coercing declared datatype makes a distinct value.** Options: per-column types on a shared slot / refuse
   differing types / bind the coercion into the value. Taken: bind the coercion into the value as a `CastKey` (the
   node a hand-written `CAST` binds to), interned on its own; a non-coercing declared type keeps sharing the slot.
   Per-column types give one value several types (system 10); refusal rejects a valid query whose columns are
   different values. (user: "C obviously", after the user pointed out that `datatype` means coercion)
4. **A repeated saved-metric reference dedupes like an identical formula**, compared on resolved metadata (label,
   description, coerced type), so restating the saved label merges. Options: include / leave the flatten-collision
   refusal. Taken: include. (user)
5. **One bind-time resolution into an ordered projection-column record.** Options: patch `_metric_label` / resolve
   once at bind. Taken: resolve once — patching keeps two paths that must agree by hand. (default)
6. **Observed-value set = the existing `OBSERVED_VALUE_AGGREGATIONS`** (`min`, `max`, `first`, `last`,
   `percentile_disc`); custom aggregations inherit nothing. (default)
7. **Inheritance only from a field source**, local or joined, through `FILTER`, `partition_by` and `window`. (default)
8. **A formula's text naming several coercions is refused** with a typed error naming the aliases; a single coerced
   entry keeps today's raw-formula resolution, so nothing that works regresses. (default)
9. **The conflict error's remedy names `alias`** (the 2.0 query field), not `name`. (default)
10. **Spec placement**: ADDED `queries/column-metadata`; MODIFIED `queries/saved-measures` › "Naming and metadata of
    dotted references" and `queries/measure-naming` › "Colliding derived keys fail loudly". (default)
11. **`any_value` is not added to the observed-value set** — rejected (codex): it is not a SLayer aggregation (absent
    from `BUILTIN_AGGREGATIONS`; `ANY_VALUE` is only the Postgres dialect's internal rendering), so a query cannot
    name it.
12. **Declared coercion is the column's only cast** (codex): a coercing declared datatype is represented and typed
    solely by its `CastKey`; `type_is_explicit` / `cast_type` no longer coerce such an entry, and a test asserts
    exactly one cast per coerced column.
13. **The per-column record is an ordered projection-column list** (codex): each entry holds its result key, slot id,
    label and description; the response metadata and the stage-schema emission both consume that list, replacing
    occurrence-by-occurrence alias picking (`pick_slot_alias`) for metadata.
14. **Entry descriptions apply to metrics only** (codex): `QueryDimension` has no `description`; a dimension takes
    its field's.
15. **Description inheritance moves under the observed-value predicate** (codex): `metric_key_format_description`
    no longer gives every field aggregate its field's description; tests cover `sum`, `avg`, `count_distinct` and
    `count(id)`.
16. **Resolve before dedupe** (codex): binding resolves each entry's full column metadata (label, description,
    effective coercion) before the duplicate check, then compares those and merges or appends.
17. **Inheritance test matrix** (codex): joined `first` / `last`, and observed-value aggregates under
    `FILTER (WHERE …)`, `partition_by=` and `window=`.

## Risks / Trade-offs

- [Clients relying on the field-label fallback for counts and sums lose those labels] → intended by the issue; noted
  as BREAKING in the proposal; docs state the rule.
- [Binding a coercion as a `CastKey` changes the SQL for single declared-type entries] → the spec pins byte-identical
  SQL for that case; a golden-style test compares before/after.
- [Moving metadata off the slot touches every projection consumer (generator, staging, response)] → the ordered
  projection-column list is the single source; stage-schema / response parity is a spec scenario.
- [Query-backed models' stored field labels and descriptions change on re-plan] → they are derived per run, not
  persisted; parity scenario covers it.
