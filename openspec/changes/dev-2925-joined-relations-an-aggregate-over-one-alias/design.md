## Context

See proposal.md for motivation. The state the design builds on:

- A joined relation `J` is a host dataset with one trusted many-to-one hop per alias to that alias's rows
  (`PlannedAliasRelation`: `SELECT DISTINCT` out of `J`, keyed by a row identity) and one per alias set to its joint
  rows (`slayer/engine/joined.py`). `J` also holds each alias's fields as its own columns.
- `J` records as `RowRepetition` (`slayer/core/models.py`) its pin rules, which of them rest only on trusted keys
  (`trusted_rules`), and each outer join's `(kept, padded)` aliases (`padding`). `identifies()` applies the padding
  defeat; `closure()`, which attribution (`pinned_hops`) and `repeated_rows` read, does not.
- An aggregate homed on an alias's rows is routed `target_rooted` (`slayer/engine/compile/discovery.py`) and
  synthesised by `_synthesize_cross_dataset_producer` (`slayer/engine/compile/stages.py`), a dimension on a pinned
  alias taking the association arm unwarned. An aggregate homed on `J` itself (`count(*)`) is population-local.
- Every alias's rows relation is planned and emitted whether or not anything reads it, and `J` always computes every
  identity (`DENSE_RANK()` / `ROW_NUMBER()` window in `_joined_operand`, `slayer/sql/generator.py`).

Principles that apply: semantics Axioms 4 (trusted lowering, empty value), 7, 8, 9 (closure), 16 and Law 6; system
principles 4 (SQL as AST), 16 (minted names), 19; engine principles 6 (phase and stage) and 10 (closures); sql
principles 6 (declared CTE dependencies), 10, 11 and 12.

Symptom, cause, grounding: the aggregate is slow because its evaluation ignores a fact the relation already proves.
Axiom 4 and Law 6 let a lowering assume a trusted fact; the fix is one judgement and one substitution of the row
set, never a rewrite per aggregation kind.

## Goals / Non-Goals

**Goals:**

- One pin judgement, sound under outer joins, read by attribution, `repeated_rows` and the lowering.
- The lowering is a substitution of rows: the alias's rows become `J`'s rows on which the alias is present. Typing
  (home, warnings, the `"error"` gate, default ranking key, time axis) stays the alias's.
- The speed-up is a property of the SQL SLayer writes, not of a backend's optimiser.

**Non-Goals:**

- Column-level pruning through stages: a raw-row stage keeps every column it carries, so the plain `SUM(o.amount)`
  form over a stage keeps its identities. `(user)`
- Trust for a declared but unenforced key of a written join; the remedy is the dataset's `enforced_keys`.
- Lowering a source measure.
- Asserting anything on data that violates a trusted key: Axiom 4 leaves that result undefined.

## Decisions

1. **Every aggregation kind lowers by one rule, except a source measure, which is computed as today.** Weighed
   against keeping ranked and windowed aggregations on today's path: that leaves two lowerings of one home chosen by
   kind, and the slow path in any query mixing kinds. The exception: a source measure is evaluated by the database
   against its source and cannot be computed from `J`'s columns. `(user)`; exception `(codex)`, approved by the user.
2. **Unread identities are dropped on every backend, and presence is tested on a constant marker column of the
   alias's subquery, never on the identity.** Weighed against probing each backend's pruning first, and against
   leaving identities in place. `(user)`
3. **Relation-level liveness.** A relation is emitted only when the final `SELECT` reaches it through declared CTE
   dependencies; `J` carries an alias's identity only when a reached relation reads it; a raw-row stage counts as
   reading everything it carries. Weighed against column-level liveness through stages, which would make a stage's
   emitted columns differ from its schema (engine principle 5). `(user)`
4. **Axiom 16 addition**, after "…and determine every alias they pin, transitively (Axiom 7)."
   `(user, approved wording)`:

   > A pin resting only on keys unique by construction or enforced by the database is **trusted**, and is lowered as a trusted hop is (Axiom 4).

   with the tag `[enforced: test:tests/test_joined_relations_trusted_pins.py]` on the axiom.
5. **Law 6 addition**, after "inlining an association-restricting filter or an aggregate on a trusted to-one path
   (Axiom 4)," `(user, approved wording)`:

   > evaluating an aggregation over a joined relation's rows where its aliases' trusted pins reach every alias (Axiom 16),

   with the same tag on the law.
6. **Joint-row homes are included**, per the issue's "Expected" ("the aliases an aggregation reads"). `(default)`
7. **The judgement: a pin `(b, by)` is defeated when an outer join keeps `b`'s row with an alias of `by` padded,
   unless that join pads every alias the aggregation reads.** Rows on which every read alias is padded are no home
   rows, so right and full joins qualify for a one-alias home. Dropping the defeat altogether, the first draft, is
   unsound: in `a CROSS JOIN c LEFT JOIN b ON b.pk = a.k AND c.pk = b.y` the rules say `a` pins `b` and `b` pins `c`,
   yet every `a` row sits beside every `c` row. `identifies()` keeps its own question (NULL one value, no exemption)
   and shares the closure. `(codex)`
8. **The pin defect is fixed here, in the one judgement.** Attribution (`pinned_hops`), `repeated_rows`
   (`RowRepetition.repeated`) and the lowering read the same defeated closure; the lowering reads it over trusted
   rules. Weighed against a separate issue, blocking or not: two judgements would have to agree by hand. `(user)`
9. **Lowered as an aggregation homed on `J` is**, in the query's own `SELECT` where the ordinary path puts a local
   aggregate, a local producer where it needs its own ordering or frame. A producer rooted at `J` and joined back
   was not weighed further: it keeps a second `GROUP BY` and the join back, and misses the measured figure.
   `(default)`
10. **Typing stays the alias's; only the rows change** (Law 6). The decision is taken in `compile`, after homes are
    resolved, never in binding: the aggregate's key, name, warnings and home are what they are today. `(default)`
11. **A path past the alias is not carved out.** The home determines every input of its aggregation (Axiom 2), so
    such a path, in a source, a filter, a ranking key, a measure formula or a custom aggregation's parameter, is
    to-one; it is read through that alias's rows relation as a dimension reads it, and that statement keeps that
    relation and its identity. The "reads `J` once" shape holds only for aggregations reading their aliases' own
    fields. `(codex)`
12. **Reached is the transitive closure over planned relations**: carried aliases, raw-row stage schemas, alias-path
    joins and a keyless operand's identity all count as readers. An identity is omitted only when no reached
    relation, stage key, `DISTINCT`, presence test or alias-path join consumes it. `(codex)`
13. **Parity is tested on a trusted and an untrusted catalog**, with no test-only switch: the untrusted catalog takes
    today's path. Each source of trust gets its own case on clean data. `(default)`; per-source cases `(codex)`
14. **rejected (codex): tests on data violating a trusted key.** Axiom 4 makes that result undefined; there is
    nothing to assert.
15. **The remedy for an unenforced key is the existing `enforced_keys`**; no new trust flag on a written join.
    `(default)`

## Risks / Trade-offs

- The population-local path may not carry the alias's typing (time axis, default ranking key, windowed
  association) without a second code path → STOP and bring the user the exact plan change; never narrow the kinds
  silently. The routing seam was read, not prototyped.
- The fixed judgement adds a warning or an `"error"` refusal to existing queries of the padded-pin shape → the new
  fail-closed scenario pins it; an existing test pinning the old answer is aligned only with the user's approval.
- An identity dropped while something still reads it renders invalid SQL → the scope-closure validator
  (`SLAYER_VALIDATE_SCOPES`) backstops it, plus the carried-alias, keyless-operand and two-consumer scenarios.
- Goldens pinning emitted SQL of joined queries change → re-blessed, rows unchanged.
- A backend on which the constant marker is not NULL on a padded row → the marker is a column of the alias's
  subquery, so the outer join pads it as any column; the per-backend integration suite runs the null-padded
  scenarios.
