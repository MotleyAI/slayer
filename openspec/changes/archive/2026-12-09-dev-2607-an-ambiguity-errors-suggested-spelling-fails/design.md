## Context

See proposal.md for the motivation. The facts below were probed on `main` at `5777da974`, SQLite and DuckDB.

Schema, every relationship many-to-one on `<target>_id → id`: `a → x`, `a → y`, `b → p → x`, `b → q → y`. Stage `sx`:
`population: x`, `dimensions: [x.id]`, metric `max(x.v)` as `mv`. Final query `population: a`.

| Query | Result on `main` |
| -- | -- |
| `count_distinct(sx.mv \|\| '-' \|\| y.w)` | refused, naming the `a` and `b` spellings |
| `max(a.sx.mv)`, or `a.sx.mv` as a dimension or in a filter | refused: hop `sx` does not resolve from `a` |
| `max(a.sx.mv)` beside `max(sx.mv)` | runs; a dimension keys as `a.sx.mv` |
| stage named `y` (as `sx`), `max(a.y.w)` | reads dataset `y` |
| the same beside `max(y.mv)` | refused: `a.y.w` is no field of stage `y` |
| `max(a.y.mv)` beside `max(y.mv)` | runs, the hop reaches the stage |

Where the behaviour lives today:

- `stage_sibling_reads` (`slayer/engine/stage_ordering.py`) reads populations, extensions and first segments.
  `plan_stages` orders the whole list with it before planning anything; `_stage_bundle_unframed` and `_stage_reads`
  (`slayer/engine/plan.py`) use it for the stage's graph and for `stage_reads`; `_splice` orders a stored
  query-backed dataset's stages with it.
- `matching_edges` (`slayer/core/relationship_walker.py`) ranks a hop's candidates: edge name, then a stage's
  spelling, then a dataset name, then aliases. A stage in the graph therefore captures a hop that a stored
  relationship's target dataset name also spells.
- A candidate of `source_frame` (`slayer/engine/population/anchors.py`) always has exactly one to-one route to each
  anchor (a dataset with two is no candidate), so every spelling `_frame_spelling` builds is a real route.
- Population inference (`slayer/engine/population/inference.py`) runs before any stage is planned and refuses a
  population-less stage anchored at a sibling (`_refuse_sibling_anchors`).

Principles that apply: semantics Principle 1, Axiom 2.6, Laws 3 and 7; engine P3 (binding is pure), P5 (stages
compose only through schemas), P11 (stage names are query-local). None is edited.

## Goals / Non-Goals

**Goals:**

- One rule decides what a hop reaches, independent of the query's other terms, used by ordering, graph building and
  binding alike.
- Stage ordering stays decidable and exact.

**Non-Goals:**

- No change to the ambiguity error or to `_frame_spelling` (decision 2).
- A population-less stage does not gain reads of sibling stages (decision 8).
- The `expressions=False` pre-check orderings (`query_engine.py`, `slayer_sql.py`) keep reading populations and
  extensions only.

## Decisions

1. **Fix the cause, not the message.** The symptom is one instance of a stage's graph membership depending on
   spelling. A hop into a sibling becomes a read. Alternative: reword the error for candidates reached through a
   stage; rejected, it leaves `a.sx.mv` failing in every other position. `(default)`

2. **No bind-check inside the ambiguity error.** Options: tests pin that every named spelling executes; or the error
   binds each spelling and names a candidate without one by dataset only. Taken: tests only. A candidate with no
   bindable spelling is a routing bug that a fallback message would hide, and no such candidate could be produced.
   `(user)`

3. **A relationship precedes a same-named sibling stage, fixed in this change.** Options: the relationship wins; the
   stage wins whenever it has a relationship to the dataset left; leave the case to a separate issue. Taken: the
   relationship wins. It is the rule ordering already applies to a relationship named like a sibling, it is decidable
   from the dataset left alone, and it restores Laws 3 and 7. Accepted cost: `a.y.mv` beside `max(y.mv)` stops
   running. `(user)`

4. **The precedence covers every relationship incident to the dataset the hop leaves**, reverse-walked stored
   relationships included, not only the ones it declares. The narrower reading keeps the same Law 7 break for `x.a`
   with a stage named `a`. `(default, approved with the spec)`

5. **Hop reads are exact, settled against planned schemas.** A text-only rule would have to treat every hop leaving a
   stage and naming a sibling as a read, and would refuse as a cycle a list that runs today (a stage's inherited
   relationship named like a sibling that reads it). So: a stage's reads are recomputed just before it is planned,
   when every stage on the paths of its references is planned. `(default)`

6. **A hop naming a sibling with no relationship to the dataset it leaves is still a read**, and fails at bind with
   the existing "hop does not resolve" error. Deciding the read by whether the relationship exists would need the
   sibling's schema before ordering it. `(default)`

7. **Align `tests/test_dev2219_stage_ordering.py::TestReferenceHeads::test_a_route_hop_is_no_sibling_read`.** It
   asserts that `max(customers.z_ev.ne)` reads no sibling. It is renamed and asserts the stage reads `z_ev`; it gains
   a counterpart for a hop a relationship of `customers` spells (`customers.orders.amount` beside a sibling named
   `orders`, the spec scenario that keeps the name "A route hop is no sibling reference"); the file's calls to `stage_sibling_reads` pass
   whatever the rule needs to judge a hop, their assertions unchanged. `(user)`

8. **A population-less stage that reaches a sibling by a hop is refused**, as a sibling anchor is today. Options:
   refuse; or support it by running inference after the stages it hops into are planned. Taken: refuse. Supporting it
   for hops while first-segment reads stay refused would be inconsistent, and inference would depend on planning
   order. Nothing that runs today stops running. `(user)`

9. **The ordering invariant is stated and tested.** When a stage is planned, every stage it reads is planned, and
   every entry of its `stage_reads` is earlier in the statement. A test covers a read visible only once another
   stage's schema exists. `(codex)`

10. **The precedence is a ranking, not a special case.** Edge name; then a declared relationship's target, a
    query-declared stage target above a dataset name as today; then aliases; last, a hop into a sibling stage over
    the stage's own relationship. The edge/target clash and parallel-edge ambiguity errors are unchanged. Tests add a
    case-insensitive and a reverse-walked variant. `(codex)`

11. **The stored-query migration is covered by a test.** `slayer/storage/qualified_references.py` resolves paths
    through the same walker, so the precedence reaches it; a test pins that a stored relationship with a same-named
    sibling stage converts to the same meaning. `(codex)`

12. **Tests pin result keys** for the hop cases (`a.sx.mv`), so a change of the chosen edge cannot move a key
    unnoticed. `(codex)`

13. **The twin case is tested as an executing hop.** On `main` the twin query of
    `test_leaves_anchored_apart_meet_at_an_inheriting_stage` executes; it is refused as ambiguous only after
    DEV-2604. The test here asserts that the spelling from `customers`, `customers.pc.revenue`, executes with the
    same rows; DEV-2604 owns the refusal. `(default)`

## Approach

**One reads function.** `stage_sibling_reads` gains the hop rule. Given the stage's graph without unread siblings
(stored datasets, the query's extensions, the stages already read, each as its schema's dataset), it walks every
reference from its anchor. A hop that misses and names a sibling (by identity or display name, as a first segment is
matched) adds that sibling; the walk repeats until nothing is added. A walk that reaches a sibling whose schema is
not known yet stops there: that sibling is already a read. The planner's graph (`_stage_bundle_unframed`) and
`_stage_reads` use the same result, so ordering, the graph and `stage_reads` cannot disagree.

**Ordering during planning.** `plan_stages` and `_splice` no longer fix the whole order up front. They repeat: among
the unplanned non-root stages, in sorted order, take the first whose reads, recomputed with the schemas now known,
are all planned; plan it. When none qualifies, the remaining stages form a cycle and are refused with the existing
message. The root is planned last; a non-root stage reading the root, and a self-read, are refused as today, by hop
as by first segment.

**Precedence.** In `matching_edges`, a candidate that enters a stage over the stage's own inherited relationship
(reverse-walked: the stage is the edge's declaring dataset and its target) moves to a last rank, after dataset names
and aliases. A relationship the query declares to a stage keeps the stage-spelling rank.

**Inference.** `infer_rows` refuses a population-less stage whose reference has a hop that no stored relationship
spells and that names a sibling, with `PopulationErrorReason.SIBLING_STAGE`.

## Risks / Trade-offs

- [A list that relied on a stage capturing a dataset-named hop stops running] → Documented as breaking in the
  proposal; it only ran beside a term naming the stage, and its message names the dataset the hop now reads.
- [Reads recomputed per planning step cost repeated walks] → The walk runs over the stage's references only, inside
  the existing relationship-graph memo; stage lists are short.
- [Splicing zips a stored order with localized stages] → `_splice` keys stages by name instead of by position when
  the order is settled during planning.
- [A hop-read sibling becomes a route candidate for the stage's other references] → Same as a first-segment read
  today; inherited relationships still count only beside a declared one.
