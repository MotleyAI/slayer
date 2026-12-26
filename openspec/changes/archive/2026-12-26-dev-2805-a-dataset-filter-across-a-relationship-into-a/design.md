## Context

See proposal.md for the symptom. The structural cause:

- A dataset's rows are defined by its row definitions — its `filters`, its windowed columns — so reading it reads
  what they cross (semantics Axiom 3.3, Axiom 1).
- `_StagePlanner` (`slayer/engine/plan.py`) records what a stage reads from `observe_traversals()`: binder walks
  over the query's own references. That map drives splicing (`_splice_demand`), declared stage reads
  (`_stage_reads`, sql P6), the variable footprint (`_read_placeholders`) and the on-chain / unspliceable handling.
- Dataset filters are bound only when the relation is emitted (`SQLGenerator._emit_relation` → `_filtered_dataset`
  → `ScopeFrame.enter_predicate`; sql P4), so their hops never enter that map.
- With the target absent from the stage bundle, `_resolve_qualifiers` (`slayer/sql/field_expansion.py`) leaves the
  single qualifier opaque and the reference is emitted as one quoted column.

Reproduced shapes, all one cause (fixture `tests/_dev2210_fixtures.py`, SQLite and DuckDB): the filtered dataset as
population, stage population, across an unproven hop, through its own or a joined dataset's native derived field,
through a joined windowed column (DuckDB error; SQLite no or wrong rows); as a join target or aggregate home
(`stage relation 'done_orders_qb' is emitted by a statement that does not declare reading it`). It works only when
the query itself names the query-backed dataset.

Principles that apply: semantics Axioms 1, 3.3; system P4, P11; engine P3, P9, P10; sql P4, P6, P9, P13. No arc42,
model or view edit.

## Goals / Non-Goals

**Goals:**

- One definition of what a dataset's rows read, used by the planner's stage reads and by the filter-cycle check.
- A disagreement between planner and renderer is a typed error on every engine.

**Non-Goals:**

- A filter whose qualifier names nothing: DEV-2826.
- A portable derived or windowed field expression reading a query-backed dataset (binder: "target … not in source
  bundle"): DEV-2386.
- Binding dataset filters in the planner, removing render-time discovery: DEV-2827.
- `statement_reads` (drift blame, source-measure checks, usage reporting) including filter reads: DEV-2828.

## Decisions

1. **Where the fix lives.** Options: (A) close the planner's stage reads under row reads, with a renderer backstop;
   (B) bind dataset filters in the planner so the renderer only emits. Taken: A. B contradicts sql P4 as written and
   rewrites the relation door; filed as DEV-2827. `(user)`
2. **Unknown-qualifier filters** (`nonexistent.status = 'done'` saves, SQLite silently matches nothing). Options:
   separate issue; in scope; leave untracked. Taken: separate issue DEV-2826, with its worktree. `(user)`
3. **A filter cycle closing through a query-backed dataset's stage.** Options: (X) filter-cycle error
   (`DatasetFilterCycleError`) at save and at query time; (Y) the query-backed cycle error. Taken: X; a cycle of
   stage reads alone keeps `QueryBackedCycleError`. DEV-2808's session was consulted first: its rule covers only
   paths typed in a query and leaves definition-side cycle checks untouched. `(user)`
4. **One qualifier resolver.** The engine's `_resolve_owner` (`field_dependency.py`) and the renderer's
   `_resolve_qualifiers` (`field_expansion.py`) become one resolver in `slayer/sql/field_expansion.py`, which the
   engine already imports from. `(user)`
5. **Structural over instance fix.** One closure shared with the cycle check, not a patch where the root filter is
   emitted. `(default)`
6. **The closure.** Extract the walk inside `_filter_cycle` (over `_dataset_reads` / `_references`): from a dataset,
   every dataset on every join path its filters read, through the derived fields they name, plus what the windowed
   columns read of each reached dataset read, transitively. `_filter_cycle` becomes "the closure reaches its start",
   keeping today's errors and paths. `(default)`
7. **The query-backed leg follows stage reads only.** A query-backed dataset's rows read its stages' populations,
   the datasets they join, and the datasets on the paths of the references they spell. Not `datasets_read_by` as
   is: it also follows the dataset's own metric and field definitions, which are no row dependency and could report
   a false cycle. `(codex)`
8. **Seam and seeds.** `_StagePlanner._plan_stage`, after each attempt: the closure is seeded from the stage's final
   host — after an inferred stage is rerooted, never its provisional host — and its strictly read datasets. Merely
   enumerated datasets do not seed it ("Reaching is not reading"). Closure members are recorded as strict reads, so
   everything the observed map feeds takes them. `(codex)`
9. **Universe.** The closure resolves only inside the final stage universe with placeholders
   (`_with_placeholders(stamped)`); a dataset outside it — another datasource, another stage's private name — is
   never promoted to a read. `(codex)`
10. **Backstop, exactly.** In the shared resolver's raising caller: a single qualifier that matches a declared
    relationship of the dataset, by edge name or target, whose target the universe lacks raises
    `UnresolvableDimensionRelationshipError` ("joined dataset … is not in the resolved bundle"), the error
    `_raise_if_broken_relationship_walk` already raises for a longer chain. Any other unresolved single qualifier
    stays opaque (DEV-2826 owns it). `(codex)`
11. **Resolver semantics.** One walk with a raising caller (renderer) and a lenient caller (engine: ambiguous,
    circular and missing map to "unresolved"). Both judge a stored definition from its dataset as stored — no
    query-frame product hops — and both see list children. Emitted SQL does not change; the engine's view moves to
    the renderer's where they differed. `(codex)`
12. **Spec placement.** New behaviour is two ADDED requirements and one MODIFIED requirement in
    `models/model-filters`. `queries/query-backed-inline` is not modified: a read through a filter is a read under
    its existing wording. `(default)`
13. **Backends.** SQLite, DuckDB and Postgres, the fixture's existing set. `(default)`
14. **Statement reads.** Codex found `statement_reads` omits filter reads (verified on `returns_of_done` and
    `ups_orders`: no relationship and no joined field reported). Options: fold in; separate issue. Taken: separate
    issue DEV-2828, with its worktree. `(user)`

## Risks / Trade-offs

- [Filter paths are still resolved twice, at plan time and at render time] → one shared resolver (4, 11) and the
  backstop (10) make a disagreement a typed error; the single-derivation design is DEV-2827.
- [A strict read that the final statement does not join declares an unused spliced relation] → same as a
  strictly read query-backed dataset today; a test asserts every declared stage read is an emitted relation.
- [Moving the engine's resolution to the renderer's changes a save-time verdict] → parity tests for product hops,
  list children, ambiguity and revisits; an existing test whose outcome changes is raised with the user, never
  edited silently.
- [Datasets that save today with a cycle through a query-backed dataset are refused] → they already fail on DuckDB
  and Postgres and answer wrongly on SQLite; the stored one fails the query with the same typed error.
