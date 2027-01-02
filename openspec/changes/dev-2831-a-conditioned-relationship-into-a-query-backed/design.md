## Context

See proposal.md for the symptoms. What shapes the approach, verified on `main` at `f9d54794a` (DuckDB and SQLite,
`tests/_conditioned_fixtures.py`):

- **Two places resolve a condition.**
  - `resolved_dataset` (`slayer/engine/definitions.py`) calls `resolved_relationships`
    (`slayer/engine/relationship_conditions.py`), which binds each condition against the peers as stored and keeps a
    failure on the relationship.
  - `conditioned_joins._resolved` (`slayer/sql/conditioned_joins.py`) asks a resolver held in a context variable
    (`slayer/core/relationship_condition.py`, installed twice in `slayer/engine/query_engine.py`) for edges the first
    left alone, against the datasets as the statement reads them. It returns early when the first stored an error.
- **A query-backed dataset has two forms.** As stored, its `fields` hold generated output columns only when it was
  saved through `engine.save_dataset`; raw storage saves, seeded stores and hand-written YAML have none. As read, it
  is the dataset `dataset_from_stage_schema` (`slayer/ir/source_bundle.py`) builds from its final stage's schema plus
  the stored dataset's declared fields, relationships, filters, metrics and aggregations. Generated stored columns
  are not used there, so the backing query already wins. Range keys are not carried.
- **Save time reads the stored form.** `condition_problem` (`slayer/core/relationship_condition.py`) and
  `check_relationship_conditions` read the target's stored fields; `check_range_keys` (`slayer/core/models.py`) skips
  a query-backed dataset holding no output column (`awaits_fields`). `engine.save_dataset` stores the output columns
  first, so its checks already work.
- **Principles that apply:** engine 3 (resolved once into the bundle, no re-resolution, no context variables),
  engine 5 (a stage is read only as the dataset its schema defines), system 11 (fail at save time, query time the
  backstop), system 17 (errors name fields as written), semantics 3.5. No arc42 or model edit is needed; the three
  spec groups touched are already mapped in `architecture/index.yaml`.

## Goals / Non-Goals

**Goals:**

- One place resolves a condition, for every kind of target.
- The as-read form of a query-backed dataset is complete for conditions: it has its range keys.
- Save-time checks read a query-backed dataset's columns from its backing query.

**Non-Goals:**

- A hop from an alias of a joined population into a query-backed dataset (DEV-2985), and a hop naming a query-backed
  dataset no relationship reaches (DEV-2848).
- Proving a range key's disjointness for a query-backed dataset.
- Any change to how a query-backed dataset's fields, types or keys are generated or stored, and any trial execution
  at save time.

## Decisions

1. **Conditions are resolved in the plan, with no resolver.** (user)
   - Options: (A) keep only the statement-build resolver; (C) resolve in the plan where each dataset is in its as-read
     form, and delete the resolver and its context variable; an earlier (B), resolving with the dataset for table
     targets and in the stage bundle for stage-backed ones, was dropped as three places that must agree.
   - Taken: C. One path, and the shape engine principles 3 and 5 describe.
   - Prototype (not in this branch): a function in `slayer/engine/relationship_conditions.py` takes a bundle and
     returns it with each pending conditioned relationship resolved against its target as the bundle holds it; it is
     called on both return branches of `_StagePlanner._universe` (`slayer/engine/plan.py`). `resolved_relationships`
     and its call in `resolved_dataset` go; `conditioned_joins._resolved` only refuses an edge with neither a native
     condition nor an error; `ConditionResolver`, `_RESOLVER`, `condition_resolver`, `resolve_condition` and
     `condition_resolver_for` go, with both `with condition_resolver(...)` wrappers in `query_engine.py`. No signature
     grows and no cross-package import is added. The seven conditioned and range-key test files passed (260 tests),
     and the eight readers matched the table-backed control.
   - The prototype leaves a relationship unresolved when its declaring dataset or its target is still a stored
     query-backed definition (`source_queries` set); a walk of such an edge then fails with "its condition was not
     resolved". That branch was never reached in the runs and needs its own test.
2. **DEV-2985 is a separate issue.** (user) A hop from a joined-population alias into a query-backed dataset fails
   with no condition at all. A probe showed its cause (the alias datasets are built over a set holding no
   query-backed dataset) differs from DEV-2848's (the dataset is never loaded); one patch fixed the first and not the
   second. Options were in scope here, a new issue, or a second repro on DEV-2848.
3. **The interval hop and its carried instant are in scope.** (user) `dataset_from_stage_schema` carries the stored
   dataset's `range_keys`. Checked by a monkeypatch on the prototype: the two-hop reads through a following `as_of()`
   edge then return the control's rows. Option was a separate issue blocking DEV-2979.
4. **A fieldless stored query-backed dataset stays supported.** (default) Unconditioned hops into one work today and
   fixtures rely on it; refusing it would regress them.
5. **Save-time checks read the backing query's columns; no trial execution.** (default) Type-dependent checks run
   where types are known, with query time as the backstop, as `models/relationship-conditions` already says.
6. **Stored columns that lag the backing query: the backing query wins.** (default) It already does in the as-read
   form; save time follows.
7. **A range key on a query-backed dataset is taken as declared.** (default) SLayer proves disjointness for neither
   kind of dataset.
8. **No arc42 or model edit.** (default)
9. **rejected (codex): "stored fields shadow the stage's output columns".** `_read_fields`
   (`slayer/ir/source_bundle.py`) lets only declared fields, those with an expression, stand in for a column. The
   stale-columns scenario stays as a test.
10. **A carried range key is checked on the as-read form.** (codex, with the user's approval of refusing over
    dropping) The existing range-key check runs on the as-read form: a range key naming a column the dataset does not
    have is refused with `RangeKeyError` when a query reads the dataset, as at save. A range key over a declared
    field is kept, as on a table-backed dataset (the as-of key's end is a derived field).
11. **The save-time path is named.** (codex) The checks live in storage save validation (`slayer/storage/base.py`,
    beside `check_relationship_conditions`), so a raw storage save runs them; the backing query's columns come from
    `final_stage_names` (`slayer/engine/population/stage_reading.py`), which `slayer/storage/qualified_references.py`
    already imports, so the import law is unchanged. `slayer.core` gains no engine import.
12. **rejected (codex): "the Ossie exporter needs conditions resolved".** Nothing under `slayer/osi/` reads a
    resolved condition; it writes the portable one, and `tests/test_conditioned_ossie_export.py` passed on the
    prototype.
13. **Resolution is memoised per statement.** (codex) By the as-read declaring and target datasets, the relationship
    and the datasource type, through `core.statement_memo`, so a condition is resolved once however many stages and
    plan attempts read it. A count-based test at small size pins it.
14. **Dialect entries are tested into a query-backed target.** (codex) A plain and an interval condition carrying an
    entry for the datasource's dialect.
15. **The metric reader into a keyless query-backed target waits on DEV-2986.** (user) Its associated aggregation
    drops rows holding a NULL grain value, with or without a condition. Options were a strict xfail against DEV-2986,
    fixing it here, or declaring a key on the target.
16. **The engine save's key check reads a fieldless query-backed target from its backing query.** (user) It refused a
    relationship into one with or without a condition. Options were in scope, a strict xfail against DEV-2980, or
    testing the storage door only.

## Risks / Trade-offs

- [A plan built outside `_StagePlanner._universe` meets an unresolved conditioned edge] → it fails loudly with the
  typed "not resolved" error, never with a wrong answer; `generate_planned_stages` and `generate_from_planned` have no
  production caller.
- [A hop into a query-backed dataset that declares a range key becomes provably to-one where it was unproven] → that
  is what a range key states; stores that declared one on a query-backed dataset may see results change from the
  unproven-hop handling to the to-one one.
- [A stored range key naming a missing column now refuses queries reading its dataset] → the save check already
  refused it through the engine; only stores written around it are affected, and the error names the fix.
- [Every conditioned relationship in a stage's universe is resolved, not only the walked ones] → resolution with the
  dataset did the same; an error is still raised only when the edge is walked, and resolution is memoised.
