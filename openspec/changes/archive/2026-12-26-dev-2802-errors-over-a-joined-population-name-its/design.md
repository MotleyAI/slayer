## Context

- `alias.field` over a joined population binds in `_joined_field` (`slayer/engine/binding.py`) to
  `FieldKey(path=(), leaf="e__job")`: the joined relation's own column. Semantics Axiom 16 needs that: `sum(e.sal)`
  runs over the relation's rows, and its source is anchored at the relation (`_source_anchors`).
- The written `(alias, field)` is dropped there. It survives only in the host dataset's `joined_columns` side table
  (`slayer/core/models.py`), filled by `_host_dataset` (`slayer/engine/joined.py`) from `sql.naming.joined_columns`.
- Three remedy sites recover it by reverse lookup (`field_reference` in `elaborate_env.py`, `RemedyReference.field`,
  `_written` in `lang/remedies.py`). The other display sites (`key_display` / `dotted_key_display` in
  `slayer/core/refs.py`, `_key_display` in `elaborate_env.py`, about 130 calls) and messages built from the host
  `DatasetField.name` (`AggregationNotAllowedError`) show the column.
- A fix's dimension list is built from `DeclaredMetric.declared_name`, the `__`-flattened name
  (`bind_inputs.py` `_available_dims`, `elaborate_env.py` beside it, and the `dimension '<name>'` location).
- Probed on the scott fixture at `de383471f` (DuckDB): the texts in the spec's scenarios, today showing `e__job`,
  `e__sal`, `c__hiredate`, `e__ename`, `e___id`, `d__dname`, `emp_to_dept__dname`, `e__emp_to_dept__loc`. A stage
  reading a raw-row stage over a joined population is already refused with `'job'` and, through the carried alias,
  `'e.job'`. Writing `e__job` as a dimension is answered with `Qualify it by its dataset: '__slayer_joined_0.e__job'`.
- A joined relation's host fields are always plain (`_plain_field`), so `_joined_field` returns only `FieldKey`.

Principles that apply: system §3.6 (Pydantic), §3.16 (a generated name's role is data), §3.17 (extended here);
`python.core` §3.1 (a key answers one question), §3.4 (one key kind per meaning), §3.5 (typed errors, stable
format); `python.engine` §3.4 (interning dedups structurally equal keys); semantics Axiom 16 and Principle 1. No
model or import change. The behaviour attaches to the existing cross-cutting spec `queries/type-errors`.

## Goals / Non-Goals

**Goals:**
- The written form of a joined relation's field is data on the field and on its key, so every display is right
  without a change at its site, present or future.
- One display function; the per-site recovery code goes.
- Emitted SQL, result keys, stored names and response metadata do not move.

**Non-Goals:**
- A derived-table operand's generated column names (`e._5` in a SLayer SQL statement joining a subquery): DEV-2829.
- Result column names and generated SQL.
- Whether a joined relation's column name is addressable as a bare name.
- A backport to 2.5.x.

## Decisions

1. **The written form lives on the host field and its key.** `(user)` Each field of a joined relation's host dataset
   records its `(alias, field)`; `FieldKey` carries the same pair as data outside its identity (equality, hash and
   the pinned legacy spelling ignore it); `_joined_field` sets it from the host field; `field_display` spells
   `alias.field` when a key carries it. Weighed: (b) the key's identity becomes `(alias, field)` with the column
   looked up at emission — every reader of `leaf` must then resolve through the alias, and a missed one reads the
   wrong column; (c) typed references in summaries, as remedies have — each of ~130 sites must build one and be
   handed the population, and errors outside `QueryTypeError` are not reached. Taken because a miss costs a wrong
   word in a message, never a wrong column, and it removes code.
2. **Not a path key.** `(default)` Binding `e.job` as `FieldKey(path=("e",), leaf="job")` would make `sum(e.sal)` run
   over the alias's distinct rows (Axiom 16 gives that meaning to a measure through the alias), changing results.
3. **Invariant: every `FieldKey` over a joined relation's column carries its written form.** `(codex)` A key without
   it equals one with it, and interning or a set may keep either. So one constructor builds such keys from the host
   field, and every site that rebuilds a key (`_Respeller`, reroot and substitution visitors, `stage_reading`) keeps
   the form by copying the key. Within one joined relation a column has exactly one `(alias, field)`, so two forms
   never disagree for one reading dataset.
4. **`FieldSqlKey` is unchanged.** `rejected (codex)` Codex asked for the same data on `FieldSqlKey`; a joined
   relation's host fields are always plain, so no `FieldSqlKey` names one. A derived field of an operand, and a
   field under a time bucket or a list read, are covered by tests.
5. **Raw leaves in message text are part of the sweep.** `(codex)` Sites passing `field_leaf(…)` or `.leaf` into a
   message (`compile/stages.py` `_ranking_key_crossing`) use the display; lookups keep the leaf.
6. **Every display consumer is classified.** `(codex)` Each `key_display` / `field_display` / `dotted_key_display`
   call is message text, or it feeds SQL, a result key, a derived or stored name, or response metadata (window
   labels in `sql/render/value_expr.py`, the generator's `argument` entries, `compile/stages.py` naming,
   `agg_kwarg_canonical_str`). Only message text spells the written form; the rest read the column through a
   function that says so.
7. **A stage over a raw-row joined stage is pinned by tests only.** `(codex)` Probed right today; no design change.
8. **Unknown-name and candidate-list errors are in the law test's matrix**, and the suggestion to qualify a flattened
   name no longer offers the joined relation's generated dataset name. `(codex)`
9. **Errors outside `QueryTypeError` are in scope.** `(default)` The issue says every error.
10. **A fix lists dimensions as the summary spells fields**: alias, else the reference's display, else the derived
    name; over plain populations too. `(user)` Weighed: result column names (`emp.deptno`) — every plain-query fix
    would change and disagree with its own summary (`'job'`).
11. **Principle 17 is extended**, over extending principle 16 (broader than this change audits) or no arc42 edit.
    `(user, approved wording)`:
    > 17. **Errors speak the query's language**: a refusal names its place and its fix in the language its query was written in, and each field as the query wrote it, never by a name SLayer generated. [enforced: test:tests/test_law_errors_speak_query_language.py] [enforced: test:tests/test_law_refusals_name_fields_as_written.py]
12. **Derived-table operands go to DEV-2829**, filed with its own worktree. `(user)`
13. **The spec is one added requirement in `queries/type-errors`.** `(default)` `lang/entry-point` already requires a
    statement's refusal to keep the native summary line, which now reads `c.job`; it needs no delta.
14. **Existing tests aligned** `(user)`: `tests/test_slayer_sql_refusals_in_sql.py` (the native joined case expects
    `'e.job'` and `choose one of: d.dname`); `tests/_dev1871_raise_ledger.py` and `tests/test_dev1850_keyless_grain.py`
    only where a pinned text holds a flattened dimension name; any test of the removed helpers.

## Risks / Trade-offs

- [A site rebuilds a `FieldKey` without the written form and that instance is the one displayed] → the invariant of
  decision 3, the law test's matrix, and a check that every field of a joined population binds to a key displaying
  `alias.field`.
- [The written form reaches SQL, a result key or metadata] → decision 6, with byte-for-byte checks of SQL, columns
  and response metadata over the joined-relation tests and the SQL goldens.
- [Data outside a key's identity] → `LiteralKey` and `AggregateKey` already define their own equality; tests pin
  equality, hash, interning to one, pickling and the legacy spelling.
- [Pinned error texts move] → only those holding a flattened name; the raise ledger is re-read against the new texts.
