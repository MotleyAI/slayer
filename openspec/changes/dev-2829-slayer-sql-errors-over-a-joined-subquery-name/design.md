## Context

`lang` converts a statement to native queries. A CTE body becomes a stage whose columns carry the statement's names
(`Lowering.ctes` passes `stage=`, `settle_alias` generates an alias only on a clash). Two other places emit a stage and
name every column with `Lowering.key()` (`_N`):

- `_Joining._new_stage`, for a subquery or CTE joined in `FROM` whose source is not already a plain stage (a raw-row
  subquery, a CTE written `SELECT *`, one selecting a measure);
- `Lowering.materialized`, for a set operation's result.

The native query text then reads `e._5`, and the engine reports the name it was given.

Probed on `main` at `1154d0c5b`, scott fixture (`tests/_slayer_sql_fixtures.py::scott_engine`, DuckDB):

| Statement shape | Shown today |
| -- | -- |
| joined raw-row subquery, `PartitionKeyError` summary and fix | `e._11` |
| the same, `AggregationNotAllowedError` summary and reason (`sum(TRY_CAST(e._11 AS DOUBLE))`) | `e._11` |
| the same, `PositionTypingError` | `e._12` |
| the same, `DateOperandTypeError` (echoes the expression) | `` `e._11` `` |
| the same, `repeated_rows` warning | `condition='ON e._10 = d.deptno'` |
| `NATURAL JOIN` to a subquery | `e._11` |
| joined CTE written `SELECT *` | `e._25` |
| joined CTE selecting a measure | `e._9` |
| set operation alone in `FROM` / joined / as a joined CTE | `_5` / `u._17` / `u._5` |
| CTE column `job AS "My Job"` | `e.My_Job_1` |
| CTE column `job AS "a.b"` | `e.a_b_1` |
| plain CTE; subquery that itself joins or groups; `USING` | correct |

Other probes:

- A native stage whose dimension alias is `My Job` resolves `e."My Job"` and runs.
- A native stage alias `a.b` is flattened to `a__b`; `e."a.b"` is then an `UnknownReferenceError`.
- A CTE column renamed over one of its dataset's own fields (`ename AS j, job AS ename`) is no clash today.
- No refusal or warning tried showed the stage name `sql_stage_N`.
- No test, doc or spec pins an `_N` column name.

Principles that apply: system principle 17 (a refusal or warning names each field as the query wrote it), 16 (a minted
name differs from every declared name it can meet, and its role is data), 8 (no consumer re-reads Mode B text), 13 (one
SQL front end). No `architecture/` file changes.

## Goals / Non-Goals

**Goals:**

- One naming rule for every stage the lowering emits, so the native query reads `e.job`.
- No generated stage column name in any refusal or warning that names a field from its key.
- A test matrix over operand shapes and message families that fails if a new operand shape brings the leak back.

**Non-Goals:**

- A prose summary that quotes an expression reading a column whose quoted name has a dot: DEV-2962.
- Quotes in a displayed field name (`e.My Job` for `e."My Job"`): DEV-2963.
- Database error text, which quotes the generated SQL of every query.
- The stage name `sql_stage_N`.
- The `_rN` columns of the raw-row stage `slayer/lang/staged_joins.py` writes: they carry their written names already.
- Minted names elsewhere in the repository: DEV-2879.

## Decisions

1. **Route C: stage columns named as written, plus the written name as data for the columns that cannot be.** Weighed:
   A, written name as data only (keys stay minted) — text that echoes the query's own expression (`DateOperandTypeError`,
   the warning's `ON` condition, the `TRY_CAST` reason) still reads `e._11`, and prose cannot be respelled without
   re-reading text; B, naming only — a clash or a dotted name still shows a generated name. `(user)`
2. **Echoed expression text over a dotted quoted name: respell the typed parts, leave prose.** Weighed: a stage column
   that carries a dotted name in the engine (changes native name resolution); typed summaries for every error (about 30
   `QueryTypeError` subclasses). `(user)`
3. **Scope is every stage `lang` emits**: `_new_stage` and `materialized`, so set operations and the leaking CTE shapes
   are in. Weighed: joined operands only. `(user)`
4. **DEV-2962 filed for the prose remainder**, with a worktree. The DEV-2841 session was asked and does not take it in:
   `e."a.b"` is headed by a `FROM` alias and stays a captured name there. `(user)`
5. **A quoted name with a space is displayed as the engine displays any such field today (`e.My Job`)**; DEV-2963 filed
   with a worktree. Weighed: quotes for SQL statements only; quotes everywhere in this change. `(user)`
6. **A quoted name with a space is kept as the stage column name.** A native stage carries it (probe above). `(default)`
7. **A set operation's stage columns take its first input's names**, as `lang/set-operations` already defines the
   result's names. `(default)`
8. **A column added to hold a field a carried measure reads is named after that field, and is one of its stage's
   columns for the clash rule**: where a projected column has that name, the held one takes a generated name and the
   field-to-column map `carried()` reads keeps pointing at it. `(default)`, refined `(codex)`
9. **The written name of a generated column reaches the engine as runtime-only data**: a per-stage map, column to
   written name, on `Conversion`; `_engine_queries` sets it on that stage's `SlayerQuery` as it sets `_added_names`;
   `PreboundQuery` carries it; `_emit_stage_schema` puts it on the `StageField`, `_dataset_field_of` on the
   `DatasetField`. A joined relation's column then reads `written_as(alias, <written name>)` in `slayer/engine/joined.py`,
   and a stage read with no join shows the written name through the same field. Not a key of a stored query. `(default)`,
   carrier named `(codex)`
10. **Database error text and `sql_stage_N` are non-goals.** `(default)`
11. **No arc42 or model edit.** Principles 8, 16 and 17 already state the rule. `(default)`
12. **The rule covers only columns the statement names.** `Lowering.key()` also names correlation keys, tuple stages,
    ranks, hidden sort keys and subquery helper stages; those stay minted. Each caller is classified, and a refusal
    over each such statement shape is tested to show no generated name. `(codex)`
13. **One clash test: the one a CTE body's stage uses** (`_SelectLowering.stage_names`, the stage's column names as the
    engine flattens them), so case, quoting and flattening (`a.b` against `a__b`) are judged once. `(codex)`
14. **A name generated into a stage that holds written names is taken from the names not in use there.** Before this
    change every column of such a stage was minted, so a written `_7` could not sit beside a generated `_7`; after it,
    it can. Limited to the stages this change makes hold written names. `(codex)`
15. **The non-display readers of `FieldKey.written` are audited** (`slayer/engine/bind_inputs.py`,
    `slayer/engine/elaborate_env.py`) before a written name is set on a field that had none. `(codex)`
16. **Printer round trip is tested for each naming category**, and a stored query whose stage columns are named `_N`
    still prints and converts back. `(codex)`
17. **Two test groups**: those that fail on `main` (message text, stage column names) and invariants that pass before
    and after (rows, result names, round trip). `(codex)`
18. **`lang/relations` › "A relation's columns are its fields and its measures" is amended in place**, not joined by a
    new requirement, so subquery and CTE column names keep one definition. `(codex)`
19. **A stored text is compared with its stored query up to a one-to-one renaming of stages and stage columns.** A
    text stored before this change still converts to its stages, which name columns `_N`; a top-level set operation's
    `_2` stays the stored dataset's field until the dataset is saved from its text alone. Weighed: keeping a top-level
    set operation's stages minted and renaming only columns no output shows; exact comparison, with the
    stored-statements guarantee amended. `(user)`

## Risks / Trade-offs

- [A written name collides with something a raw-row stage passes through] → the CTE path already carries
  `ename AS j, job AS ename` (probe); the clash test of decision 13 is the same one. Task 2.1 re-probes each shape
  before the rule is switched on.
- [`_id` as a written column name] → not probed; `e._id` is a joined relation's row identity. Task 2.2 probes it and
  stops for a decision if it clashes.
- [An internal `key()` column reaches a message] → not found in the probes; tasks 1.5 and 3.3 test it and stop for a
  decision if one does.
- [Generated SQL text changes for statements with such operands] → rows do not; any test pinning that SQL is aligned
  with approval (task 1.1).
- [A stored text no longer equals its stored query] → compared up to generated names (decision 19);
  `tests/test_stored_statement_stores.py` loads a frozen store holding one.
- [Merge with DEV-2841] → it edits `slayer/lang/lower.py` near `_new_stage` and `materialized` without naming them, and
  its `lang/relations` says a CTE column is also read by the name a later JSON stage reads it by. Its task 4.1 sends
  more statements through the raw-row restating, whose `FROM` operands pass `_new_stage`; the naming rule then applies
  to them unchanged. Whichever merges second reconciles `lang/relations` and `lang/printer`.

## Migration Plan

No stored format changes. A stored statement keeps its stored stages (decision 19); a dataset saved from a top-level
set operation names its fields as the statement does (`job`, not `_2`) once saved from its text again.

## Open Questions

None.
