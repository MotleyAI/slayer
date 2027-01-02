## Why

An error or warning on a SLayer SQL statement names a column of a subquery, CTE or set operation in `FROM` by a name
the front end generated (`e._5`, `u._17`, `e.My_Job_1`) instead of the name the statement wrote (`e.job`), in its
summary, its fix, its reason and a warning's join condition (DEV-2829). The lowering has two naming rules for the
stages it emits: a CTE body's stage keeps the statement's column names, while a joined subquery's stage and a set
operation's stage name every column `_N`, so the native query text itself reads `e._5` and every message repeats it.
System principle 17 and `lang/entry-point` already forbid it.

## What Changes

- **One naming rule for every stage the lowering emits.** Each column is named as the statement names it: a subquery
  or CTE column by its select name, a set operation's column by its first input's column name. A joined raw-row
  subquery, a joined CTE with `SELECT *` or carrying a measure, a nested subquery and a set operation (joined or alone,
  as a subquery or a CTE) all follow it.
- **A generated name only where the written one cannot be a stage column name**: two columns of one operand share a
  name, or a quoted name contains a dot. A quoted name with a space is kept as written (a CTE column `"My Job"` is
  `My_Job_1` today).
- **A column that still gets a generated name carries its written name as data**, and every message naming a field
  from its key shows the written name.
- **A warning's or an error's expression parts are respelled on the tree** by the front end, so a `repeated_rows`
  warning's condition reads `ON e.deptno = d.deptno`.
- Result column names, result rows and a native query's own messages do not change; a dataset saved again from a
  top-level set operation's text names its fields as the statement does.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `lang/relations`: "A relation's columns are its fields and its measures" gains the naming rule for the stage a
  subquery, a CTE or a set operation is converted to.
- `lang/set-operations`: "A set operation's columns are positional and typed once" — a set operation read in `FROM`
  is read by its first input's column names in its stage too.
- `lang/stored-statements`: a stored text and its stored query are compared up to a renaming of stages and stage
  columns.
- `lang/entry-point`: "A refusal of a statement names its place and its fix in SQL" names each field of the summary as
  the statement wrote it; "A statement's warnings name a statement part" covers a warning's join condition.

## Impact

- `slayer/lang/lower.py` (`_Joining._new_stage`, `Lowering.materialized`, `settle_alias`), `slayer/lang/remedies.py`
  (respelling of a warning's expression parts), `slayer/engine/slayer_sql.py`, `slayer/core/query.py`,
  `slayer/ir/prebound.py`, `slayer/engine/compile/stages.py`, `slayer/ir/source_bundle.py`, `slayer/engine/joined.py`
  (the written name of a generated column), `slayer/engine/slayer_sql.py` (`statement_mismatch`).
- The generated SQL of a statement with such an operand names its stage columns differently; its rows do not change.
- Element principles: system principles 8, 16 and 17; no `architecture/` file changes.
- Left open, each with its own issue: a prose summary echoing an expression over a column whose quoted name has a dot
  (DEV-2962); quotes in a displayed field name (DEV-2963).
- DEV-2841 (in flight) edits nearby code in `slayer/lang/lower.py` and specifies a CTE's column names in
  `lang/relations` and `lang/printer`; whichever merges second reconciles the text.
