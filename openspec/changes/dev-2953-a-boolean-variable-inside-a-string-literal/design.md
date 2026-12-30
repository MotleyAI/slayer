## Context

See proposal.md for motivation.

`value_text` in `slayer/core/syntax.py` writes a scalar variable value's text and spells a boolean with Python's `str`. Mode B expressions, SLayer SQL statements (`_bound_text`) and Mode-A text (`slayer/sql/mode_a_variables.py`) all read it, for a string literal's content, a bare slot and a list element. Numbers already have their JSON spelling there; the boolean is the only Python-specific one.

Two neighbours do not read it and stay as they are:

- A `date_range` bound (`slayer/ir/variables.py`) takes a string or a whole-number year and refuses a boolean.
- An aggregation template's quoted placeholder (`slayer/sql/sql_template.py`) binds a parsed expression, not a query variable, and refuses a boolean.

Principles that apply (`architecture/system.arc42.md` §3): 8, Mode B text is read and written only by `core.syntax`; 4, Mode-A text binds a literal node and is never spliced. No arc42 or model edit; no new capability.

## Goals / Non-Goals

**Goals:**

- One spelling of a boolean's text, `true` / `false`, wherever a variable is bound inside a string literal.

**Non-Goals:**

- A number's text (`10.0` gives `x10.0`) is neither specified nor pinned.
- `date_range` bounds and aggregation template parameters keep refusing a boolean.
- A SLayer SQL statement's quoted `'{n}'` stays text, with its look-alike warning; a statement binds a variable only unquoted, where a boolean is a boolean node.
- DEV-2841's change is not edited: its `lang/statements` scenario "Each kind of value in a concatenation" is written by reference to the native `'x{n}'` result and follows this fix.

## Decisions

1. **A boolean's text in a string literal is `true` / `false`.** Weighed: the JSON spelling, or refusing a boolean as a list is refused. Taken: the JSON spelling. It is what the query's own `variables` and SQL call the value, it matches the boolean-to-text cast of Postgres, DuckDB, BigQuery, Snowflake and ClickHouse, and queries that execute today keep executing. `(user)`
2. **The fix is in `value_text` alone.** Weighed: changing only the Mode B in-string path. Taken: the shared writer, so Mode B, SLayer SQL and Mode A cannot disagree. `(default)`
3. **A boolean in a bare slot or a list is also written `true` / `false`.** Weighed: a separate spelling for those positions. Taken: one spelling; it parses to the same boolean, so nothing observable changes there. `(default)`
4. **A number's text stays unspecified.** Weighed: pinning `x10` / `x10.0` in the new scenario. Taken: left out; the issue concerns booleans. `(default)`
5. **DEV-2841's change is not edited.** Its scenario is by reference and is not in the corpus on `main`. `(default)`
6. **The refusal for an unsupported value type names booleans among the accepted types.** No test: wording. `(default)`
7. **The Mode-A scenario runs on all four Mode-A surfaces** (`DatasetField.sql`, `DatasetField.filter`, model `sql`, model `filters`), since each is its own execution path. `(codex)`
8. **`date_range` bounds are named as outside this change** (Context, Non-Goals): they have their own reader, which refuses a boolean. `(codex)`
9. **`sql_template.py` is not changed.** `rejected (codex)`: it binds aggregation template parameters, not variables, and `literal_value` returns `None` for a boolean, which is refused, never spelled.
10. **No test pins the written spelling of a boolean in a bare slot, a list or a statement.** `rejected (codex)`: that spelling is parsed straight into a boolean node, so there is no behaviour to pin; the existing node-level tests stay.

## Risks / Trade-offs

- [A stored model or query that matched the text `True` / `False` returns different rows] → stated in the proposal and the docs sentence; the old spelling was never specified.
- [SQLite and MySQL cast a boolean to `1`, so `true` is not every database's own text] → the text is SLayer's, the same on every dialect.
