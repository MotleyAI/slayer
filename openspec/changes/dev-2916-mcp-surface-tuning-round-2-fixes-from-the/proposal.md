## Why

The re-runs of the SQL-flavour MCP surface after round 1 (slayer-evals profile `slayer-sql`, tune split: run B
`20261229-152233`, Haiku 5.5; run C `20261229-161619`, Opus 5.5) still show agents losing calls to refusals that name
no usable fix, to errors and warnings worded in SLayer's internal terms, and to JSON warnings with no sentence. This
round fixes those in the statement language, on every door, and closes the class with a wider principle 17.

## What Changes

- An unqualified `<list>.value` in a statement reads the list's elements as the dataset-qualified path already does
  (`slayer` conformance); every list fix keeps naming `CROSS JOIN UNNEST`.
- A member read off an `UNNEST` alias (`e.value`) is refused with a fix naming the alias as the element.
- Arguments after a relation name in `FROM` (`FROM bench.tier_revenue(tier = 'gold')`) and an undefined `{variable}`
  are refused with a fix naming the `WITH (variables = (…))` setting; the SQL flavour's `inspect` and help show that
  spelling.
- Any statement keyword but `with` is an alias after an explicit `AS`; where a keyword-named alias is still refused
  bare, the refusal names its quoted form.
- A select alias in a window's `PARTITION BY` or `PARTITION BY EXCLUDING` is refused naming the expression to repeat.
- A statement's errors carry no "Mode A" / "Mode B"; the `date_trunc` unit refusal lists the datasource's granularities.
- Every warning of a statement that carries a place names a statement part; an MCP JSON reply's warnings carry their
  sentence and no null or empty field.
- System principle 17 covers warnings and internal terms; its law tests are extended.
- An `explain` reply is never cut: the row cap and the 20,000-character cap apply to data rows only.
- The SQL flavour's instructions carry the capability line by default; `--no-capability-list` turns it off.
- Compact `inspect` lists a query-backed dataset's variables in both flavours, and in the SQL flavour the statement
  that passes them.

## Capabilities

### New Capabilities

### Modified Capabilities
- `lang/relations`: `<list>.value` reads the elements; a member off an `UNNEST` alias; arguments after a relation name.
- `lang/statements`: a keyword after `AS`; a keyword-named alias refused bare; an undefined variable; a select alias in
  a window partition.
- `lang/entry-point`: no internal term in a statement's errors; a statement's warnings name a statement part; an
  explain plan is never cut.
- `mcp/query-tool`: a JSON reply's warnings carry their sentence and no empty field.
- `mcp/flavours`: the SQL flavour shows how a statement passes a variable and reads a list's elements; the
  capability list is on by default.
- `queries/variables`: the compact view reports a query-backed dataset's variables.
- `mcp/response-row-cap`: an explain plan and a dry run are never cut.

## Impact

`slayer/core/syntax.py` (aliases after `AS`, arguments after a relation, wording by language), `slayer/lang/scope.py`,
`slayer/lang/bind.py`, `slayer/lang/lower.py`, `slayer/lang/remedies.py`, `slayer/engine/slayer_sql.py` (warnings,
variables), `slayer/mcp/server.py` (JSON warnings), `slayer/inspect/dataset_render.py`,
`slayer/help/content/sql/00_sql_queries.md`, `architecture/system.arc42.md` §3.17,
`tests/test_law_errors_speak_query_language.py`, `docs/interfaces/slayer-sql.md`.
REST, CLI and Python-client warning shapes are unchanged. DEV-2914 edits `scope.py` and `bind.py` around the same
functions: whichever merges second merges main.
