## Why

A `{name}` placeholder in a model's SQL, filters or a column's SQL reaches the database as text when the query gives no value and the model gives no default. Quoted, it is compared as text and the caller gets a wrong answer with no error (a count of 0, every joined region `null`); bare, the database itself fails. A saved measure missing a value is refused with the "Undefined variable" error; Mode-A text must behave the same, on every surface.

## What Changes

- **BREAKING** A model's Mode-A text binds on every execution, with or without variables in play. The documented "variable-free executions treat braces as literals" exemption is removed: a `{name}` placeholder with no value from the query's variables or the model's defaults is refused with the undefined-variable error, which also points at `{{` / `}}` for literal braces.
- A missing value refuses exactly the reads of the text that needs it: a model's `sql` and `filters` whenever the query reads the model's rows (the population or any model reached through a relationship), a column's `sql` or `filter` only when the query reads that column, directly or through a derived column. A model or column the query does not read never refuses it.
- In Mode-A text, only a `{identifier}` brace pair is a placeholder; `{{` / `}}` are literal braces, and any other brace text (`'{"a": 1}'`, `'{a,b}'`, `'{1,2,3}'`, `'{}'`, a DuckDB `{'a': 1}`, `'{bad-name}'`) is literal SQL, passed to the database verbatim. Inspection, save validation and execution classify brace text by this one rule. Mode-B text is unchanged.
- Saved measure formulas keep their current binding behaviour.
- GraphQL: a related model's variable with no value now gets the engine's refusal (`BAD_QUERY`) instead of rows compared as text; a root model's variable that only a column uses becomes an optional field of the `variables` input, and an unnameable one leaves out that column instead of the whole model.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/variables`: Mode-A lexing of brace text; a Mode-A placeholder with no value is refused when its text is read.
- `graphql/requests`: a related model's variable with no value gets the engine's refusal.
- `graphql/schema`: a column-only variable is an optional root input field, and an unnameable one skips that column only.

## Impact

- `slayer/ir/variables.py` (`substitute_dataset_sql_surfaces`), `slayer/sql/mode_a_variables.py`, `slayer/core/query.py` (the Mode-A lexer), `slayer/engine/plan.py` (`bind_dataset`, `bind_read_datasets`), `slayer/engine/binding.py` (`_check_evaluable`), `slayer/sql/generator.py` (`_emit_relation`), `slayer/engine/field_dependency.py`, `slayer/engine/query_engine.py`, `slayer/graphql/catalog.py`.
- REST `POST /query` answers HTTP 400 instead of 200 or a database error for these queries; MCP and GraphQL get the same refusal.
- Stored models relying on a variable-free `'{identifier}'` literal must write it as `{{identifier}}`.
- Docs: `docs/concepts/datasets.md`, `docs/concepts/references.md`, `docs/examples/14_variable_substitution/`.
- Coordinated with DEV-2681 (saved and query-extension measures, the GraphQL demand split by surface kind).
