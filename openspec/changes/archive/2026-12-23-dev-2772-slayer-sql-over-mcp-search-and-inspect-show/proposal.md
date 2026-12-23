## Why

An agent writing SLayer SQL through MCP hits three walls (reproduced on 2.5.0, scott fixture: datasource `query`,
semantic model `scott_model`):

- `search` and `inspect` show `query.emp` and `query.emp.sum_sal`, but `FROM query.emp` is refused with
  `no relation 'query.emp'` on MCP, REST, the CLI and Python, while `pg-serve` and Flight SQL accept it. `inspect` of a
  dataset never names its semantic model. The tools cannot teach the name a statement needs.
- An engine refusal answers a statement with advice for a JSON query — "Add a single time_dimensions entry, or set
  main_time_dimension", "Add it to dimensions/time_dimensions", "at metric 'emp.sum_sal_sal' … add the row-level
  reference to the query dimensions" — about 52 query-time sites, plus about 10 conditional ones, with locations
  naming minted native names.
- A statement cannot take a text variable: `'{j}'` is read verbatim, and an unquoted `{j}` holding text is refused with
  advice to quote it, while `help:queries` says quoted text binds (also DEV-2731).

## What Changes

- Every SQL door reads `<datasource>.<dataset>`: the shared statement catalog lists one alias model per datasource,
  so the ids `search` and `inspect` show work in `FROM`, `DESCRIBE` and as column qualifiers, `query.time_spine`
  included. A semantic model of the same name is still read first, and a dataset it does not hold is read through the
  alias. Aliases stay unadvertised; the wire's own earlier names (`public`, a datasource's `postgres_schema`) stay
  wire-only.
- `inspect` of a dataset shows the semantic model declaring it, on every inspect surface, whether or not the model
  carries instructions.
- An engine refusal of a statement names its place and its fix in SQL: the checker's advice and location become typed
  values, rendered as today's text for a native query and in SQL terms for a statement, whose items `lang` traces back
  as written. A native query's error text does not change.
- In a statement, an unquoted `{name}` binds its value as a literal of its JSON type, as `$1` does: a JSON string is
  text (a numeric string included), a number or boolean itself, a list only in a list slot. A string literal stays
  verbatim. A string literal holding `{name}` for a passed variable carries a new warning. **BREAKING** (statements
  only): an unquoted `{name}` holding a numeric string now binds text, not a number.
- `help:sql`, `help:queries`, the `inspect` tool description and `docs/interfaces/slayer-sql.md` say which names
  `FROM` takes, how a statement spells a text variable, and that a look-back window still reads rows `WHERE` excludes.
- `architecture/system.arc42.md` §3 gains principle 17, "Errors speak the query's language", enforced by a law test.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `lang/relations`: a relation is also named through its datasource.
- `lang/entry-point`: a refusal of a statement names its place and its fix in SQL.
- `lang/statements`: variable placeholders bind as literals of their value's type; a quoted look-alike warns.
- `facade/statements`: the earlier wire schema names are `public` and `postgres_schema`; the datasource name is read
  by every door, model first, then per dataset.
- `models/semantic-model-documents`: `inspect` of a dataset shows the semantic model declaring it.

## Impact

- `slayer/engine/slayer_sql.py` (catalog aliases, re-rendering refusals, statement-variable marking),
  `slayer/facade/catalog.py` and `slayer/facade/statements.py` (alias split), `slayer/lang/` (alias resolution,
  provenance, the SQL renderer, placeholder handling, the warning), `slayer/core/errors.py` (typed remedies and
  locations), `slayer/engine/elaborate_env.py` and the other raise sites the survey lists, the engine's variable
  binding (`slayer/ir/variables.py`, `slayer/core/syntax.py`), `slayer/inspect/service.py`, `slayer/core/warnings.py`.
- Help topics `07_queries.md` and `08_sql.md`, the MCP `inspect` description, `docs/interfaces/slayer-sql.md`.
- `architecture/system.arc42.md` (principle 17). No model or view change: `engine -> lang` exists.
- Tests: `tests/_slayer_sql_surfaces.py` (the text-variable case, DEV-2731's strict xfail removed) and its users;
  a new law test; error, catalog, inspect and variable tests across MCP, REST, the CLI, Python, the Postgres wire and
  Flight SQL. Native error goldens stay unchanged.
- Fixes DEV-2731 too.
