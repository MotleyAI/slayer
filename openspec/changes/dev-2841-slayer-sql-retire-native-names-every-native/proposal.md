## Why

`WITH (native_names = TRUE)` gives a SLayer SQL statement a second reading, and the printer needs it for about one
query in ten. The cause is structural: the statement converter keeps its own closed list of what a name may be and
guesses from syntax whether an expression aggregates, and both drift from the engine. The flag bypasses the drift;
DEV-2573, DEV-2571 and DEV-2938 are the same drift seen elsewhere.

## What Changes

- **One reading.** `FROM` decides only whether it *captures* a name. Every other name is passed as written to the
  engine, which reads or refuses it. The converter's list of "native fallback" readings is removed.
- **One question to the engine** replaces the syntax guess for "does this expression aggregate": a passed-through
  name, a model aggregation named like a scalar function or cast, a stored metric that is a window over an aggregate.
- **BREAKING** A plain aggregate reads the rows of `FROM` in a single-relation `FROM` as it does in a join. Over a
  to-one path it runs once per `FROM` row, warned when duplicate-sensitive; over a to-many path it is refused, with
  the fix. Today a single-relation `FROM` counts each reached row once. `AGG(…)` keeps that meaning.
- A select alias is readable anywhere in its `SELECT`; a CTE is a dataset for the rest of the statement.
- `{name}` is a parameter and nothing else: a concatenation of string literals and parameters is one literal, a
  parameter may stand where a date unit stands, and an `IN` list holding parameters stays an `IN` list.
- `WITH (ontology = …)` is accepted on its own.
- `native_names` is deprecated: accepted until 3.0, without effect, with a warning naming each construct of the
  statement it used to read differently and that construct's explicit spelling. Its code path is removed.
- The printer never writes `native_names`. It prints each aggregation call as `AGG(<call>)`, a one-reference metric
  bare, an in-string placeholder as parameters, and, given a catalog, writes out a name `FROM` would capture.
- `system.arc42.md` Principle 13 states capture, with a law test.
- The SQL flavour's `help:sql_queries` teaches one rule for aggregates that read another dataset.
- The round-trip harvest reports only real gaps: it compares against the JSON-reloaded query, and the nightly job
  keeps every shard's report.

Built on main after PRs #881 (DEV-2914), #886 (DEV-2913) and #887 (DEV-2916) merge. It changes three behaviours of
theirs, listed in design.md.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `lang/relations`: names resolve by capture; a select alias in every clause; a CTE as a dataset.
- `lang/measures`: a plain aggregate reads the rows of `FROM`, paths included; the warning covers a path.
- `lang/conformance`: which native expressions `slayer` accepts, and how it tells an aggregate.
- `lang/statements`: `{name}` as a parameter in concatenations, date units and `IN` lists; no second reading.
- `lang/extensions`: `ontology` on its own; `native_names` deprecated; its requirement removed.
- `lang/printer`: the canonical form, the optional catalog, the round-trip law's exceptions.
- `ontologies/concept-queries`: the statement form of a concept query.
- `facade/session-settings`: `slayer.native_names` deprecated.

## Impact

- Code: `slayer/lang` (`bind.py`, `lower.py`, `scope.py`, `staged_joins.py`, `options.py`, `printer.py`,
  `catalog.py`, `native.py`), `slayer/engine/slayer_sql.py` and the binding it asks, `slayer/core/syntax.py`,
  `slayer/inspect/learnings.py`, `slayer/facade/statements.py`.
- Docs and agent surface: `docs/interfaces/slayer-sql.md`, `docs/interfaces/pg-facade.md`,
  `docs/concepts/ontologies.md`, `slayer/help/content/sql/00_sql_queries.md`,
  `slayer/help/content/json/08_sql_queries.md`.
- Architecture: `architecture/system.arc42.md` Principle 13; no model change.
- Tests and CI: `tests/_slayer_sql_harvest.py`, `tests/_slayer_sql_roundtrip.py`, two call-counting fixtures,
  `.github/workflows/slayer-sql-harvest.yml`.
- Tracker: closes DEV-2573, DEV-2571 and DEV-2938 (duplicates of DEV-2841). DEV-2570, DEV-2945 and DEV-2961 stay open.
