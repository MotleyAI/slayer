## Why

SLayer has no SQL door with Ossie Layer 2 semantics (the Relational Query Interface,
`tests/fixtures/ossie_corpus/core-spec/relational_semantics.md`): no `AGG(m)`, no measure columns, no
`TO MEASURE`. Layer 2 compliance (DEV-2500) needs a language front end first; this change builds it and
runs every statement over one relation.

## What Changes

- **SLayer SQL**, a SQL statement language whose every statement converts to a `SlayerQuery` (or a list of
  stages) and runs through the engine unchanged. Python entry point `execute_slayer_sql`; MCP, REST, CLI and
  the SQL facades are untouched.
- **The whole statement grammar is read now** (CTEs, subqueries, joins, grouping sets, set operators). A
  statement whose lowering belongs to a later change is refused with a typed error naming the construct.
- **Measure columns.** A dataset metric is a measure column of its relation, evaluated by `AGG(m)`, defined
  in a subquery by `<aggregate> TO MEASURE AS name`, and carried unevaluated through subqueries and CTEs.
- **Two conformances.** `slayer` (the default) answers every Layer 2 query with Layer 2's meaning and also
  any statement with a single SLayer meaning, including forms Layer 2 rejects. `ossie-l2` accepts Layer 2
  queries only and applies every rejection of §4 and §7.
- **Upstream's query cases are vendored** (`compliance/query/*.ost`) and run on SQLite and DuckDB over the
  scott data: `a01`–`a08`, `a10`, `a13`, `a15` pass; the rest are strict expected failures.
- **Architecture.** New node `lang` (`slayer.lang`, imports only `core`); the statement grammar lives in
  `core.syntax`; principle 8 is reworded and principle 13 added in `architecture/system.arc42.md`.
- **Docs.** A SLayer SQL page and the Python getting-started page.

Prerequisites, merged into the branch before implementation: DEV-2420 (dataset metrics as filter and order
key) and DEV-2463 (every dataset belongs to a semantic model).

## Capabilities

### New Capabilities

- `lang/statements`: the statement forms SLayer SQL reads, contextual keywords, and the typed refusal of
  forms whose lowering comes later.
- `lang/relations`: how a statement names a relation, what its columns are, and how names resolve.
- `lang/measures`: the measure type in both conformances — `AGG`, propagation through subqueries, measure
  definitions, and the refusals that hold everywhere.
- `lang/conformance`: the two conformances, the default one's readings of forms Layer 2 rejects, and what
  `ossie-l2` refuses.
- `lang/query-results`: which rows a single-relation statement returns — raw or aggregated rows, subqueries,
  filters, ordering, limits.
- `lang/result-names`: the names and order of result columns.
- `lang/entry-point`: `execute_slayer_sql` and its arguments.
- `lang/compliance-cases`: upstream's Layer 2 query cases as vendored and run by this change.

### Modified Capabilities

None. `queries/ossie-l3-binding` › The conformance is chosen beside the query already refuses any value but
`slayer` and `ossie-l3` on the query surfaces, which covers `ossie-l2` there. `compatibility/ossie-compliance`
keeps Layer 2 out of the Tier-1 gate until DEV-2400.

## Impact

- **Code:** `slayer/core/syntax.py` (statement grammar and tree), new package `slayer/lang/`,
  `slayer/engine/query_engine.py` (entry point and the catalog resolver), `slayer/core/errors.py` (typed
  errors), `slayer/core/enums.py`.
- **Architecture harnesses:** `architecture/model.c4` (node `lang`, arrows `lang -> core`, `engine -> lang`),
  `architecture/system.arc42.md` §3 (principles 8 and 13), `architecture/index.yaml` (`lang` as a
  cross-cutting spec group touching `python.lang`, `python.core`, `python.engine`), regenerated diagrams.
- **Corpus and tests:** `scripts/ossie_schema_drift.py` manages `compliance/query/`;
  `tests/fixtures/ossie_corpus/` gains the case scripts; `tests/_ossie_case_scripts.py` and the gate harness
  read and run `executeExpand` cases.
- **Docs:** `docs/interfaces/slayer-sql.md` (new, in the `zensical.toml` nav), `docs/getting-started/python.md`.
- **Tracker:** DEV-2500, DEV-2400 and DEV-2503 descriptions follow the rulings in design.md.
