## Why

Agents know SQL far better than SLayer's JSON query DSL, and BI tools only speak SQL. SLayer
needs one SQL-shaped language that is a concrete syntax of `SlayerQuery`: every valid query
prints as SLayer SQL, every SLayer SQL statement converts to a valid `SlayerQuery` before
anything else runs, so the engine's semantics, RLS and cardinality guarantees apply unchanged.
This change builds that language layer; the facade moves onto it in DEV-2103.

## What Changes

- New package and node `slayer.lang`: a pyparsing statement grammar (`WITH` declarations,
  `SELECT`, `FROM`, `JOIN … ON`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT` / `OFFSET`,
  trailing `WITH (…)` settings) whose expression slots are verbatim Mode-B text.
- Converter SLayer SQL → `SlayerQuery | list[SlayerQuery]`: CTEs and `FROM (SELECT …) AS t` are
  stages; no `FROM` infers the population; `JOIN` declares query extensions; `IN (SELECT …)`
  becomes a stage plus a query-declared INNER join; GROUP BY / DISTINCT / measure presence decide
  grouped versus raw rows; dimension-versus-measure classification uses an injected resolver for
  saved-measure names.
- Printer `SlayerQuery | list[SlayerQuery]` → canonical SLayer SQL covering every query field
  (labels and metadata via `WITH (…)`, extensions via `WITH EXTEND`, inline models via
  `WITH MODEL`), with `convert(print(q)) == q` up to filter order and `date_range` ↔ its
  equivalent filter.
- SQL-style result-column naming function (alias, else canonical short name).
- `SlayerQuery` validation normalises empty lists to `None`.
- Python entry points: `engine.execute_slayer_sql(...)` and `slayer.lang.to_slayer_sql(...)`.
  MCP, REST and CLI are unchanged.

## Capabilities

### New Capabilities
- `lang/slayer-sql`: the SLayer SQL language — statement grammar, conversion to `SlayerQuery`,
  canonical printing and the round-trip contract, result naming, and the Python entry points.

### Modified Capabilities
(none — Mode-B grammar changes land in DEV-2101, query extensions and INNER semantics in
DEV-2102, facade behaviour in DEV-2103)

## Impact

- New: `slayer/lang/` (grammar, statement model, lowering, printer, naming, resolver protocol).
- `slayer/engine/query_engine.py`: `execute_slayer_sql` with a storage-backed resolver.
- `slayer/core/query.py`: empty-list normalisation.
- Architecture: `model.c4` node `lang` (arrows `lang → core`, `engine → lang`, `protocols →
  lang`), one new `system.arc42.md` §3 principle — both need explicit approval when landed.
- Docs: new SLayer SQL page in `docs/` with `zensical.toml` nav; Python getting-started.
- Dependency: `pyparsing` (added by DEV-2101).
- Blocked by DEV-2101 (Mode-B grammar, `core.syntax`) and DEV-2102 (`SlayerQuery.extensions`,
  INNER population semantics); both merge into this branch before implementation.
