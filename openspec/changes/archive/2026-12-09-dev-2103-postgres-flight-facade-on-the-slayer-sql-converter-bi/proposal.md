## Why

The SQL API (Postgres wire) and Flight SQL translate SQL with a converter of their own, so a statement means one thing
there and another through `execute_slayer_sql`, and Layer 2's joins, subqueries and `AGG` never reach a BI tool. Ossie
Layer 2 also requires measures to be discoverable through standard metadata (C6, `relational_semantics.md` §11.1, §12),
which only a wire protocol can offer. This is the last open child of DEV-2500 before the Layer 2 claim.

## What Changes

- **One converter.** Every data statement a wire protocol receives is a SLayer SQL statement: `core.syntax` reads it,
  `lang` converts it, and it runs as `execute_slayer_sql` runs it. The wire code only routes (probes, catalog queries,
  `SET` / `SHOW` / transactions, splitting a multi-statement string). Joins of any kind, subqueries, CTEs,
  `SELECT DISTINCT`, `NULLS FIRST/LAST` and `LIMIT ALL` therefore work on the wire; nothing is silently dropped.
- **Grammar.** SLayer SQL gains the spellings BI tools send and it lacks: positional placeholders (`$N`, `?`),
  `timestamp with time zone '…'`, `FETCH FIRST n ROWS ONLY`, `OFFSET` before `LIMIT`, `TIMESTAMP_TRUNC(x, UNIT)`, and
  the `DESCRIBE <relation>` statement.
- **Bound parameters on both doors.** A bound value becomes a literal of the statement tree; no text is substituted.
  Flight SQL binds parameters too. Absorbs DEV-1498.
- **A connection selects its conformance**: `slayer.conformance` on the Postgres wire, a call header on Flight.
- **Discovery (§11).** One schema per model; a measure's reported type carries a `MEASURE` marker in `DESCRIBE`,
  `information_schema.columns` and Flight schemas; stored relationships are `RELATIONSHIP` table constraints; labels and
  descriptions are comments.
- An ordinary aggregate over a dataset metric (`SUM(sum_sal)`) is read as the native query reads it under `slayer`.
- A statement's output columns, with types, are known without reading a database.
- **BREAKING** The advertised schema of a relation is its model's name, no longer `public` / `postgres_schema` /
  the datasource. The old names keep resolving in statements.
- **BREAKING** `INFORMATION_SCHEMA.METRICS` and `INFORMATION_SCHEMA.DIMENSIONS`, the generated metric names
  (`<field>_<aggregation>`, `row_count`) and quoted dotted joined-dimension names are removed with the other remnants
  of the dbt Semantic Layer stand-in (driver capture stub, `environmentId` handling, the re-export shims in
  `slayer/flight/`, `docs/getting-started/flight-sql.md`). `information_schema.columns.column_kind` reads `FIELD` /
  `MEASURE`.
- **BREAKING** A `BETWEEN` on a time column is no longer lifted into `date_range`; an unaliased result column is named
  as SLayer SQL names it.

## Capabilities

### New Capabilities
- `facade/statements`: how a wire protocol routes a statement, runs a data statement as SLayer SQL, types its columns
  and reports its errors.
- `facade/parameters`: bound parameters on the Postgres wire and Flight SQL.
- `facade/conformance`: the connection setting that selects the conformance.
- `facade/discovery`: the relation catalog on the wire: schemas, columns and the measure marker, relationship
  constraints, comments.
- `lang/discovery`: the `DESCRIBE` statement and a statement's typed output columns.

### Modified Capabilities
- `lang/statements`: the grammar additions above.
- `lang/conformance`: an ordinary aggregate over a measure under each conformance; bound positional parameters.
- `lang/entry-point`: positional values; the wire protocols now take SLayer SQL.
- `facade/projection`: restated over SLayer SQL and the new catalog.
- `facade/time-filter-translation`: the `BETWEEN` lift is removed; time comparisons keep their SQL meaning.
- `facade/list-values`: restated without the generated metric names.
- `compatibility/ossie-compliance`: the measure-discovery claim condition closes.

## Impact

- Code: `slayer/facade/` (translator reduced to routing; catalog built from the relation catalog), `slayer/pg_facade/`,
  `slayer/flight/`, `slayer/core/syntax.py`, `slayer/lang/`, `slayer/engine/slayer_sql.py`.
- Architecture: `system.arc42.md` principle 13 becomes enforced; `model.c4` gains `protocols -> lang`;
  `index.yaml` adds `python.protocols` to the `lang` group's `touches`.
- Docs: `docs/interfaces/pg-facade.md` and `flight-sql.md` rewritten, each opening with a short how-to; a new
  getting-started page for both interfaces; `slayer-sql.md`, `ossie-compliance.md`, `docs/reference/cli.md`, an upgrade
  note; `docs/getting-started/flight-sql.md` deleted.
- BI tools re-sync after the upgrade and find their tables under the model's schema.
- DEV-2504 builds on this: BI corpora, the other session settings, foreign keys, the Layer 3 connection option.
