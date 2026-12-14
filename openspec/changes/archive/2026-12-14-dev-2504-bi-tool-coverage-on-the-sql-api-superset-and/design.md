## Context

See proposal.md for motivation. State of `main` this design starts from (2026-12-10, after DEV-2103):

- The wire routes in `slayer/facade/translator.py` (`route`, `is_catalog_only`); probes in `slayer/pg_facade/probes.py`;
  session state and `slayer.conformance` in `slayer/pg_facade/connection.py` and `slayer/facade/statements.py`.
- `slayer/facade/catalog_sql.py` serves `pg_catalog` / `information_schema` from an in-memory DuckDB: relations carry
  only some Postgres columns, `conkey` / `confkey` / `indkey` are text, `pg_constraint` is empty, `format_type` returns
  `typname`, `= ANY(<column>)` is rewritten to `FALSE`. `catalog.py` / `lang/catalog.py` drop `primary_key`.
- `slayer/lang/lower.py` uses a select item's SQL alias as its native alias (`settle_alias`), so an alias that is no
  identifier fails the native model's name rule (a pydantic `ValidationError`, SQLSTATE `XX000`).
- `slayer/core/enums.py` refuses `dow` / `weekday`; `slayer/core/syntax.py` refuses a format argument to `TO_DATE` /
  `TO_TIMESTAMP` and a multiplied interval.
- Captures (raw, verbatim) are in `tests/corpora/raw/`: Superset 6.1.0 over SQLAlchemy 1.4.54 + psycopg2, and Tableau
  Server 2023.1.20 over pgjdbc 42.7.4, both against the jaffle demo; the probe tooling that made them is beside them.
  The Superset capture holds runs made while probe-side workarounds (`tests/corpora/superset/capture_serve.py`) patched
  bugs 1–6 of the plan, so its statements are what Superset sends once those are fixed.

Principles that bind this change: `system.arc42.md` §3 items 4 (SQL as AST), 8 (one reader of Mode B), 9 (one writer
of result values), 10 (one typing), 13 (one SQL front end), 15 (one schema identity); `python.protocols.arc42.md`
item 1 (honest wire catalogs). No harness edit: the new `facade/*` groups attach through the `protocols` bucket's
`specs ['facade']`, `lang` and `queries` through their existing mappings.

## Goals / Non-Goals

**Goals:**
- Superset and Tableau connect, reflect and run every captured chart statement; the corpora pin it.
- One structural fix per failure class: the catalog emulation is Postgres's, result names are decoupled from native
  aliases, probes answer their qualified spellings, conversion raises only typed errors.

**Non-Goals:**
- `ossie-l3` on a connection: waits for Ossie's SQL binding (`wide_table_semantics.md` Appendix A.2); no issue filed.
- Session settings on Flight; `SET TimeZone` (DEV-2032); general format-string `to_date`; temp-table support;
  MEDIAN in Tableau (a Tableau 2023.1 dialect limitation, refused on real Postgres 16 too); a live Tableau e2e (the
  trial expires); a capture from a current Tableau (no licence key).
- Synthetic statements in the corpus fixtures: they hold captured traffic only.

## Decisions

1. **`ossie-l3` stays refused on the wire.** `(user)` Options: defer until Ossie defines a SQL binding / a SLayer
   table function now / each model as a wide relation. Ossie leaves the SQL binding to a future version and §9 binds
   every binding offered; a wide relation contradicts §6.1. No follow-up issue: SLayer supports it once Ossie adds it.
2. **Tableau corpus from a Tableau Server trial in Docker, captured by the agent; the corpus is a CI golden.** `(user)`
   Options: the user captures with Tableau Desktop / a corpus assembled from public material (not captured).
3. **The capture switch is test-side tooling** (`tests/corpora/`), not a `pg-serve` flag. `(default)` A flag would be
   a feature the issue does not ask for.
4. **Oracle per corpus entry.** `(user)` A data statement reading no measure: the same text run directly on the demo
   DuckDB over its tables. A data statement reading a measure, a probe, a catalog statement: pinned rows. A write:
   `25006`. A probe whose value is per connection (`pg_backend_pid()`) is checked as a clock entry; a no-op or empty
   statement is checked for its command or empty-query response. Each entry carries its oracle tag; a check confirms a differential entry reads no measure. `(codex)` An
   entry whose text DuckDB reads otherwise than Postgres is tagged pinned with the reason recorded; an entry reading
   the current time is checked for success and Describe types only; each entry is replayed with the protocol it was
   captured with and its row description must equal its `Describe`.
5. **The demo model is jaffle**, as the Metabase e2e uses. `(default)`
6. **Golden data frozen at 2026-12-10.** `(default)` The demo shifts its dates so `MAX(ordered_at)` is today; the
   goldens build it with "today" frozen at the capture date, in the demo build and in the engine's clock reads, so
   pinned rows and the captured date literals stay valid.
7. **Session defaults cover every top-level query setting but `name`.** `(user)` `name` names a statement, it is no
   preference.
8. **Session-default semantics.** `(default)` In-text wins per key (whole map for `variables`); values read as Postgres
   reads a setting; `variables` read by the one option grammar, at `SET` time `(codex)`; errors `22023`. `(codex)` One
   effective-settings merge — startup < `SET` < the statement's outermost `WITH` — feeds Parse, Bind, Describe,
   parameter typing and Execute; defaults reach the outermost query only; `RESET`, `RESET ALL` and `DISCARD ALL`
   restore startup values, as Postgres does and as `slayer.conformance` already behaves.
9. **Foreign keys only where the referenced columns are exactly the referenced dataset's declared primary key.**
   `(user)` Options: every relationship with a one side / every relationship. An FK claims a unique target; a declared
   key is the only claim the model makes. `MANY_TO_ONE` / `ONE_TO_ONE` held by the source, `ONE_TO_MANY` held by the
   target with `conrelid`/`confrelid` and `conkey`/`confkey` inverted `(codex)`, `MANY_TO_MANY` none. Each key column
   exactly once, no extras, columns ordered by the key `(codex)`. A dataset with a hidden or withheld key field has no
   PK and is referenced by no FK `(codex)`. Key metadata travels through the catalog snapshot (`CatalogField` /
   `FacadeField` gain it) `(codex)`.
   An FK is named `<relationship>_fkey` `(user)`: beside the `RELATIONSHIP` constraint of the relationship's own name,
   names stay unique per table, so `information_schema` readers joining `key_column_usage` by name see each key column
   once.
10. **The FK is an extra discovery object.** `(codex)` Ossie L2 §11.3 says a relationship is not a foreign key; it
    stays a `RELATIONSHIP` constraint on its source as before. An FK row is listed in addition, only where the model
    declares the key Postgres requires, so a tool reading keys gets the join a declared key supports. No Ossie claim
    changes.
11. **Every Postgres-wire door lists the keys** (`pg_constraint`, `pg_index` + index `pg_class` rows,
    `information_schema` `table_constraints` / `key_column_usage` / `referential_constraints` /
    `constraint_column_usage`). `(default)` pgjdbc, SQLAlchemy and Metabase each read a different subset.
12. **Flight serves the same keys** (`GetPrimaryKeys`, `GetImportedKeys`, `GetExportedKeys`, `GetCrossReference`).
    `(user)`
13. **The corpora were captured during planning.** `(user)`
14. **The Metabase e2e gains an implicit-join case through an FK.** `(user)`
15. **Literal-only ISO `TO_DATE` / `TO_TIMESTAMP` read as literals.** `(user)` Options: general format-string parsing
    (DEV-2120 rejected it: no portable form) / keep refusing (breaks every Superset time filter). Carve-out in
    `queries/scalar-functions`. `(codex)` A malformed literal fails as the cast; a NULL or non-literal first argument
    or another format keeps the refusal; a placeholder bound to a string counts as a literal (binding precedes
    lowering).
16. **`dow` takes Postgres's numbering (Sunday 0) in all of Mode B; `weekday` stays refused.** `(user)` SLayer SQL
    presents as PostgreSQL 14 and reads its spellings; `dow` has one meaning there. Emitted as `day_of_week % 7`.
    `(codex)` Distinct from `day_of_week` (ISO, unchanged); zoned values read the query zone's wall clock (principle
    12); NULL gives NULL. A model's custom aggregation named `dow` still wins, as for `to_date`.
17. **A top-level `*` under `slayer` is read as its explicit list: fields, then measure columns.** `(user)` Options:
    keep the field-only star (Tableau, which discovers columns by `SELECT * … WHERE 1=0`, then sees no measure).
    Ossie §7.1: `*` includes measures. `ossie-l2` keeps its refusal.
18. **Star ≡ explicit list, including its grouping.** `(user)` Over a relation with measures a top-level `SELECT *`
    is grouped by every listed field, so field tuples that repeat collapse. Option rejected: a per-record evaluation
    grouping by row identity — a second evaluation rule for a shape no BI tool runs for data. `(codex)` `DISTINCT *`,
    a set operation's branches, joined `*`, CTE `*` and `LIMIT 0` follow from the explicit list.
19. **The Tableau corpus is from Tableau Server 2023.1.20**, the version recorded in the fixture and docs. `(user)`
    Tableau removed the keyless trial in 2023.3; a current capture needs a licence key, which the user does not have.
20. **Existing tests aligned with the plan.** `(user)` Files and changes in tasks §9.
21. **Structural fixes.** `(default; structural bias)` The `pg_catalog` emulation serves Postgres 14's columns,
    types, arrays and functions, ending the per-tool missing-column cycle (`python.protocols` 1). `lang` gives every
    select item whose SQL alias is not a valid native name, or clashes with another alias or a stage, a fresh
    native alias, and keeps the SQL alias only as the result name `(user)`: a valid alias that clashes with nothing
    stays the native alias, so native queries keep round-tripping through SLayer SQL; an alias is never re-read as an
    expression (principle 8).
    Probes answer their `pg_catalog.`-qualified spellings. Conversion raises only `SlayerError` subclasses, so the
    SQLSTATE table types every refusal (principle 13).
22. **Defaults for the remaining spellings and statements.** `(default)` `epoch` follows Postgres (seconds, fraction
    kept, a date as midnight); `<numeric> * INTERVAL` reads as `date_add`; temp-table statements are writes (`25006`);
    extended-protocol `EmptyQueryResponse`; `server_version_num` `140000`; `pg_backend_pid()` a probe.
23. **Spec attachment.** `(default)` New groups `facade/session-settings` and `facade/bi-corpora` fall under the
    `protocols` bucket's `facade` mapping.
24. **The Superset e2e path gate** covers `slayer/pg_facade/**`, `slayer/facade/**`, `slayer/lang/**`,
    `slayer/core/syntax.py`, `slayer/core/enums.py`, `slayer/core/errors.py`, `slayer/engine/slayer_sql.py`, the corpus
    fixtures, its tests and its workflow. `(default)`, additions `(codex)`
25. **rejected (codex):** synthetic corpus rows for alias collisions, session defaults and `ossie-l2` star refusal —
    the corpora are captured traffic; those cases are spec scenarios with their own tests.

## Risks / Trade-offs

- [A top-level `SELECT *` over a relation with measures becomes a grouped query and can collapse repeated field
  tuples] → documented in the upgrade note; BI tools send it for discovery (`WHERE 1=0`, `LIMIT 0`) and Custom SQL
  wrapping, where the explicit-list meaning is the bare-measure meaning they already get.
- [DuckDB reads some Postgres text differently from Postgres] → those corpus entries are pinned with the reason.
- [Serving Postgres 14's full catalog columns in DuckDB needs array types and Postgres function behaviour] → the
  catalog goldens pin results, not only success; driver queries from both corpora and the Metabase corpus run.
- [Tableau 2023.1's SQL may differ from current Tableau] → version recorded; the capture recipe in `tests/corpora/`
  re-captures with a licence key.
- [`dow` now has a meaning a MySQL user might not expect] → the error for `weekday` names both conventions; docs state
  `dow` is Postgres's.
- [Metabase's sync now sees FKs and may send implicit joins in more places] → the Metabase e2e and its corpus golden
  stay in local test scope; a new e2e case exercises the implicit join.

## Migration Plan

No stored data changes. Rollback is reverting the change. User-visible: a top-level `SELECT *` returns measure
columns under `slayer`; tools list primary and foreign keys; both in the upgrade note.
