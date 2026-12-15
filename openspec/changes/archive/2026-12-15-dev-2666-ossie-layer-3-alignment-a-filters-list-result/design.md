## Context

See proposal.md for the motivation. Current state:

- `slayer/engine/ossie_l3.py` judges the old shape (`_PARTS` has `filter`, one string), checks `E_NAME_COLLISION` at §8 row 9 on last-segment names (`_collisions`), and relabels the native result name→name (`_relabelled`, `_labels`). It renames a quoted alias to `ossie_alias_<n>` because native SLayer cannot spell one. A saved query run by name executes its stored stage directly (`submitted.stage`).
- `SlayerResponse` (`slayer/engine/query_engine.py`) and REST `QueryResponse` key rows by column name (`data`). `attributes` holds label and format by name. MCP, the CLI and both clients read these.
- Native SLayer canonicalizes `filters` to `filter` (`slayer/core/vocabulary.py` `QUERY_KEYS` and `REFINEMENT_KEYS`; `SlayerQuery.filter`, `FilterField`). `SlayerQuery`'s stored version is 22.
- The gate (`tests/_ossie_gate_suite.py`) declares every Layer 3 change as a DEV-2666 gap. `translate()` maps Ossie `filter` to native `filters`. JSON cases keep `expression` and `sql_name` uncompared (DEV-2662 decision 8).
- Upstream `rest/openapi.yaml` 0.1.0, at the vendored commit `772bcd4`, has no query endpoint (read by the DEV-2668 session): models CRUD, `/v1/validate` and `/config` only.

## Goals / Non-Goals

**Goals:**
- Every re-vendored wide-table case passes under `ossie-l3` on every Tier-1 database through the binding its script reads. The one exception is `a09_aliases` on SQL Server (DEV-2677).
- One native evaluation path for every admitted query, and one place that turns a native query type error into a decline.
- Native SLayer spells the filter part as Ossie does.

**Non-Goals:**
- The byte-exact §3.8.2 JSON object on any wire. SLayer's REST keeps SLayer's shape; an Ossie REST query endpoint would carry it (none upstream; DEV-2668 does not propose one).
- The SQL Server `ORDER BY` duplicate (error 169) of `a09_aliases` (DEV-2677).
- Positional native results. Native SLayer keeps results keyed by name, so a query giving two entries one alias stays refused under `slayer`.

## Decisions

1. **Both result bindings, chosen per run (user).** The alternative was declining every query with repeated SQL names (`E_UNSUPPORTED_QUERY`, which the README allows). It was rejected because the issue's acceptance requires `a23`–`a26` to pass. One response cannot carry both bindings: `e29` must collide under JSON, while `a26` must answer under SQL.
2. **`json` is the default (user).** Its rows stay keyed by name, so `data` and the renderers keep working, and its names match native keys (`customers.region`). `sql` is opt-in and positional.
3. **Declines are `QueryTypeError` only (user).**
   - A `QueryTypeError` (or subclass) raised by the native run, dry run or explain of an admitted query becomes `OssieQueryError(E_UNSUPPORTED_QUERY)`. Its message names the native error, which is chained as the cause.
   - Every other error propagates unchanged.
   - Rejected: wrapping every `SlayerError`. That would relabel operational errors (`MissingDriverError`, `DatasourceFieldError`, …) as declines of the query.
   - `FieldExpressionError` stays uncoded.
4. **Native `filters` is canonical (user).**
   - `filter` becomes the deprecated alias, until 3.0, following the existing deprecated-input machinery reversed: converted on fresh input with one `FutureWarning` and one `deprecated_input` warning per document; a deprecated Python property and constructor keyword, declared deprecated to type checkers; silent on stored input.
   - Both spellings in one object are refused.
   - The Python attribute rename runs through the `trmv:rename-move` procedure.
   - Rejected: keeping `filter` canonical with `filters` silently accepted, which gives two permanent spellings. Also rejected: a separate issue, which would leave the superset claim leaning on an alias already scheduled for removal.
5. **Duplicate-alias cases under the default conformance are a declared refusal (user, approved narrowing).** `a24_duplicate_names_across_branches` and `a26_duplicate_names_across_branches` raise `DuplicateMetricNameError` under `slayer`; their strict cells pass. `docs/interfaces/ossie-layer-3.md` caveats the superset claim.
6. **SLayer's REST keeps its shape (user, option γ).**
   - JSON binding: `columns` (names), `data` (rows by name) and `result_columns`.
   - SQL binding: `columns` (repeating), `rows` (positional) and `data: []`.
   - Rejected: forking `/query`'s response model by conformance (α), and a SLayer-invented `/ossie-l3/query` vendor path (δ).
7. **`a09_aliases` on SQL Server moves to DEV-2677 (user).** Its strict and default cells name DEV-2677.
8. **Stored queries write `filters` (default).** `SlayerQuery` goes to version 23, with a silent migration. The format-freeze corpus and the per-file goldens change only in the stored query's version stamp and fingerprint. A separate v22 fixture holding a stored `filter` proves the migration, and a v23 fixture proves the round trip (codex).
9. **The selector is named `result_binding`, with values `json` and `sql` (default).** It sits beside `conformance` on every strict surface: engine, client `query`/`sql`/`explain` and their sync twins, REST URL parameter, MCP wrapper argument, and CLI `--result-binding`. It is refused under `slayer`, and any other value is refused before the query is read.
10. **Each `filters` entry is judged at row 1 before the count at row 2 (default).** §8 orders malformed before deferred, and every entry is part of the query as submitted.
11. **The JSON `name` and the SQL name take the alias without its quotes (default).** §3.8.2 requires names unique "both as strings and after identifier normalization". The string check only matters if quotes are removed (`foo` and `"foo"`), so the spec decides this.
12. **One pipeline for the JSON collision (codex).**
    - Rows 1–17 are judged, the native query is evaluated once (a `QueryTypeError` becomes row 18), and only a successful evaluation is checked for JSON-name collisions.
    - Under `dry_run` and `explain`, "evaluated" means the compile those modes run.
    - Rejected: checking after a dry compile only. `ServerVersionError` is raised while rendering against the probed server profile (`slayer/sql/dialects/base.py` `require_version`, `clickhouse.py` `time_of_day_refusal`), and an unknown version passes, so a dry compile can miss a decline the real run raises.
    - The cost is running a query that then fails on naming.
13. **Every admitted query is evaluated from its judged entries under positional internal aliases, and relabelled by position (default; codex).**
    - This covers fresh, Python-built, saved and refined queries alike. The saved stage is no longer executed directly.
    - It removes the `ossie_alias_<n>` renaming, `_labels` and the name→name relabel: one path instead of three.
    - Structural cause: the strict binding's column names were entangled with native result keys.
14. **Strict per-column metadata lives only in `result_columns` (default; codex).** Each entry carries name, expression, SQL name, label and format, in column order. `attributes` is empty under `ossie-l3`, and renderers read formats by position. Repeated SQL names never lose a format.
15. **`SlayerResponse` itself carries `rows` and `result_columns` (codex).** Both clients map them. REST `QueryResponse` gains the same members.
16. **A Python query object with the deprecated `filter` is malformed under strict (default; rejected part of a codex finding).** The existing rule refuses deprecated input forms under `ossie-l3`. Codex proposed converting first, which would admit a non-Ossie input form. A stored saved query migrates on load, so it is judged as `filters`.
17. **JSON-binding test depth (codex).** Unit tests cover:
    - a quoted dataset or field name in `expression` (no corpus case has one), and `sql_name`;
    - column order and every row key;
    - normalization and string-equality collisions;
    - `e30`, `e31`, and a collision together with a decline;
    - all of these through the embedded engine and REST.
18. **The stale `a16_shared_dimensions_stores` "until DEV-2388" exception is dropped (default).** The case passes (`CASE_STATES`).
19. **The facade's refusal of `ossie-l3` says "no SQL query representation" (default).** Ossie now has a SQL *result* binding but still no SQL query syntax.

Architecture:
- The change edits `python.engine` (strict binding, response), `python.core` (errors, query, vocabulary), `python.storage` (migration) and the surfaces bucket.
- It adds no import edge across nodes: every module already imports `slayer.core.errors`. There is no model or arc42 edit.
- Applicable principles:
  - system §3 5 (async-first);
  - 6 (Pydantic, no dataclasses);
  - 9 (one writer of result values: positional rows go through the same encoder as keyed rows);
  - 14 (carriers hold: a query object is judged by what it carries);
  - engine P8 (a stored deprecated spelling upgrades on load).

## Risks / Trade-offs

- [The strict result's keys and shape change for current strict users] → The strict binding tracks the newest Ossie version by design. Docs and the release notes state the change; `result_binding="sql"` restores the last-segment names.
- [Deprecating `filter` touches every doc, example, notebook and the agent surface] → Old input keeps working with a warning until 3.0; notebooks are re-run.
- [A colliding JSON query runs once before failing] → It runs only for queries that will error; dry runs and explains only compile.
- [DEV-2662's open delta to `models/semantic-model-documents` and `compatibility/ossie-compliance` is not archived yet] → This change's MODIFIED blocks are written on DEV-2662's text. Archive DEV-2662 first, then re-run `openspec validate --strict` on this change before its archive.
- [Upstream moves Layer 3 again before 0.3.0] → DEV-2669 re-pins to the release tag; the gate surfaces each difference as a failure.
