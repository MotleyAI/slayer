## Context

See proposal.md for the motivation. Current state:

- **The reading.** `slayer/core/syntax.py` `_DISTINCT_CALLS` maps `array_agg` to `collect`. `_dispatch_pending` applies the mapping, and `_spelled` records it as a non-Ossie spelling, which strict conformance refuses (`ossie_conformance._text_problem`). Plain `array_agg(x)` falls through to a lookup of a model's own aggregation. An `ORDER BY` inside a call's parentheses does not parse: the grammar knows `ORDER BY` only in windows and `WITHIN GROUP`.
- **Emission.** `collect` is emitted through `build_collect(value, element)`: the base `filtered_collect` emits `COALESCE(ARRAY_AGG(DISTINCT v ORDER BY v) FILTER (WHERE v IS NOT NULL), [])`, with overrides on DuckDB, Postgres, ClickHouse, BigQuery, Trino and Snowflake. The base default refuses.
- **FILTER.** `FILTER (WHERE p)` is lowered by masking the aggregated value (`slayer/sql/generator.py` ~3662). That is sound only for NULL-ignoring aggregates.
- **Importers.** `slayer/importers/aggregates.py` `_collect_ref` maps only `ARRAY_AGG(DISTINCT x)` to `collect`, and refuses every other `ARRAY_AGG`.
- **Export.** `slayer/storage/ossie_render.py` writes non-portable renderings as datasource-dialect entries, and refuses `collect` as SLayer-only.
- **Document overrides.** Documents carry digest-fingerprinted `SLAYER` payloads that hold SLayer's definition beside the core text: `field_payload` for fields, and `_metric_entry` / `MetricPayload` for dataset metrics. Export also writes a `MetricPayload` (`dataset` = the home dataset) on a model-scoped core metric, but no load path is shown to honour it.
- **Upgrades.** Stored upgrades run through the `slayer/storage/migrations.py` registry for `SlayerModel` (34), `SlayerQuery` (22) and `Memory`. A datasource-gated document upgrade has a precedent in DEV-2663's label copy (`label_copy.py`, `DatasourceConfig` version 5), which is unmerged here; this branch has `DatasourceConfig` version 4.
- **Probed facts**, on DuckDB 1.5.2, Postgres 16, Trino 483, ClickHouse 25.12, Snowflake and BigQuery:
  - DuckDB, Postgres and Trino: native `ARRAY_AGG` keeps NULL elements and gives NULL on no rows.
  - ClickHouse: `Nullable(Array)` is impossible (codes 386 and 43).
  - BigQuery: "Array cannot have a null element"; an ARRAY cannot be NULL either.
  - Snowflake:
    - `ARRAY_AGG(COALESCE(TO_VARIANT(x), PARSE_JSON('null')))` keeps a JSON null, guarded by `IFF(COUNT_IF(mask) = 0, NULL, …)`.
    - The driver returns JSON text, which `_json_list` (`snowflake.py:72`) decodes to `None` elements.
    - A SQL NULL inside an array renders as `undefined`, which is not JSON.
    - `ARRAY_COMPACT` drops JSON nulls.

Principles that apply:

- `system.arc42.md`:
  - P4: SQL is built as AST.
  - P8: one reader of Mode B.
  - P10: one typing.
  - P11: fail at save time; here a plan-time refusal, as `collect` refuses on SQLite.
- `semantics.arc42.md`:
  - Axiom 4: the home dataset, so duplicates are home rows, never fan-out.
  - P2: one library, extended never forked.
  - P4: Ossie superset; `ARRAY_AGG` is an extension Ossie leaves undefined.
- `python.sql`:
  - P2: quirks live only in `dialects/`.
  - P9: fail closed.
  - P14: emitted types are logical types.
- `python.storage`:
  - P3: versioned persistence.
  - 3.1: a load never writes.
  - 3.2: a library function yields to a model's own definition.
- `python.engine` P8: models persist verbatim.
- `python.importers` P1: importers preserve meaning.
- `python.core` P4: one key kind per meaning, so `ARRAY_AGG` is an aggregate key, not a new kind.

No arc42 or `.c4` edit is needed. The new spec `aggregations/array-agg` falls under the existing cross-cutting `aggregations` group in `architecture/index.yaml`.

## Goals / Non-Goals

**Goals:**
- One definition of `ARRAY_AGG`, with one SQL builder and per-dialect capability. No SQL name aliases a SLayer aggregate of another meaning.
- Every stored answer is unchanged across the upgrade; fresh text gets SQL's meaning.
- Ships in the same release as DEV-2452's stored-format migration, which records "redefined in DEV-2499, stored text upgraded to collect(x) in the same release's migration".

**Non-Goals:**
- A windowed `ARRAY_AGG` (`OVER`): refused.
- `ARRAY_AGG` on ClickHouse and BigQuery: refused. They cannot hold its value.
- `IGNORE NULLS`, `LIMIT` or other vendor modifiers inside the call.
- Changes to `collect`.
- Proposing `ARRAY_AGG` to upstream Ossie (decision 6).

## Decisions

1. **Every reading changes together (default).** Native text, a document's `sql` / `OSSIE_SQL_2026`, and `ANSI_SQL` entries share the one Mode B reader (system P8), and the library is extended, never forked (semantics P2). A reading that depended on where the text came from would fork the library.
2. **SQL's meaning ships now; stored definitions are upgraded to `collect(x)`; fresh input takes the new meaning (user).** This goes against DEV-2280's "only 2.0 changes the meaning of accepted input" for fresh text, so the change is release-noted. DEV-2664 changed `GREATEST` / `LEAST` in 2.x with a release note.
   - **Rejected:** deprecate in 2.x and switch in 3.0. It leaves the Ossie-document misreading in place throughout 2.x, and document authors cannot act on the warning without leaving portable SQL.
3. **The full SQL form: plain, `DISTINCT` and in-call `ORDER BY` (user).** Importers map to the exact form.
   - **Rejected:** DISTINCT only. It leaves the most common SQL spelling as a custom-aggregation lookup.
4. **ClickHouse and BigQuery refuse with a typed error naming `collect(x)` (user).**
   - **Rejected:** ClickHouse returning `[]` for a cell with no input rows, a silent divergence from SQL's value.
   - **Not offered:** BigQuery's JSON-typed result. It breaks one typing (system P10), and the list functions could not read it.
5. **This ruling replaces DEV-2452's earlier "B, I'll fix it later" (user).** DEV-2452 drops its ARRAY_AGG item, and the rewrite rides on its release.
6. **No upstream proposal (user).** `ARRAY_AGG` stays a documented SLayer dialect extension.
7. **A stored document's core text is never touched (default).** The `collect(x)` reading lives in the entity's `SLAYER` entry. This follows DEV-2452's acceptance ("unchanged in every Ossie-defined key"), and other Ossie tools keep the author's text and meaning.
   - The payloads are the existing digest-fingerprinted ones: `FieldPayload.field.expression` for fields, and `MetricPayload` for dataset and model-scoped core metrics.
   - The load path honouring a model-scoped `MetricPayload` override is added, in the frozen `{dataset, metric}` shape (payload version 4), never in the semantic-model payload's `metrics`.
   - Payloads are written minimally, with no default-valued keys (DEV-2452 decision 11). The fingerprint is DEV-2452's version 2 once that lands, and version-1 fingerprints still verify.
   - Text already inside `SLAYER` (`source_queries`, SLAYER-held metrics, `ModelMetricContent`) is SLayer's own and is rewritten in place. (default; codex)
8. **The document upgrade is gated on the datasource's stored version (default; codex).** Ossie documents carry no per-document marker, and content cannot tell an old `ARRAY_AGG` from a new one; DEV-2663's label copy is the precedent.
   - The version stamped is the next `DatasourceConfig` version after main's at implement time: 6 if DEV-2663 has merged, otherwise the next free number, with the DEV-2663 session told to renumber; whichever merges second takes the next.
   - The gate is exactly "below this upgrade's version", so nothing upgrades twice.
9. **`slayer storage upgrade` and the first write to the datasource's documents persist the document upgrade and stamp the datasource version (default; corrected in review).** This follows the label copy (DEV-2663): a document saved or imported before the stamp is fresh input, and the version gate cannot tell it from a stored one.
   - An ordinary save stores the current form of only the entities it edits. An edited entity whose expression is unchanged keeps its override; a changed expression is fresh input. A datasource config save never stamps.
   - Until the upgrade runs, each load upgrades in memory and warns.
   - **Rejected:** persisting only at `slayer storage upgrade`. A save or import before it would be read back with `collect`'s meaning.
10. **Native stored text is upgraded through the migrations registry by one shared recursive rewrite (default; codex).** New `SlayerModel`, `SlayerQuery` and `Memory` versions. The rewrite covers fields, metrics, filters, `source_queries` stages, every stage of a saved query, and memory queries. Fresh input and input without a version are never rewritten. Custom aggregation formulas are SQL templates the database runs as written, so their `ARRAY_AGG` already has the database's meaning; they are not rewritten. (user)
11. **`ARRAY_AGG` is its own built-in aggregation (default; structural).**
    - **Parse.** `AggCall` gains `distinct` and `order` (a tuple of ordered keys with direction and NULL placement). The grammar accepts `ORDER BY` inside the parentheses for `array_agg` only. Canonical rendering, naming, binding and importer output go through these nodes. (codex)
    - **Registries.** It is registered as a built-in list-valued aggregation whose empty value is NULL, never `EmptyList`. Covered: list result typing, list-input refusal, default allowed aggregations (wherever `collect` is), GraphQL/schema metadata, and composition. A NULL list stays a NULL value through planning and result encoding. (codex)
    - **Emission.** A new dialect hook, `build_array_agg(value, element, distinct, order, mask)`, separate from `build_collect`, whose contract stays sorted-distinct-non-NULL. The base default refuses with the typed error; every dialect is handled explicitly. (codex)
12. **FILTER on `ARRAY_AGG` excludes rows, never values (default; codex).** The builder receives the mask, on the re-aggregation and composition paths too.
    - DuckDB, Postgres, Trino and Presto emit `ARRAY_AGG(...) FILTER (WHERE p)`.
    - Snowflake has no `FILTER`. It emits `ARRAY_AGG(CASE WHEN p THEN COALESCE(TO_VARIANT(x), PARSE_JSON('null')) END)`, ordering through `WITHIN GROUP`, wrapped in `IFF(COUNT_IF(p) = 0, NULL, …)`, or `COUNT(*)` without a mask. A masked row is SQL NULL, which `ARRAY_AGG` drops; a genuine NULL input is a JSON null, which is kept.
13. **`ORDER BY` NULL placement follows Ossie's window rule (default).** `ASC` puts NULLs last and `DESC` puts them first, emitted explicitly where the database default differs.
14. **No sort is emitted without `ORDER BY` (default).** SQL leaves the order unspecified. Tests compare such lists as multisets.
15. **DISTINCT with an `ORDER BY` key other than the argument is refused (default).** SQL requires it.
16. **Refused under `OVER` (default).** This matches the other DISTINCT and list aggregates.
17. **The Presto family runs it natively through Trino's emitter (default).** Presto's `array_agg` keeps NULLs. Presto's nightly live suite verifies it.
18. **Export writes one `ANSI_SQL` entry (default; corrected after approval).**
    - It is never a datasource-dialect entry, whose database may give `ARRAY_AGG` another meaning: Snowflake's drops NULL inputs. ANSI's meaning is SQL's, and SLayer reads `ANSI_SQL` entries as Mode B (DEV-2457 decision 11), so re-import round-trips. Ossie requires an extension to "specify the dialect". (codex)
    - **Rejected:** the datasource-dialect entry. It misstates the meaning on Snowflake, and the rewritten Snowflake SQL does not read back as a SLayer expression.
19. **Strict conformance refuses `ARRAY_AGG` (default; codex).** `array_agg` is a recognised built-in, and conformance refuses it as a function `OSSIE_SQL_2026` does not define. This covers plain, DISTINCT, `ORDER BY`, `FILTER` and `OVER`, under `ossie-l2` and `ossie-l3`. The default document validity check keeps admitting it in portable `sql`, as upstream's validator does.
20. **Database support is refused at plan time (default).** This matches `collect` on SQLite today. An importer drops an `ARRAY_AGG` its target datasource refuses, with a report (importers P1).
21. **Importers get an `ARRAY_AGG` mapping in place of `_collect_ref` (default; codex).**
    - It reads sqlglot's in-call `ORDER BY`, validates the DISTINCT order keys, and supports a `FILTER` mask.
    - Unsupported shapes (several operands, `IGNORE NULLS`, `LIMIT`, a foreign DISTINCT order key) are reported.
    - The database-refusal probe probes `array_agg`.
    - On Snowflake, whose `ARRAY_AGG` drops NULL inputs and gives `[]` on no rows (probed live), a source `ARRAY_AGG(DISTINCT x)` unordered or ordered ascending by `x` is exactly `collect(x)`; every other form has no SLayer equivalent and is dropped with a report (importers P1). (user)
    - A key without a `NULLS` clause is imported with the source database's own placement spelled out (DuckDB, Trino and Presto put NULLs last in both directions; probed on DuckDB), because SLayer's own default follows Ossie's rule (decision 13). (user)
22. **Snowflake decoding is pinned by tests (default; codex).** The decoder is `_json_list`: a SQL-NULL result is `None`, and JSON text is parsed. Tests cover `[NULL]`, `[1, NULL]`, rows excluded by `FILTER`, and zero rows.

## Risks / Trade-offs

- [Fresh `ARRAY_AGG(DISTINCT x)` text changes meaning in a minor release] → Release note in the PR description and commit message. Stored text keeps its meaning.
- [ClickHouse and BigQuery users lose `ARRAY_AGG(DISTINCT x)` for fresh text, which worked there as `collect`] → The typed error names `collect(x)`. Stored definitions are upgraded to `collect` and keep running.
- [A document SLayer upgraded answers differently from other Ossie tools until the override is dropped] → That was already the case before this change. Re-importing the document, or editing its core text elsewhere, drops the override; documented in `docs/osi/osi_import.md`.
- [The `DatasourceConfig` version number collides with DEV-2663] → Decision 8's merge-order rule. pr-implement checks main first.
- [DEV-2452 and this change both MODIFY `models/stored-upgrade` › "Stored documents in an earlier form SLayer wrote upgrade"] → Whichever merges second reconciles that requirement's text by hand at merge time.
- [On Snowflake, list functions over the result see JSON nulls] → `ARRAY_COMPACT` in `_typed_elements` drops them, which matches the "non-NULL elements" convention. Tests pin `length` and `contains` over a NULL-holding result.

## Migration Plan

- `slayer storage upgrade` persists every stored upgrade, in the same release as DEV-2452's migration. Before it runs, loads upgrade in memory and warn.
