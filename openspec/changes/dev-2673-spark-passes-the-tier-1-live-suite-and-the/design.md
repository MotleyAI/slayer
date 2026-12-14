## Context

See proposal.md for motivation. `SparkDialect` and `DatabricksDialect` are siblings on `SqlDialect` that
copy the same settings and override no SQL hook, so both inherit sqlglot's defaults. Three of those
defaults are silently wrong (approximate `median` / `percentile`, `TRUNC` for day and sub-day buckets,
no statement timeout), and the rest are plan-time refusals. `PrestoFamilyDialect` with `TrinoDialect`
and `PrestoDialect` is the existing shape for a Tier-1 dialect and its Tier-2 sibling.

**Structural cause.** Two classes that must agree by hand. The fix is one family class for the shared
grammar, so a correction reaches both.

**Principles that apply.** system §3.4 and sql P1 (SQL built as AST; a hook takes typed operands);
sql P2 (dialect quirks only in `dialects/`, no dialect-name branch elsewhere); sql P8 (one
reserved-keyword set); sql P9 (fail closed); sql P14 (emitted types are logical types); system P12
(zoned reads); database P5 (session state set once per connection, one request per warm statement);
database P7 (read-only datasources). No arc42 or model edit is needed. No capability is added, so no
spec attaches to a new element.

### Probe facts

Probed through the Thrift server with `beeline` on `apache/spark` 3.5.3, 3.5.10, 4.0.5, 4.1.4 and
4.3.0. "3.5" below means both 3.5 patches.

| Fact | 3.5 | 4.0.5 | 4.1.4 / 4.3.0 |
|---|---|---|---|
| `spark.sql.ansi.enabled` default | false | true | true |
| `CAST('x' AS INT)`, `1/0`, `element_at(a, 5)` out of range | NULL | error | error |
| `2147483647 + 1` | wraps | error | error |
| `size(NULL)` / `cardinality(NULL)` | -1 | NULL | NULL |
| `array_size(NULL)` | NULL | NULL | NULL |
| `try_cast`, `try_divide`, `try_element_at`, `try_add` | NULL | NULL | NULL |
| `'a''b'` | `ab` | `ab` | `a'b` |
| `'a\'b'` | `a'b` | `a'b` | `a'b` |
| `WITH RECURSIVE` | syntax error | fails | works |
| `explode(sequence(1, 5))`, `range(1, 6)` | works | works | works |
| `TIME` literal / cast / `current_time()` | absent | absent | computed, but a `TIME` column cannot be returned or stored (`UNSUPPORTED_TIME_TYPE`) |
| `date_format(ts, 'HH:mm:ss.SSSSSS')` | canonical text | same | same |
| `date_trunc('DAY' / 'HOUR' / 'WEEK' / 'QUARTER', ts_ntz)` | bucket start, type `timestamp` | same | same |
| `trunc(ts, 'DAY')`, `trunc(ts, 'HOUR')` | NULL | NULL | NULL |
| `EXTRACT(ISOYEAR …)`, `EXTRACT(EPOCH …)` | invalid field | invalid | invalid |
| `EXTRACT(YEAROFWEEK / DAYOFWEEK_ISO / WEEK / DOY / DOW …)` | works | works | works |
| `unix_micros(TIMESTAMP_NTZ …)` | type error | type error | works |
| `unix_micros(TIMESTAMP …)` | works | works | works |
| `DATE - DATE` | `interval day` | same | same |
| `datediff`, `timestampdiff(UNIT, a, b)`, `timestampadd` | work | work | work |
| `percentile_cont(p) WITHIN GROUP`, `median` | exact | exact | exact |
| `percentile_disc … WITHIN GROUP` over a date | type error | type error | type error |
| `percentile_disc … WITHIN GROUP` over text | NULL | error | error |
| `percentile_cont … OVER (PARTITION BY)`, `median … OVER` | work | work | work |
| `count(DISTINCT x) OVER` | refused by the engine | refused | refused |
| `regexp_like` / `_extract` / `_replace` / `_count` (Java regex) | work; no match extracts `''` | same | same |
| `get_json_object` | works; malformed JSON and JSON `null` read NULL | same | same |
| `split_part`, `lpad`, `rpad`, `reverse`, `repeat`, `chr`, `ascii`, `concat_ws`, `left`, `right`, `startswith`, `endswith`, `contains`, `cbrt`, `pi`, `degrees`, `radians`, `ILIKE` | exist | exist | exist |
| `strpos` | absent (`instr`, `locate`, `position` exist) | absent | absent |
| `array_distinct`, `array_sort`, `array_contains`, `arrays_overlap`, `array_except`, `filter` / `exists` lambdas, `GROUP BY` an array | work | work | work |
| `collect_set` / `array_agg(DISTINCT)` with `FILTER`; over no values | work; `[]`, not NULL | same | same |
| `LATERAL (SELECT * FROM posexplode(t.xs))` | works | works | works |
| A correlated `explode` inside `EXISTS (subquery)` | internal error | works | works |
| `TIMESTAMP` | an instant, shown in the session zone | same | same |
| `CAST(to_utc_timestamp(ts, current_timezone()) AS TIMESTAMP_NTZ)` | UTC wall clock whatever the session zone | same | same |
| `convert_timezone(src, dst, ntz)` | `timestamp_ntz` | same | same |
| `INTERSECT ALL`, `EXCEPT ALL` | work | work | work |
| `SET spark.sql.thriftServer.queryTimeout=<seconds>` | cancels with "Query timed out"; `0` resets | same | same (4.3.0) |
| `parse_json` / `VARIANT` | absent | present | present |
| `information_schema` | absent | absent | absent |
| `avg` / `sum` of `DECIMAL(12,2)` | `decimal(16,6)` / `decimal(22,2)` | same | same |

## Goals / Non-Goals

**Goals:** see proposal.md, What Changes.

**Non-Goals:**

- Everything in DEV-2676: `spark` in the `TIER1` tuple of `tests/_ossie_gate.py`, the Ossie gate
  provider and its workflow matrix entry, the compliance page, the Tier-1 docs table, the Tier-1 lists
  in the specs.
- Running anything on Databricks. Its new SQL is emission-tested only.
- Spark older than 3.5: no refusal is added and nothing is tested.
- Spark 4.0 to 4.2 in CI: probed once here, not run nightly.
- A `TIME` column in a catalog that can store one: none of the probed servers can.
- `json_value` reading a Spark 4 `VARIANT` column natively.
- A per-pull-request workflow.

## Decisions

1. **Versions: Spark 3.5 and the newest Spark 4, both live-tested.** Alternatives: 3.5 only (never
   exercises the ANSI default of 4.x); 4.x only (drops a maintained line the existing suite proves).
   The two lines disagree on defaults that silently change results. `(user)`
2. **Databricks shares a family class and gains the SQL-level translations, emission-tested only.**
   It keeps refusing zone conversion, time of day and `current_time()`, and its statement timeout is
   unchanged. Alternative: Databricks unchanged, keeping the known-wrong SQL. `(user)`
3. **Two PRs.** This change is the dialect and the live suite; DEV-2676 is the Tier-1 declaration.
   Alternative: one PR, which would likely exceed CodeRabbit's 150-file limit. `(user)`
4. **DEV-2676 created** under DEV-2451, blocked by DEV-2673, with its worktree
   (`egor/dev-2676-spark-is-declared-tier-1-the-ossie-compliance`). `(user)`
5. **No session option; SQL valid under both ANSI defaults.** `queries/semantics` already requires
   division by zero to be NULL through the `NULLIF` guard, and `queries/scalar-functions` leaves
   overflow to the database. `(default)`
6. **One spelling for both lines, no version read.** Every probed feature has a spelling valid on 3.5
   and on 4.x: `sequence` + `explode` for integer sequences, `\'` for quotes, the `exists` lambda for
   list filters, `array_size` for a list's length, text for a time of day. `(default)`
7. **Time of day is canonical text on Spark.** No version stores or returns `TIME`; SQLite is the
   precedent. `(default)`
8. **A Spark `TIMESTAMP` is an instant (`DateTimeTz`); SLayer's naive timestamps are `TIMESTAMP_NTZ`.**
   The BigQuery precedent and system P12. `(default)`
9. **The statement timeout is the Thrift server's session setting, sent through the client's
   per-connection statement path.** Probed working on both lines. `(default)`, mechanism corrected by
   finding C5.
10. **Windowed `MEDIAN` and `PERCENTILE_CONT` run.** Probed working on both lines. `(default)`
11. **Images `apache/spark:3.5.10` and `apache/spark:4.3.0`,** replacing 3.5.3: the newest patch of
    each line. `(default)`
12. **Every test runs on both versions,** the existing TLS, LDAP, naming and drift tests included: one
    rule, no per-test version list. `(default)`
13. **`VARIANT` and stored `TIME` columns are non-goals.** `(user)`
14. **Existing tests aligned:** `tests/test_dev2169_dialect_library_support.py` (`TIER2`, `EXPECTED`,
    `NO_LIST`, the layout check at line 260, the list-refusal suggestion text),
    `tests/dialects/test_time_of_day_emission.py` (`TIER2_NO_CAST` becomes Databricks only),
    `tests/golden/dev1934_dialect_hooks.json` (the `spark|…` and `databricks|…` entries for `median`,
    `percentile` and `trunc`). `(user)`
15. **Spark-specific behaviour is specified by ADDED requirements, and a MODIFIED requirement keeps its
    Tier-1 title,** so DEV-2676 can edit the Tier-1 lists without colliding with this change. `(default)`

Codex findings on the plan, all folded:

- **C1** A two-version matrix can pass with every test skipped. The suite uses `skip_unavailable`
  instead of `importorskip` and a raw `pytest.skip`, and the workflow sets `SLAYER_REQUIRE_LIVE_ENV=1`
  and checks the driver imports before pytest. `(codex)`
- **C2** Text time of day covers every path: literals, casts, parts, comparisons, `min` / `max` /
  `first` / `last`, result cells and reading a stored time-text column. `(codex)`
- **C3** Zone conversion includes reflection: `TIMESTAMP` classified as an instant at ingestion, a
  stored `DateTime` field retyped at load, naive values seeded and read as `TIMESTAMP_NTZ`. `(codex)`
- **C4** The family class holds grammar only. Spark's system-schema rule, name comparison, time of
  day, zone conversion and timeout stay on `SparkDialect`; Databricks' `information_schema` rule stays
  on `DatabricksDialect`. A unit test pins Databricks' reflection settings and refusals. `(codex)`
- **C5** The timeout goes through the per-connection statement path cached on the connection, not the
  per-request hooks Trino uses. Coverage: warm connection, changed timeout, replaced connection, sync
  and async. `(codex)`
- **C6** A list `exists` is the lambda form, with a regression case in a correlated position; a
  correlated `explode` subquery is an internal error on 3.5. `(codex)`
- **C7** Spark's reserved keywords are found by the live probe and committed to the static keyword
  set and its test; nothing is read from a connection at run time. `(codex)`

## Risks / Trade-offs

- [Databricks emits SQL never run on Databricks] → emission tests pin it; where it differs from
  open-source Spark a query fails with the server's error. Accepted in decision 2.
- [A Spark server that is not the Thrift server ignores `spark.sql.thriftServer.queryTimeout`] → the
  docs name the Thrift server as the supported endpoint.
- [Existing Spark users see changed values] → `median` / `percentile` become exact, day and sub-day
  buckets stop being NULL, a `TIMESTAMP` column re-ingests as `DateTimeTz`; the docs' Spark section
  states each.
- [Two Thrift servers lengthen the nightly run] → one matrix job per version, each with its own
  timeout.
- [Shared fixtures change for Spark seeding] → a regression test keeps every other backend's seed SQL
  byte-identical.
