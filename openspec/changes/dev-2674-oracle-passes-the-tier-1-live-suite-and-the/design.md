## Context

See proposal.md (Why). Today `OracleDialect` (`slayer/sql/dialects/oracle.py`) overrides only connection, read-only,
schema and EXPLAIN hooks and inherits the base class's refusals for everything else: `TIER2_LIBRARY`, no time-of-day
parts, no zone conversion, no statement timeout, no result typing hooks. The live suite is a smoke test on 21c and
23ai. Every Tier-1 live check lives in a shared `tests/_*.py` / `tests/integration/_*.py` module keyed by dialect, and
none has an `oracle` entry. Tier-1 membership in the tests is `tests/_ossie_gate.py` `TIER1`, plus a dozen hard-coded
copies.

Engine facts below were probed live on `gvenzl/oracle-xe:18-slim`, `gvenzl/oracle-xe:21-slim` and
`gvenzl/oracle-free:23-slim-faststart` with thin `oracledb` 26.2.

Architecture principles this change obeys: system §3.4 (AST-built SQL), §3.10 (one typing), §3.11 (fail at save
time), §3.12 (zoned reads), §3.15 (one schema identity); sql §3.1 (AST end to end), §3.2 (dialect quirks only in
`dialects/`), §3.3 (one naming authority), §3.8 (one reserved-keyword set), §3.9 (fail closed), §3.14 (emitted
types are logical types); database §3.5 (one request per statement), §3.7 (read-only). No model, view or arc42
change; no new package; every touched spec is an existing capability.

## Goals / Non-Goals

**Goals:**
- One Oracle dialect whose SQL runs on 18c, 21c and 23ai with Postgres's values (save the empty-string rule).
- The Tier-1 set named once in specs (`compatibility/ossie-compliance`) and once in tests (`tests/_ossie_gate.py`).

**Non-Goals:**
- Lists, list functions and `collect` on Oracle (stay refused; see Decisions).
- Live testing of releases before 18c, or of 19c itself (no free image); they connect as before.
- DEV-2654 and DEV-2620: fixed in their own PRs into `main`, merged into this branch from `main`.
- Per-release gate runs for SQL Server (its 2025 run keeps covering the regex rows only).

## Decisions

1. **Releases: Tier 1 from 18c; 18c, 21c and 23ai live-tested.** (user) 18c XE is the nearest runnable release
   to 19c, the release most production servers run. Alternatives: 21c and 23ai only (rejected: the pre-21 forms
   ship to 19c servers untested).
2. **Version read once per connection** through the server-profile probe, as SQL Server does. (default)
   - Before 21c: `ANY_VALUE` gets the fallback form, `INTERSECT ALL` / `EXCEPT ALL` the emulation, `GROUPS`
     frames and `EXCLUDE` a `WindowFunctionError` naming 21c, `LISTAGG(DISTINCT)` an equivalent if emitted.
   - Before 23ai: no `BOOLEAN`, `FROM dual` always, no `VALUES`, no `FILTER`, no `GROUP BY` alias, no
     `REGEXP_LIKE` as a value (`CASE` instead).
   - Unknown version (dry run): emit the form every release accepts; where the alternative is a refusal, emit
     and let the server decide (SQL Server / MySQL precedent).
3. **Booleans native from 23ai, 1/0 before.** (default) A boolean value before 23ai is a `CASE` yielding 1/0,
   decoded by its planned type; a `Boolean` field over a `NUMBER` column is read as `col = 1`. A split is needed
   either way: 23ai `BOOLEAN` columns exist only there.
4. **Lists, list functions and `collect` stay refused at plan time.** (user) The engine cannot key a collection
   (ORA-22848), cannot compare a `VARRAY`, and `COLLECT` needs a named type (`SYS.ODCI*LIST`: no timestamps,
   4,000-byte strings, 32,767 elements). Alternative: lists over collection columns with a serialised key
   (rejected: Oracle-only holes in grouping, ordering and comparison).
5. **Time of day as `INTERVAL DAY(0) TO SECOND(6)`.** (user) Typed, engine-ordered, `EXTRACT` for parts, cannot
   hold a value outside the day. Alternative: canonical text as on SQLite (rejected: text ordering, substring
   parts, no range check).
   - Literal `INTERVAL '0 HH:MM:SS.ffffff' DAY(0) TO SECOND(6)`; text casts pad `HH:MM` to `HH:MM:SS` (`'0 10:30'`
     fails ORA-01867).
   - `TRY_CAST(… AS TIME)` uses `DEFAULT NULL ON CONVERSION ERROR`: NULL for `'25:00:00'` and for non-time text.
     (codex)
   - Timestamp / `DATE` to time: `CAST(ts - CAST(TRUNC(ts) AS TIMESTAMP(6)) AS INTERVAL DAY(0) TO SECOND(6))`;
     `current_time()` the same over `LOCALTIMESTAMP`.
   - Time to text: `TO_CHAR(TIMESTAMP '2000-01-01 00:00:00' + v, 'HH24:MI:SS.FF6')`, fraction trimmed to the
     spec's form.
   - Result decoding is strict and separate from `TRY_CAST`: a fetched duration outside `[00:00, 24:00)` (only
     possible through a `Time` field declared over a wider interval column) fails the query naming the column and
     the value, through the decoding MySQL's durations use. (codex)
6. **Empty string: `''` is NULL both ways; every other value is Postgres's.** (user) The engine holds no `''`.
   Alternative: refuse every function that can yield `''` (rejected: most of the text library refused for an
   answer the database cannot represent). `||` gets a NULL-propagating wrap (Oracle's own `||` skips NULLs);
   `concat` and `concat_ws` skip NULLs as on Postgres. (codex: corrected `concat` vs `||`.) The live checks and the
   Ossie gate compare an expected `''` text cell equal to NULL on Oracle only. (default)
7. **The portable library, all of it.** (default; the issue's "refusal becomes a translation")
   - `TRY_CAST` is `CAST(… DEFAULT NULL ON CONVERSION ERROR)`, except integer-family targets, which follow
     `queries/casts` exactly: text valid only as an optionally signed run of digits (spaces ignored), a numeric
     input rounded half away from zero, the result range-checked per target, NULL otherwise. Oracle's own form
     returned `1.7` for `CAST('1.7' AS NUMBER(38,0) DEFAULT NULL …)`. (codex)
   - `ascii` / `chr` on Unicode code points, supplementary planes included (`ASCII('é')` is 50089, its UTF-8
     bytes); surrogates and code points above `0x10FFFF` are the domain cases the scalar spec gives. (codex)
   - `cbrt` is `SIGN(x) * POWER(ABS(x), 1/3)` (`POWER` of a negative base fails ORA-01428); `split_part` uses
     `REGEXP_SUBSTR` with a group; `ilike` folds case on both sides; `json_value` is native.
   - Regex: the portable subset (`queries/regex`) already refuses `\b`, `(?:…)`, lookaround and lazy quantifiers
     everywhere. The Oracle translator expands `\d \w \s \D \W \S` to ASCII ranges, also inside brackets (POSIX
     reads `[\d]` literally), makes `.` match newline (`n` flag) and `^` / `$` match the whole string's ends.
     (Replaces approved decision 12, "refuse the constructs Oracle lacks", which the subset already does.)
   - `regexp_count` of a pattern that can match the empty string stays refused, as on every non-Postgres dialect.
8. **Dates and zones.** (default)
   - `date_trunc` is `TRUNC` with masks; its `DATE` result is cast back to `TIMESTAMP` for timestamp input (sql
     §3.14). Second truncation is `TRUNC(ts, 'MI')` plus the whole seconds: `TRUNC(ts, 'SS')` is invalid
     (ORA-01899) and `CAST AS TIMESTAMP(0)` rounds.
   - Month arithmetic uses `ADD_MONTHS` (clamps like Postgres; `+ INTERVAL '1' MONTH` fails ORA-01839).
   - Epoch, `date_diff` and `date_part` keep microseconds.
   - Zone conversion is `FROM_TZ(…) AT TIME ZONE …` cast back to `TIMESTAMP`: thin mode cannot fetch a named-zone
     `TIMESTAMP WITH TIME ZONE` (DPY-3022). `TIMESTAMP WITH [LOCAL] TIME ZONE` columns ingest as `DateTimeTz` and
     read through `SYS_EXTRACT_UTC`.
   - DST by the Postgres rule: `FROM_TZ` of a skipped wall time fails ORA-01878, so a naive value is converted from
     its source zone through offsets read at UTC instants (which never fail), not by `FROM_TZ` of the wall time.
   - `DATE` stays `DateTime` (SQLAlchemy's Oracle `DATE` is a `DateTime`; it holds a time of day).
9. **Aggregates and windows.** (default) `median`, `percentile`, `percentile_disc` (any ordered type),
   `APPROX_PERCENTILE`, the statistics and `APPROX_COUNT_DISTINCT` are native. A ranking or offset function with no
   `ORDER BY` orders by a constant (ORA-30485 otherwise), as on Snowflake. `COUNT(DISTINCT)`, `MEDIAN` and
   `PERCENTILE_CONT` under `OVER` run with `PARTITION BY` only and are refused with an `ORDER BY` (ORA-30487).
   `NULLS FIRST` / `NULLS LAST` are native. Null-safe joins keep the expanded form (no `IS NOT DISTINCT FROM`).
10. **Statement timeout: the client cancels.** (default) Oracle has no session timeout; Resource Manager needs a DBA
    privilege; `call_timeout` breaks the connection (DPY-4024). `connection.cancel()` from a timer gives ORA-01013
    and keeps the connection on 21c and 23ai. Oracle sets `client_side_timeout` and implements `cancel_statement`
    and `abort_connection`. Its engines are synchronous (`builds_sync_engines`), so async calls reach the database
    through the synchronous path and its client-side cancel; `_statement_timeout_async` needs no Oracle branch.
    (codex: made explicit, tested on both paths.) On 18c the server stops the statement but never acknowledges the
    cancel, so the existing unacknowledged-cancel path aborts the transport and discards the connection.
11. **Result typing: one Oracle type map** for ingestion, the column-type probe and decoding. (codex)

    | Oracle type | SLayer type | Fetched as |
    |---|---|---|
    | `NUMBER(p, 0)`, `p` ≤ 18 | `Integer` | int |
    | `NUMBER(p, s)`, `s` > 0; `NUMBER` | `Decimal` | `Decimal` (per-connection output type handler; process-wide `oracledb` defaults untouched) |
    | `BINARY_FLOAT`, `BINARY_DOUBLE`, `FLOAT` | `Float` | float |
    | `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`, `CLOB`, `NCLOB` | `String` | str |
    | `DATE`, `TIMESTAMP(p)` | `DateTime` | datetime |
    | `TIMESTAMP(p) WITH [LOCAL] TIME ZONE` | `DateTimeTz` | read as UTC wall clock in SQL |
    | `INTERVAL DAY(0) TO SECOND(p)` | `Time` | duration, decoded strictly |
    | `INTERVAL DAY(n>0) TO SECOND`, `INTERVAL YEAR TO MONTH` | `Opaque` | — |
    | `BOOLEAN` (23ai) | `Boolean` | bool |
    | collection types, `RAW`, `BLOB`, `XMLTYPE`, `JSON` | `Opaque` | — |

    The exact `NUMBER` precision bound for `Integer` follows the existing integer typing of other dialects; the
    table pins the shape, the tests pin the edges.
12. **Reserved words.** (default) Oracle's reserved words that fail as unquoted aliases join the one reserved-keyword
    set (sql §3.8), found by the reserved-alias probe, which gains Oracle.
13. **One Tier-1 set, in specs and tests.** (default, structural) Specs: `compatibility/ossie-compliance` names the
    set; requirements that enumerated it in full now say "every Tier-1 database" (date functions, scalar functions,
    zone conversion, percentiles, time bounds — the last had omitted Trino). Capability-specific subset lists stay
    explicit (dotted schemas gain Oracle; list and `collect` refusal lists already name it). Tests: every
    hard-coded Tier-1 copy imports `tests/_ossie_gate.py` `TIER1`.
14. **The Ossie gate runs every suite on all three Oracle releases**, each release its own database for cells,
    counts and claims. (user, after codex flagged the earlier split: 23ai's native-`BOOLEAN` emission changes most
    boolean-touching SQL, so a "release-dependent rows" subset cannot be drawn cleanly.) Alternative: the SQL Server
    2025 precedent of a row subset (rejected for Oracle).
15. **Live suite mirrors Trino's checklist**, through the shared `check_*` modules, each gaining an `oracle` entry;
    plus Oracle's own time-of-day, statement-timeout and 18c version-gate classes. The shared list checks gain a
    refusal mode, and Oracle asserts every list construct's plan-time refusal live instead of running the working
    cases. (codex) The fixture is parametrised over the three images and skips through `skip_unavailable`; the
    workflow runs one job per image with `SLAYER_REQUIRE_LIVE_ENV=1`, nightly and by hand, never per pull request.
16. **DEV-2654 and DEV-2620 land on `main` first**, each from its own worktree and PR; this branch merges them through
    `main`. (user)

## Risks / Trade-offs

- [18c start time and three images × the full suite and gate] → `18-slim-faststart`; one CI job per image; raised
  job timeouts; nightly only.
- [The thin driver's 18c cancel hang may differ across `oracledb` releases] → the timeout tests assert the
  outcome (error, connection discarded, next query served), not the mechanism; the pin is the lock file's.
- [19c is not tested itself; features 19c added (e.g. `LISTAGG(DISTINCT)`) are gated at 21c] → documented: 19c gets
  the conservative form.
- [`''` as NULL is a visible difference from Postgres] → stated once in the spec, the docs and the compliance page;
  the comparison rule applies on Oracle only.
- [DST conversion through offsets is easy to get subtly wrong] → the spec's skipped- and repeated-time scenarios run
  live on all three releases, plus the 25-hour-day bucket.
- [The suite cannot go green before DEV-2654 lands] → sequencing in tasks.md; the Oracle shapes DEV-2654 names run in
  this suite.

## Migration Plan

No stored data changes. Oracle datasources keep connecting as before; queries that were refused at plan time now
run. Rollback is reverting the change.
