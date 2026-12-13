## Context

Probed through `SlayerSQLClient` (local Postgres 16, DuckDB 1.5.2, psycopg 3.3.3):

- DuckDB: duckdb-engine attaches SQLAlchemy's `JSON` result processor to cursor type `JSON`, so a top-level JSON
  cell comes back parsed (`{'a': 1}`, `None` for `null`, `abc` for `"abc"`); elements of a `JSON[]` stay text. Raw
  `duckdb` returns text.
- Postgres: psycopg, psycopg2, pg8000 and asyncpg (through SQLAlchemy) all parse `json` and `jsonb`.
- MotherDuck (psycopg over the Postgres endpoint) parses OID 114 cells the same way, so it already matches DuckDB:
  the issue's "as on DuckDB" premise does not hold, and the defect is cross-dialect.
- Declared result types: DuckDB / MotherDuck `JSON` → `STRING` (db_type `JSON`); Postgres `jsonb` → `STRING`, `json`
  → `OPAQUE`. The cell value contradicts that type.
- `_fetch_rows` (`slayer/database/client.py`) applies only `dialect.result_readers(description)` (Snowflake `ARRAY`,
  ClickHouse `Bool` / `Array(T)` text readers); it never classifies columns by `describe_cursor_column`.
- MotherDuck builds only synchronous engines (its own `build_engine`); Postgres builds sync engines through
  `engine_factory` and async ones through the client's async builder; DuckDB is in-process sync.

Principles that bind this change: system P9 (one writer of result values — only `core.format` encodes the carrier),
P10 (one typing — the cell now matches its declared type), database P2 (verbatim execution, untouched), P3 (one
engine owner — the decoding switch is installed only where engines are built: the factory, dialect build hooks, the
client's async builder), P4 (one driver per client — the switch never changes the driver), sql P14 (emitted types are
logical types). Import law: `database -> core` and `sql -> core` already exist; no new arrow.

## Goals / Non-Goals

**Goals:**
- One rule, every dialect: a JSON-typed cell is the server's JSON text in a `str` subclass marking it JSON.
- No parsed JSON value ever reaches the reader: each driver's JSON decoding is switched off on every engine path.
- JSON output paths keep carrying JSON objects; text paths carry the server's text; JSON `null` ≠ SQL NULL.

**Non-Goals:**
- Changing declared result types (Postgres `json` stays `OPAQUE`, `jsonb` and DuckDB `JSON` stay `STRING`).
- Changing how a non-JSON `dict` (STRUCT, MAP, RECORD, ClickHouse Tuple / Map) is read or encoded.
- Re-indenting or normalising JSON text.

## Decisions

1. **A JSON-typed cell is JSON text in a `str` subclass (`JsonText`), not plain text and not the driver's parsed
   value.** Plain text would turn JSON objects into escaped strings in every JSON output (a regression of the
   value-encoding "JSON objects" scenario); the parsed value contradicts the declared type and loses JSON `null`. The
   subclass is a real `str` for callers and lets the one codec write it as a JSON value. (user)
2. **Scope: every dialect, not MotherDuck alone.** MotherDuck alone would make it diverge from DuckDB, contradicting
   the issue's own goal; the defect is the same on DuckDB and Postgres. (user)
3. **Driver decoding is switched off, never undone.** Re-serialising a parsed value loses JSON `null`, number spelling
   and key order. (default)
4. **The JSON form embeds the server's text verbatim, without re-indenting, once it parses as strictly valid JSON;
   otherwise it is written as a JSON string.** Verbatim loses no information (duplicate keys, number digits); the
   strict check (rejecting `NaN` / `Infinity` / `-Infinity`, empty and whitespace-only text) keeps every JSON form
   valid. (default; strictness (codex))
5. **"JSON-typed" reuses each dialect's `json_db_types`, minus `ARRAY`-typed columns.** Snowflake `ARRAY` keeps its
   spec'd list reading; `VARIANT` / `OBJECT` become JSON text. (default)
6. **Elements of a list of a JSON type are `JsonText` too.** Same rule at every depth. (default)
7. **A column the result does not type as JSON is read as the driver returns it.** Since every driver's JSON decoding
   is switched off for every JSON type of the dialect regardless of cursor metadata, such a cell is already text when
   it is JSON; a real `dict` from a STRUCT / MAP / RECORD keeps today's encoding. Nothing is ever re-serialised.
   (default; made consistent (codex))
8. **Tier-2 dialects are covered by unit tests over fake description rows; MotherDuck also by its live smoke suite
   and by `tests/_motherduck_fake.py` with OID 114 cells.** (default)
9. **`JsonText` lives in `slayer/core/format.py`**, the module of the one codec (system P9). (default)
10. **The MotherDuck timeout test waits on both the task and the server's receipt with a deadline; a task that
    finishes first is awaited so its error surfaces, and the task is always awaited before the test ends.**
    (default; race-free form (codex))
11. **One metadata-driven read step in `_fetch_rows`.** It classifies each result column once (scalar JSON, list of
    JSON, ordinary list, other) from the dialect's reading of the cursor description, then applies the dialect's
    existing `result_readers` and the `JsonText` marking in one defined order, so Snowflake `ARRAY` and ClickHouse
    readers keep working beside JSON columns. (codex)
12. **One explicit dialect hook installs "JSON stays text" on every engine path** — the factory's sync engines, a
    dialect's own `build_engine` (MotherDuck), and the client's async builder. For DuckDB it replaces duckdb-engine's
    SQLAlchemy JSON result processor itself; for each Postgres driver it covers scalar and array JSON types. Tests
    go through real engines, not only fake cursor rows. (codex)
13. **One shared classifier normalises JSON type spellings** — case, wrappers (`Nullable(JSON)`), array forms
    (`json[]`, `jsonb[]`, DuckDB `JSON[]`) — returning scalar JSON, list of JSON, ordinary list or other. (codex)
14. **The spec delta explicitly removes "a JSON value the driver has already decoded to a scalar SHALL be written as
    that scalar"**; tests assert the client's `JsonText` cells directly, and
    `tests/integration/test_dev2172_postgres.py` stays unchanged as an output-compatibility check. (codex)
15. **BigQuery's JSON decoding is switched off by wrapping the client library's JSON cell parser once; the wrapper
    returns the server's text only while SLayer's client executes and fetches** (a context variable set around both,
    in the same thread). `google-cloud-bigquery` parses JSON in a module-level parser with no per-connection hook,
    and a process-wide switch would change results for other code using the library in the same process. (user)
16. **A caller-supplied engine is read as its driver returns it.** SLayer never reconfigures an engine it does not
    own (database P3), and marking a driver-decoded string as JSON text would turn the JSON string `"null"` into
    JSON `null`. (user)

## Risks / Trade-offs

- [A path rebuilds strings (e.g. an Arrow conversion, a pickled result) and drops the `JsonText` marker] → its JSON
  form falls back to a JSON string; the text form stays correct. Output-path tests cover every path for an object and
  a `null` cell.
- [A Tier-1 driver's JSON decoding cannot be switched off] → the flow stops and asks before narrowing anything.
- [BREAKING for Python callers that used the parsed `dict` / `list`] → documented in `docs/reference/python-client.md`;
  callers parse the text with `json.loads`.
- [Postgres `jsonb` text is the server's normalised spelling (`{"a": 1}`), DuckDB's is the input spelling] → text forms
  differ across databases for equal JSON; this is the server's own text, by decision 4.
