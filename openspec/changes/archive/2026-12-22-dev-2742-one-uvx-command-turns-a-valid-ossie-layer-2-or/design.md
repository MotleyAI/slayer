## Context

See proposal.md for the motivation. Probes run while planning (base-only venv with every socket blocked, and a
client factory refusing every call):

- Every vendored wide-table case (61) and query case (62) dry-runs to its declared outcome on all 12 Tier-1 types
  through a store holding a datasource of that type, with no driver installed and no connection — except Snowflake's
  `join_without_measures.7`. Its inline model has untyped fields; the unknown-types probe calls `client_for`, whose
  client cache key builds the Snowflake connection URL and imports `snowflake.sqlalchemy` before the probe's
  `except Exception` (filed as DEV-2746).
- The only client calls across the corpus: the untyped-field type probe on every dialect, and `server_profile` on SQL
  Server. Every one falls into an existing "unreachable database" fallback.
- A datasource's `database`, `schema_name` and `warehouse` leave the SQL unchanged; its `time_zone` and
  `granularities` change it.
- Presto and MotherDuck refuse to save a datasource without connection fields (`check_connection`).
- ClickHouse refuses a time of day on an unknown server (`ServerVersionError`; `E_UNSUPPORTED_QUERY` under `ossie`).
  A correlated `EXISTS` in an L2 statement compiled.
- Tier-2 types also compile offline once their save checks pass; they are out of scope.

Principles that bind this change: system §3.4 (SQL built as sqlglot AST — no SQL text is assembled here), §3.5
(async-first: the command drives the async engine through the existing sync runner), §3.6 (Pydantic, no
dataclasses), §3.13 (one SQL front end: `--sql` runs `slayer query --sql`'s path, through `lang`); engine §3.3
(storage consulted once: the scratch store is filled before the query runs), §3.7 (typed warnings: the untyped-field
advisory is a typed warning on the response); sql's dialect ownership (target aliases, the Tier-1 marker and the
offline datasource live in `slayer/sql/dialects/`, and no `if dialect == …` outside it). The spec attaches as the new
capability `cli/compile` under the cross-cutting `cli` group; no `index.yaml`, model or arc42 edit.

## Goals / Non-Goals

**Goals:**
- One code path: `compile` runs `slayer query`'s dry-run path on a scratch store and an offline engine; no second
  compiler, input reader or document loader.
- Offline by construction: an offline engine cannot build a client or a connection identity, so no driver is imported
  and no socket opened, whatever the query reaches.

**Non-Goals:**
- Tier-2 targets (Databricks, Athena); each joins when it is marked Tier-1.
- A server version flag; `--datasource … --connect` covers a known server.
- Changing how a store dry-run treats a missing driver (DEV-2746).
- Redefining how an unprobed field's unknown type behaves downstream: offline inherits the store dry-run's handling.

## Decisions

### The command
1. A separate `slayer compile` command, a thin wrapper over `slayer query`'s own code path, rather than extending
   `slayer query` or reaching the engine's internals in its own way. (user)
2. `--conformance` defaults to `slayer`, as on `slayer query`, overriding the issue's strict-only command; the corpus
   is tested under both conformances, and the docs' one-liners pass `--conformance ossie`. (user)
3. Layer 3 / native JSON is `--json`, Layer 2 / SLayer SQL is `--sql`, rather than `--query` or a positional. (user)
4. `slayer query` gains `--json` as a second spelling of its positional JSON query; the positional stays, as it also
   takes saved-query names. (user)
5. `compile` takes every store-free input flag of `slayer query`: `--parameters`, `--result-binding`, `--variables`,
   `--variables-json`. Store-bound flags (`--storage`, `--data-source`, `--format`, `--explain`, `--refine`, saved
   names, `--dry-run`) are absent. (user)
6. `--model` is repeatable; `-` reads one stream that may hold several `---`-separated YAML documents; at most one
   argument reads standard input; all documents go into one scratch datasource. (default)
7. Documents load through `import_osi`, as `slayer import-osi` and `slayer ossie-roundtrip` load them, each under its
   own name; its refusal report is the command's error. (codex)
8. Errors follow the CLI convention (cli/commands › CLI errors are one line on stderr): one stderr line, exit 1; a
   strict refusal starts `OssieQueryError: <code>`; argparse errors exit 2. Tests pin the exact prefixes and statuses
   for ordinary, strict, document and datasource errors and argparse errors. (default; prefixes pinned: codex)

### Targets
9. `--dialect` accepts Tier-1 types only, by every name and alias their datasources take. (user)
10. Tier-1 is one production marker per datasource type (15 types since Spark's, Oracle's and Redshift's promotions, MotherDuck apart from DuckDB); the accepted
    vocabulary derives from it, and a unit test pins `tests/_ossie_gate.py`'s `TIER1` to it, so a promotion (Redshift
    in DEV-2228) expands `compile` once the type is marked. (user; per datasource type: codex)
11. `--datasource FILE` (exclusive with `--dialect`) supplies the type and the SQL-affecting settings (`time_zone`,
    `granularities`, …), read by the YAML store's datasource reader; `--connect` opts into the reads a store dry-run
    makes — exactly those, no more — and needs the type's driver extra. Chosen over a `--server-version` flag. (user)
12. Rejected (codex): give `--connect` an explicit profiling phase that reads the server profile and every untyped
    type up front. `--connect` is defined as exactly a store dry-run's reads, which happen during preparation before
    the dry run returns; extra reads would break its equality with `slayer query --dry-run`.

### The offline engine
13. An engine offline mode: `client_for` returns one offline client and never computes a connection identity; every
    engine use of a connection identity (client cache, measure-catalog cache, live column types, column presence, the
    query-cache fingerprint) goes through one engine method returning a constant offline identity. Every call on the
    offline client raises a typed offline error, so each reach meets the fallback an unreachable database meets
    today. Executing anything raises. This makes the bug class "a dry run builds a client or imports a driver"
    impossible offline, rather than patching the Snowflake key. (default — the structural fix; every identity use
    routed: codex)
14. Every database reach a dry run makes, with its offline outcome — each the one an unreachable database gets today,
    each tested (codex):

    | Reach | Offline outcome |
    |---|---|
    | Untyped-field type probe (`UnknownTypes`) | field stays untyped; the typed untyped-field warning |
    | Live column types of a portable definition | none: source columns stay `Opaque` |
    | Server profile for rendering (`_render_dialect`) | unknown server: the conservative render |
    | Server profile for a time of day (`_time_of_day_dialect`) | unknown server: refused where the dialect gates it (ClickHouse) |
    | Server profile for a correlated `EXISTS` (`_require_correlated_subqueries`) | refused where the dialect gates it (ClickHouse) |
    | Connection catalog (`_own_catalog`) and column presence (`_column_present`) | unconfirmed (fail closed); reached only under a session policy, which `compile` never sets |
    | Measure catalog (`_read_measure_catalog`) | `MeasureCatalogError`, as on an unreachable database |
    | Save-time reads while documents load | the same fallbacks, the scratch store read through the offline engine |

15. The offline datasource is built by its dialect: the target's type and SQL settings, plus the placeholders that
    type's own save check requires (Presto, MotherDuck, Spark, Oracle, Redshift); offline mode builds no URL, so no placeholder reaches a
    driver, and a test asserts no placeholder appears in any compiled SQL, on every Tier-1 type. (default; dialect-owned
    construction: codex)
16. Offline assumes an unknown server, as a dry run against an unreachable database does, rather than the newest
    server or a `--server-version` flag; the one Ossie class it refuses is a time of day on ClickHouse, which the docs
    name with `--connect` as the remedy. (user)
17. An untyped field offline compiles as an unknown type, with one typed warning naming the untyped fields the query
    reads, rather than compiling silently or refusing. (user)
18. Rejected (codex): define a typed error for every type-dependent operation on an unknown type. Offline inherits the
    store dry-run's existing handling of an unprobed field; the corpus equality test pins that the paths agree.
19. A scratch store in a temporary directory, removed on exit; the user's storage is never opened — the
    `ossie-roundtrip` precedent. (default)
20. The reference for equality is a store-backed `slayer query --dry-run` whose engine has an injected client factory
    refusing every call: the same documents, a datasource of the target type, the same input flags. (codex)

### Surroundings
21. Usage reporting applies as on every `slayer` command, the compile recorded as a dry run; OTel likewise. (user)
22. The base install is proven by an import-blocking unit test (a subprocess refusing every module of `pyproject.toml`'s
    optional dependencies) plus a separate base-only leg in the release wheel gate; the existing `[all]` leg stays
    unchanged. (user; the separate leg: codex)
23. `--connect` on a base-only install fails with `MissingDriverError` naming the extra, tested in the import-blocked
    subprocess. (codex)
24. A dedicated page `docs/interfaces/compile.md` ("Compile offline", in the nav under Interfaces): the one-liner and
    its promise, a worked example on a small model with SQL for two dialects, inputs, targets (`--dialect`, the Tier-1
    list, `--datasource`, `--connect` and the `uvx --from 'motley-slayer[<extra>]'` spelling per database),
    conformance and refusals, output and exit codes, and what offline assumes. Its examples run in the unit suite and
    must print the SQL the page shows; `cli.md` keeps a short flags entry linking to it, and the README and Ossie
    pages show the one-liner and link to it. (user)
25. Compile examples are outside the demo query check (they hold no `population` query, and the page sits outside
    its scope); a native compile example that holds one is marked `<!-- doc-check: not-a-query -->`. (codex)
26. The Snowflake-only `MissingDriverError` on a store dry-run is out of scope: filed as DEV-2746 (a query reaching a
    database whose driver is not installed fails with `MissingDriverError` on every database), with its own
    worktree. (user)
27. No change to the architecture model, arc42 files or `index.yaml`: every new import runs along an existing arrow
    (surfaces → engine/storage/core/database, engine → database, database → sql). (default)

## Risks / Trade-offs

- [A future engine change adds a database reach outside the offline identity method] → the corpus no-connection test
  patches `get_connection_string` and blocks sockets, so a new reach fails it.
- [Offline SQL differs from a connected run (an untyped CAST, a version-dependent form)] → the untyped-field warning,
  the docs' "what offline assumes" section, and `--connect`.
- [The Tier-1 marker and the gate's list drift] → the unit test pinning them fails either way.
- [The corpus × dialect × conformance test is slow] → it runs in-process through the CLI entry point, sharing one
  scratch store per model and dialect; only a handful of cases go through a real subprocess.
