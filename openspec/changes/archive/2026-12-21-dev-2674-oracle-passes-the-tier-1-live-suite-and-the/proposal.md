## Why

Oracle is a Tier-2 database: its dialect translates only a handful of portable functions, refuses time of day and zone conversion, enforces no statement timeout, and is covered live by a connection smoke test alone. Oracle users get a semantic layer that refuses most of what every Tier-1 database answers, and nothing proves the SQL it does emit.

## What Changes

- Oracle joins the Tier-1 databases, live-tested on Oracle 18c XE (the stand-in for 19c), 21c XE and 23ai Free. Servers before 18c still connect, untested.
- The Oracle dialect translates the whole portable library, time of day, zone conversion, the date functions, the aggregate matrix and the window functions, each with one meaning across the three releases. SLayer reads the server's major version once per connection and picks the form each release accepts; a construct a release lacks gets an exact equivalent or a typed refusal naming the release it needs.
- Oracle has no empty string. A text value Postgres gives as `''` is NULL on Oracle, and a `''` input is NULL; every other value is Postgres's.
- A time of day is held on Oracle as `INTERVAL DAY(0) TO SECOND(6)`, and such columns ingest as `Time`.
- A statement timeout on Oracle is enforced by the client cancelling the statement, as on MotherDuck; before 21c an unacknowledged cancel drops the connection.
- Lists, the list functions, `collect` and `ARRAY_AGG` stay refused on Oracle at plan time: the engine cannot key or compare a collection.
- `Decimal` values stay exact on Oracle within its 38-digit precision; past it Oracle cuts fractional digits, as Trino and SQL Server do. Floating-point ties round away from zero, and names holding `"` are encoded, since Oracle identifiers cannot hold one.
- The Ossie compliance gate runs every suite on all three Oracle releases, against one declared state per cell.
- The Tier-1 set is named once, in the compliance gate's requirement; requirements that enumerated it in full now say "every Tier-1 database".
- `docs/database-support.md` lists Oracle in the Tier-1 table with an Oracle caveats section.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `compatibility/ossie-compliance`: Oracle joins the Tier-1 set; the gate runs every suite on each Oracle release against one declared state per cell; the page names the releases; Oracle compares `''` and NULL text cells as equal.
- `queries/exact-decimals`: the documented precision cut names Oracle beside Trino and SQL Server.
- `queries/scalar-functions`: the one-meaning requirement names the Tier-1 set by reference; Oracle translates the whole library; Oracle's empty-string rule.
- `queries/time-of-day`: Oracle holds a time of day as a day-free interval; such columns ingest as `Time`.
- `queries/time-zones`: zone conversion renders on every Tier-1 dialect by reference; Oracle resolves DST by the Postgres rule.
- `queries/date-functions`: the agreement requirement names the Tier-1 set by reference.
- `aggregations/distinct-and-percentiles`: the exact-percentile requirement names the Tier-1 set by reference.
- `queries/window-functions`: Oracle's release-gated frames.
- `queries/time-points`: the time-bounds requirement names the Tier-1 set by reference (it omitted Trino).
- `models/table-names`: Oracle allows a schema whose name holds a dot.
- `database/client-contract`: Oracle serves dotted schema locations.
- `database/execution`: the client-side statement timeout covers Oracle.

## Impact

- `slayer/sql/dialects/oracle.py` (most of the change), `slayer/sql/dialects/base.py` hooks it needs, `slayer/sql/reserved_keywords.py`, the result decoding of intervals and exact numbers, Oracle type mapping in ingestion.
- Tests: `tests/_ossie_gate.py` (`TIER1` / `TIER1_DIALECTS`), the per-file Tier-1 copies it replaces, the Tier-2 pins Oracle leaves, every shared live-check module (an `oracle` entry, `tests/_exact_decimal_fixtures.py` included), `tests/integration/test_integration_oracle.py`, the Ossie gate provider, fixtures and declarations.
- CI: `.github/workflows/integration-oracle.yml` (matrix per release, nightly and by hand), `.github/workflows/ossie-compliance.yml`, `.github/actions/engine-setup/action.yml`, `tests/test_ci_workflows.py`, `.github/workflows/README.md`.
- Docs: `docs/database-support.md`, `docs/configuration/datasources.md`, `docs/getting-started/index.md`, `docs/interfaces/ossie-compliance.md`.
- Prerequisites landing on `main` first: DEV-2654 (unquoted names starting with `_`) and DEV-2620 (live names holding `$`).
