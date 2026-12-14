## Why

Presto is Tier 2: SQL generation is unit-tested and a three-test smoke suite runs nightly, but no live suite holds it to
what every Tier-1 database guarantees, and the Ossie compliance gate does not run on it. Probing `prestodb/presto:0.300`
showed Presto already passes most of the Trino suite and 716 of 727 gate cells; the rest is a short list of
translations, driver-cell readers and connection behaviour. Closing it makes Presto Tier 1.

## What Changes

- One Presto-family live suite: the Trino suite's checks move into a shared module driven by a per-engine profile, run
  by thin Trino and Presto suite files; Presto's existing smoke tests stay. The suite gains a live zone-conversion check
  on both engines.
- Presto translations (Athena inherits each): time of day at millisecond precision (its parts and `current_time()`);
  `regexp_count`, `concat_ws`, `log(b, x)`; `ROUND` of an integer to negative digits; the BIGINT minimum literal;
  `trunc` to 38 digits; `offset` without an `OFFSET` clause; zone conversion and instant literals.
- **BREAKING (Presto)**: a `TIME` or `TIMESTAMP` literal or time point with non-zero sub-millisecond digits is refused
  at plan time on Presto, where it was rejected by the server (`TIME`) or silently truncated (`TIMESTAMP`).
- Presto connections: result cells PyHive returns as text (temporal values, array/map/row JSON text) arrive as their
  logical values; a statement timeout through the `query_max_run_time` session property; a short PyHive poll interval;
  Trino's name equality; views listed as views; the connection's catalog as the current catalog; column comments from
  `information_schema.columns` and table comments from the connector's `"<table>$properties"` table.
- The Ossie gate runs on Presto: a Presto provider, every declaration stating a Presto cell, the nightly and weekly
  matrix, the compliance page listing ten Tier-1 databases.
- `integration-presto.yml` runs the suite nightly on main and by hand, never per pull request, failing on an
  environment skip.
- Docs: Presto in the Tier-1 tables (no Docker example), its per-function limits stated, every Tier-2 claim about it
  removed.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `compatibility/ossie-compliance`: Presto is a Tier-1 database of the gate; the page claims ten.
- `queries/time-of-day`: Presto holds a time of day at millisecond precision; sub-millisecond literals are refused there.
- `queries/time-points`: Presto reads time points and timestamp literals at millisecond precision.
- `queries/time-zones`: zone conversion renders on Presto.
- `queries/scalar-functions`: Presto runs the whole portable library with one meaning; Athena translates what Presto does.
- `queries/list-functions`: list functions have one meaning on Presto.
- `queries/regex`: Presto is a Tier-1 regex dialect; Athena keeps the same patterns.
- `queries/date-functions`: Presto is a Tier-1 dialect for date functions; Athena renders as Presto.
- `queries/result-order`: `offset` pages on Presto without an `OFFSET` clause.
- `models/table-names`: dotted schemas, the identifier rule and name equality on Presto.
- `database/client-contract`: the default client serves schema locations on Presto, views listed as views.
- `database/execution`: Presto's statement timeout, result cells, poll interval, current catalog and comment import.

## Impact

- Code: `slayer/sql/dialects/presto.py`, a new `slayer/sql/dialects/_presto_cells.py`, `slayer/sql/dialects/trino.py`
  (shared Presto-family hooks), `slayer/sql/dialects/athena.py` (if a Presto override must not reach Athena).
- Tests: `tests/integration/_presto_family_suite.py` (new), `test_integration_trino.py` and `test_integration_presto.py`
  (thin), shared live-suite fixtures, the Ossie gate (`tests/_ossie_gate*.py`, `tests/integration/_ossie_gate_servers.py`,
  declarations, compile test), unit tests per translation.
- CI: `.github/workflows/integration-presto.yml`, `.github/workflows/ossie-compliance.yml`,
  `.github/actions/engine-setup/action.yml`.
- Docs: `docs/database-support.md`, `docs/configuration/datasources.md`, `docs/interfaces/ossie-compliance.md`.
