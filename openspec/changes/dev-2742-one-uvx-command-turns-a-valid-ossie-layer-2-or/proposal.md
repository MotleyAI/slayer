## Why

Getting the SQL for an Ossie query today takes a SLayer store holding the semantic model and a datasource whose type
sets the dialect. Someone holding only an Ossie model file and a query has to create storage and a datasource first.
One command, runnable from PyPI with `uvx` on the base install, should turn a model and a query into SQL for any
Tier-1 database, with no store and no connection.

## What Changes

- New command `slayer compile`: one or more Ossie semantic-model documents (`--model`), a Layer 3 / native JSON query
  (`--json`) or a Layer 2 / SLayer SQL statement (`--sql`), and a target: a Tier-1 dialect (`--dialect`) or a
  datasource document (`--datasource`, optionally `--connect`). It prints the SQL on stdout, its advisories on stderr,
  and a refusal as one stderr line with exit status 1. `--conformance` (default `slayer`), `--result-binding`,
  `--parameters`, `--variables` and `--variables-json` behave as on `slayer query`.
- `compile` is a thin wrapper over `slayer query`: it loads the documents into a scratch store removed on exit, then
  runs `slayer query`'s own dry-run path. The user's storage is never opened.
- An offline query engine: it builds no client and no connection identity, imports no driver, and opens no
  connection. Every place a dry run reaches the database gets the outcome an unreachable database gives today; a
  field without a declared type compiles as an unknown type, with one warning naming those fields.
- `slayer query` takes its JSON query as `--json` too, beside the positional.
- Each datasource type carries one Tier-1 marker; `compile`'s accepted targets and the Ossie gate's Tier-1 list both
  derive from it.
- The release wheel gate adds a leg on the wheel installed without extras, compiling Layer 2 and Layer 3 queries for
  every Tier-1 dialect offline.
- A new docs page, "Compile offline" (`docs/interfaces/compile.md`), whose examples run in the test suite; the CLI
  reference, the Ossie pages and the README quick start show the `uvx` one-liner.

## Capabilities

### New Capabilities
- `cli/compile`: the `slayer compile` command: its inputs, targets, conformance, output, its offline guarantee and what
  an offline compile assumes.

### Modified Capabilities
- `cli/commands`: `slayer query` takes its JSON query as `--json`; exactly one of the positional query, `--json` and
  `--sql` is accepted.
- `compatibility/ossie-compliance`: the gate's Tier-1 list is the datasource types' Tier-1 marker.
- `demo/doc-examples`: the release wheel gate gains a base-install compile leg; the compile page's examples run and
  print their SQL.

## Impact

- Code: `slayer/cli.py` (the `compile` command, `query --json`, the engine hook on the query and statement runners);
  `slayer/engine/query_engine.py` (offline mode, one connection-identity method); `slayer/database/` (the offline
  client); `slayer/sql/dialects/` (the Tier-1 marker, target aliases, the offline datasource); `slayer/core/warnings.py`
  (the untyped-field warning).
- CI and release: `scripts/release_gate.py` and `.github/actions/wheel-gate/action.yml` (the base-install leg).
- Tests: the corpus × Tier-1 compile equality, the no-connection and base-install checks, argument handling, the docs
  page runner; `tests/_ossie_gate.py`'s `TIER1` pinned to the marker.
- Docs: new `docs/interfaces/compile.md` (in the `zensical.toml` nav), `docs/reference/cli.md`,
  `docs/interfaces/ossie-layer-3.md`, `docs/interfaces/slayer-sql.md`, `docs/interfaces/ossie-compliance.md`,
  `README.md`.
- No new dependency; no change to the architecture model, arc42 files or `index.yaml`.
