## Why

A newcomer run (Dec 2026) found CLI defaults that cost agents a retry or a wrong digit: `slayer inspect orders`
failed with "the following arguments are required: --type" although the reference names the kind, and the
default table output printed a count of 51,805 as `52K`, which agents copied into answers.
`slayer serve` listened on `0.0.0.0` by default with no sign-in.

## What Changes

- `slayer inspect` infers `--type` from the reference when it can.
- `slayer query` tables show exact values; `--abbreviate-numbers` restores the display format. **BREAKING** for a
  script that parsed the formatted table.
- `slayer serve` binds `127.0.0.1` by default and warns on a wider bind. **BREAKING** for a deployment that relied
  on the `0.0.0.0` default (the Docker image passes `--host 0.0.0.0` already).

## Capabilities

### Modified Capabilities
- `cli/commands`: new requirements "slayer inspect infers the kind its reference names" and "slayer serve binds
  this machine only by default"; "Query table output applies number formats" now applies them under
  `--abbreviate-numbers` only.
- `queries/ossie-l3-binding`: "Strict results carry their columns in order" — the CLI table carries formats under
  `--abbreviate-numbers`.

## Impact

- `slayer/cli.py`, `slayer/inspect/service.py` (`InspectService.inferred_entity_type`),
  `slayer/engine/query_engine.py` (`SlayerResponse.formatted_rows(exact=...)`).
- Docs: `docs/reference/cli.md` (generated), `docs/reference/mcp.md`, `docs/getting-started/cli.md`.
