## Why

A newcomer run (Dec 2026) found CLI defaults that cost agents a retry or a wrong digit: `slayer inspect orders`
failed with "the following arguments are required: --type" although the reference names the kind, and the
default table output printed a count of 51,805 as `52K`, which agents copied into answers.

## What Changes

- `slayer inspect` infers `--type` from the reference when it can.
- `slayer query` tables show exact values; `--abbreviate-numbers` restores the display format.

## Capabilities

### Modified Capabilities
- `cli/commands`: new requirements "slayer inspect infers the kind its reference names" and "slayer query tables
  show exact numbers".

## Impact

- `slayer/cli.py`, `slayer/inspect/service.py` (`InspectService.inferred_entity_type`),
  `slayer/engine/query_engine.py` (`SlayerResponse.formatted_rows(exact=...)`).
- Docs: `docs/reference/cli.md` (generated).
