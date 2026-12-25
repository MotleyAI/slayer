## Why

A newcomer run (Dec 2026) found CLI defaults that cost agents a retry or a wrong digit: `slayer inspect orders`
failed with "the following arguments are required: --type" although the reference names the kind.

## What Changes

- `slayer inspect` infers `--type` from the reference when it can.

## Capabilities

### Modified Capabilities
- `cli/commands`: new requirement "slayer inspect infers the kind its reference names".

## Impact

- `slayer/cli.py`, `slayer/inspect/service.py` (`InspectService.inferred_entity_type`).
- Docs: `docs/reference/cli.md` (generated).
