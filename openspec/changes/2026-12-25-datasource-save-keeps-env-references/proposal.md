## Why

A newcomer run (Dec 2026) created a datasource with `'${DB_PASSWORD}'` as the docs say. One MCP
`edit_datasource(name, description=…)` call then wrote the plain password into `datasources/<name>.yaml`, a file
that goes to git. `get_datasource` returns the config with its references resolved, and the edit saved that copy.

## What Changes

- `save_datasource` keeps each stored `${VAR}` value whose resolved form is what is being saved, so every
  read-modify-save path (MCP `edit_datasource`, REST, Python) keeps the reference.

## Capabilities

### Modified Capabilities
- `storage/custom-backends`: new requirement "A datasource save keeps the stored environment references".

## Impact

- `slayer/storage/base.py` (`_with_stored_env_spellings`), `slayer/core/models.py` (`env_resolved`).
- Docs: `docs/configuration/datasources.md`.
