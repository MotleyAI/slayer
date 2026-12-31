## Why

`validate_datasets` trial-executes an `sql`-mode dataset's raw source text, so a source holding a Mode-A `{? ?}` block or a `{var}` placeholder is refused by the database and the dataset is proposed for deletion as schema drift, though every query over it works (DEV-2944). The cause is structural: four sites send or parse a source for the database and each handles placeholders on its own, while queries bind them through one path.

## What Changes

- One bound source: an `sql`-mode source is bound exactly as a query passing no variables binds it (blocks resolved under the dataset's `query_variables`, bare `{var}` bound as literals from them), or reported as unbindable with its reason. Every site below reads it.
- Drift (`validate_datasets` and query-time attribution): the trial runs the bound source. A source that cannot be bound is not trial-run and is never reported as drift; explicit validation lists it as a report-only `source_not_checked` finding.
- Ingest re-typing: a parameterized source that binds is re-typed like any `sql`-mode source instead of being skipped.
- Save time: a parameterized source that binds is trial-executed and a reachable rejection refuses the save. **BREAKING**: such a source, broken under its defaults, saved before and is now refused.
- Unknown-type resolution: an untyped field over a parameterized source that binds is typed from the bound source.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/schema-drift`: parameterized `sql` sources are drift-checked on their bound text; the new `source_not_checked` finding; the list re-type requirement no longer exempts a source that binds.
- `models/save-validation`: the parameterized-source requirement trial-executes a source that binds and skips only one that cannot be bound.
- `models/semantic-model-documents`: unknown types over a parameterized `sql` source resolve from the bound source.

## Impact

- Code: `slayer/sql` (the bound-source function), `slayer/live_schema/schema_drift.py`, `slayer/live_schema/ingestion.py`, `slayer/engine/query_engine.py` (save-time trial), `slayer/engine/unknown_types.py`, `slayer/cli.py` (finding rendering).
- Report shape: `validate_datasets` gains one report-only entry type on every surface (engine, MCP, REST, CLI, Python client).
- Docs: `docs/concepts/schema-drift.md`, `docs/examples/schema-drift.md`, the references enumerating findings, the MCP `validate_datasets` description.
- Architecture: no model or arc42 edit; `sql -> core`, `sql -> ir`, `engine -> sql` and `live_schema -> sql` are declared.
