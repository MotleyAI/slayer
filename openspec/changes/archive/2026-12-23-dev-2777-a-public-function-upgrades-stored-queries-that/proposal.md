## Why

An embedding host keeps SLayer queries in its own tables: saved charts, tables, deck snapshots and query history hold 1.x
query JSON. SLayer upgrades the queries in its own store on load with their 1.x meaning, but a host has no public way
to do the same, so it gets silent value changes (a stored `created_at <= '2024-12-31'` on a timestamp loses its last
day) and load failures (stored extension fields are refused in 2.x). DEV-2762 (Storyline on SLayer 2.5.0) waits for it.

## What Changes

- New public `async def upgrade_queries(*, queries, storage, data_source=None)` in `slayer.storage.upgrade`, next to
  `upgrade_datasets`: each host-keyed stored query (one dict or a stage list) upgraded with the meaning a load gives a
  memory's query, returned in the current form; one that cannot be upgraded is refused with its reason, the others are
  returned. It writes nothing.
- New `DatasourceNotFoundError` in `slayer.core.errors`, raised when an explicit `data_source` holds no dataset.
- One stored-query upgrade routine shared by memories and `upgrade_queries`.
- A store without raw stored dicts types date-only literals in extension texts from its loaded datasets, and reads its
  granularity renames from its loaded datasource configs; memories loaded through such a store gain both.
- `StorageBackend.qualified_stored_queries` is deprecated (removal in 3.0), naming `upgrade_queries`.
- The 2.0 upgrade guide documents `upgrade_queries` beside `upgrade_datasets`.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/stored-upgrade`: adds the entry point for queries SLayer does not store, and the loaded-object readings of a
  store without raw stored dicts.

## Impact

- Code: `slayer/storage/upgrade.py`, `slayer/storage/base.py` (memory query upgrade, `_stored_datasets`, granularity
  rename table, `qualified_stored_queries`), `slayer/core/errors.py`.
- API: one new public function, result model and error; one public method deprecated.
- Docs: `docs/upgrading/2.0.md` › Python API.
- Tests: the stored-upgrade suite and the integrator suite (`tests/test_integrator_1x_stored_queries.py`).
