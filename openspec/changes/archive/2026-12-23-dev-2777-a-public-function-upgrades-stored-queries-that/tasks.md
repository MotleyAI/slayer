## 1. Tests (written first; they fail until section 2 is done)

- [x] 1.1 A stored-upgrade test file for the entry point (e.g. `tests/test_upgrade_queries.py`), one test per scenario of
  spec › "Queries SLayer does not store upgrade through a public entry point", over a YAML or SQLite `tmp_path` store with
  `orders`/`customers` and executed rows where the scenario says "returns the rows". The memory-equality scenario stores
  the same dict as a memory's query and compares. Verify: each fails on import of `upgrade_queries` until 2.4.
- [x] 1.2 Same file: the v11 bucket gate — a version-10 stage's custom-granularity call `mid_month(created_at)` comes back
  as `date_trunc('mid_month', …)`, a version-11 stage's is left. Verify: fails until 2.2.
- [x] 1.3 Tests for spec › "A store without raw stored documents upgrades from its loaded ones": a snapshot `StorageBackend`
  test double (loaded datasets and datasource configs only, no raw hooks, empty priority, no memories) for the three
  query scenarios, and a store whose memory rows load but whose raw dataset/datasource dicts are absent for the memory
  scenario. Verify: they fail on today's code (whole-day reading and rename lost).
- [x] 1.4 A `qualified_stored_queries` test for spec › "The stored-stage qualification method is deprecated" (v6, current
  and version-less stage; one `FutureWarning` naming 3.0 and `upgrade_queries`). Verify: fails until 2.5.
- [x] 1.5 `tests/test_integrator_1x_stored_queries.py` in the integrator suite: a 1.x (v6) query set over the fixture's
  v15 models — a `source_model`/`measures` query, a colon spelling, a date-only filter on a timestamp, an extension field,
  a two-stage list — through `tests/_integrator_1x.py`'s `ReadOnlyStorage`, through `AccessFilteredStorage` over a YAML
  store of the same documents (`tests/_storage_upgrade_cli.py`'s `warehouse_store`), and through a snapshot-style store
  of loaded datasets only; every value upgraded, nothing written. Verify: fails on import until 2.4.
- [x] 1.6 The existing memory stored-upgrade tests stay unchanged. Verify: they pass before and after section 2.
- [x] 1.7 `tests/test_upgrade_queries.py`: spec › "Without a datasource name the priority picks a shared population's
  renames", through `upgrade_queries` and through a memory holding the same query. Verify: fails before 2.6.

## 2. Implementation

- [x] 2.1 `slayer/core/errors.py`: `DatasourceNotFoundError(SlayerError)` with `.data_source` and the message of design.md
  decision 11. Verify: the explicit-datasource scenario of 1.1 reaches it.
- [x] 2.2 `slayer/storage/base.py`: factor the stored-stage-list upgrade out of `_upgraded_memory` per design.md decision 8
  (per-stage granularity renames gated by stage version, bucket calls below `_CUSTOM_BUCKET_CALLS_BELOW["SlayerQuery"] =
  11`, then `_converted_queries`); `_upgraded_memory` calls it with its memory-only inputs. Verify: 1.2 and 1.6 pass.
- [x] 2.3 `slayer/storage/base.py`: the loaded-object fallbacks of design.md decision 10 in `_stored_datasets` (with the
  `_INLINING` guard) and the granularity rename table. Verify: 1.3 passes.
- [x] 2.4 `slayer/storage/upgrade.py`: `UpgradedQueries` and `async def upgrade_queries` per design.md decisions 1–6, 12
  (per-value isolation, shape kept, explicit-datasource check, warnings filtered, id as document label, result dumped with
  `without_none(model_dump(mode="json"))`). Verify: 1.1 and 1.5 pass.
- [x] 2.5 `slayer/storage/base.py`: `qualified_stored_queries` emits the 3.0 deprecation through the repo's deprecation
  helpers, behaviour unchanged. Verify: 1.4 passes.
- [x] 2.6 `slayer/storage/base.py`: the granularity-rename scope of a stored query read without a datasource name
  resolves a population several datasources hold as the loader does — an entity-qualified pin, else the first
  priority-listed holder. Verify: 1.7 passes.

## 3. Docs and gates

- [x] 3.1 `docs/upgrading/2.0.md` › Python API, after `upgrade_datasets`: paragraph and example for `upgrade_queries`
  (catching `DatasourceNotFoundError`), plus one line on the `qualified_stored_queries` deprecation. Verify: the doc-check
  tests over `docs/` pass.
- [x] 3.2 Lint, type check and architecture: `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new
  errors vs the baseline), `poetry run la-arch-check`. Verify: all clean.
