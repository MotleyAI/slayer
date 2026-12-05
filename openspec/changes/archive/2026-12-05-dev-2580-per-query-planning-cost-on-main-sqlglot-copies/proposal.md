## Why

Planning and rendering one statement costs 25–70 ms against about 1.5 ms of DuckDB work, and it dominates the unit
suite's remaining time. A profile on `main` @ 09a0c5a33 (`tests/test_law_filter_non_expansion.py`: 66 s of planning
over 1,860 statements) puts most of it in four planner-side hotspots: sqlglot copies deep-copying the datasets that
ride in column `meta`, join-path search recomputing every node's neighbours per route, identifier fitting masking each
text several times, and pydantic re-running domain validators on objects that are already valid.

## What Changes

- sqlglot `meta` payloads (`ReadSite`, `ReadTag`) are frozen and shared, never deep-copied, by a copying transform.
- Join-path search memoises each node's incident edges, the universe's detached datasets and the route search's hop
  lists per statement (query-scoped, identity-keyed); the spine axis edge is built once per axis name; an edge's
  spellings are computed once.
- Identifier fitting masks and tokenises each text once: the masking lexis is cached per dialect, over-limit token
  scans are memoised pure functions, and one emitted statement is masked once across fit, substitution and backstop.
- Every pydantic carrier in `slayer.sql`, `slayer.engine` and `slayer.ir` holds already-valid dataset and query
  objects as `InstanceOf[...]`, never re-validating them; a new system principle and law test enforce it.
- No behaviour changes: no requirement is added or modified (`skip_specs: true`).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. This is a performance change; every specified behaviour stays as it is.

## Impact

- Code: `slayer/sql/zoned_reads.py`, `slayer/sql/_identifier_fit.py`, `slayer/sql/dialects/base.py`,
  `slayer/sql/generator.py`, `slayer/core/relationship_walker.py`, `slayer/core/relationship_search.py`,
  `slayer/core/time_spine.py`, `slayer/engine/query_engine.py`, and the carrier models in `slayer/sql`,
  `slayer/engine` and `slayer/ir`.
- Architecture: `architecture/system.arc42.md` §3 gains principle 14 (carriers hold, never re-check).
- Tests: a new law test, structural tests per hotspot; fixtures that build carriers from raw dicts build real models.
- No API, storage or dependency changes.
