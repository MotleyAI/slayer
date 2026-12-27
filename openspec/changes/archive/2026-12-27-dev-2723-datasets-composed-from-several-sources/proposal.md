## Why

SLayer has no dataset built from other datasets. A business object spread over several tables, a set of facts sharing
dimensions, and a curated join of datasets (a Looker explore, a Cube view) each need a hand-written query-backed dataset
today, and the Cube importer writes a view as a copied dataset: fields duplicated, calculated measures dropped, joins one
hop deep. The LookML importer (DEV-2725) is blocked on one object that holds all of these.

## What Changes

- A **composite dataset**: a third source mode of a dataset, `composite`, beside `source` and `source_queries`. It is
  defined over **member** datasets and has one of four row definitions:
  - `key`: the distinct key tuples its members hold (an entity);
  - `shared`: its members' rows, stacked, with **shared relationships** each member fills from its own columns
    (a multi-fact surface);
  - `base`: its base member's rows, the other members joined over relationships that belong to the composite;
  - `relation`: the rows of a joined relation, for full, cross and non-equality joins.
- Members expose fields and metrics by reference, as a subset (`'*'`, `'!name'`), optionally under names of the
  composite itself. A composite carries its own fields, metrics and always-applied filters.
- A composite is a boundary: a query through it reaches only what it declares.
- A read through a composite is rewritten into an ordinary query before planning. No value is computed by a new rule.
- A `shared` composite may mark one shared relationship as time. A member read through the composite then meets the
  time spine on the field the composite binds, not on its stored default.
- A `key` composite may declare one member **complete**; `validate_datasets` checks the declaration against the data.
- A stored composite stays valid: an explicit change that would break it is refused.
- The Cube importer writes every view as a composite dataset, multi-fact views and shared view dimensions included.
  **BREAKING** for re-imports: a Cube view no longer imports as a copied table-backed dataset. Datasets already
  imported are untouched.
- The concept rewrite and the composite rewrite share one builder of "distinct tuples from several sources".
- `architecture/semantics.arc42.md`: Axiom 15 gains the assigned axis; a new Axiom 17 defines composite datasets.

## Capabilities

### New Capabilities

- `models/composite-datasets`: the composite dataset object — its four row definitions, members and what they expose,
  saving, staying valid, access, storage, interfaces and data checks.
- `queries/composite-datasets`: reading through a composite — names, the boundary, rows, member rows, filters, and its
  use as a population, a relationship target, a member and a joined-relation operand.

### Modified Capabilities

- `queries/time-spine`: a member read through a composite that binds a time shared relationship takes that field as
  its axis.
- `importers/cube-import`: a view imports as a composite dataset; the copied "view facade" requirement is removed.
- `importers/osi-export`: a composite dataset exports with its definition in the `SLAYER` entry.

## Impact

- `slayer/core`: the dataset model (a third source mode and its member, binding and exposure models), the shared
  tuple-union builder, typed errors for the boundary and for unresolved composites.
- `slayer/engine`: the composite rewrite beside the concept rewrite; the source bundle, population inference, row-level
  reads and save validation learn the third mode; `validate_datasets`.
- `slayer/ontology`: the concept rewrite calls the shared builder; no behaviour change.
- `slayer/storage`: document mapping and the `SLAYER` entry, the dependents guard, access filtering.
- `slayer/live_schema`: a composite as a broken dependent under drift.
- `slayer/cube`: view parsing (`shared`, `dimension_remap`, view measures and dimensions) and conversion.
- Interfaces: MCP `create_dataset` / `edit_dataset` / `inspect` / `datasets_summary`, REST, CLI, the Python client,
  search, the SQL catalog and BI facade, GraphQL.
- Docs: a new concept page, `datasets.md`, `time.md`, `cube_import.md`, the reference pages and the MCP help memory.
- Stored format: a composite's `SLAYER` payload is version 5; every other payload stays version 4; no migration.
