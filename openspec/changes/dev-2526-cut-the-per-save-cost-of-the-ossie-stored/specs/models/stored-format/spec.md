## MODIFIED Requirements

### Requirement: Writes to a datasource's documents are serialised and recoverable
Every write to a datasource's documents SHALL hold one lock per datasource folder in the YAML store, and SHALL run in one immediate transaction in the SQLite store, across choosing file names, checking ownership, and creating, patching, renaming, moving and deleting documents. A YAML write that changes more than one existing file, or deletes, renames or moves one, SHALL record a journal in the folder before its first file write and remove it after its last; a write that creates files and changes at most one existing file SHALL record none and SHALL write the created files first. A load that finds a pending journal SHALL read the store as if the journaled operation had completed, without writing; the next write to the datasource, or `slayer storage upgrade`, SHALL complete it. A dataset document SHALL be written before the reference to it is added, and its reference SHALL be removed before the file is deleted.

#### Scenario: Concurrent creation in two models
- **WHEN** two saves create a dataset named `Orders` in model `sales` and a dataset named `orders` in the datasource model at the same time
- **THEN** both datasets are stored in different files and neither save overwrites the other's file

#### Scenario: An interrupted move
- **WHEN** a move of `orders` from model `shop` to model `sales` stops after any one of its file writes
- **THEN** the next load lists `orders` in `sales` only, and the next write to the datasource leaves the files in that state

#### Scenario: An interrupted add
- **WHEN** a save adding dataset `returns` to model `sales` stops after writing `returns.dataset.yaml`
- **THEN** the next load shows no dataset `returns` and warns naming `returns.dataset.yaml`
