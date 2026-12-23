## ADDED Requirements

### Requirement: Pre-2.0 stored forms load with a 3.0 deprecation

A stored form is pre-2.0 when no SLayer 2.x release wrote it: a dataset stored below version 30, a datasource config below version 3, a memory below version 14 or an embedding below version 2 (the versions SLayer 2.0.0 wrote); a query a document embeds follows its document. Loading a pre-2.0 dataset, memory or datasource SHALL still upgrade it in memory, and its upgrade warning (› A load warns when a document needs upgrading) SHALL also report the upgrade path as deprecated, removed in SLayer 3.0, naming `slayer storage upgrade`: its structured form SHALL carry `removal` `"3.0"`, and it SHALL be emitted as a `FutureWarning` that is still the stored-upgrade warning, one per document per storage instance, so the CLI prints it as one `Deprecated: …` line. A document in a form SLayer 2.x writes, every semantic-model document and every ontology document SHALL warn exactly as before, with no `removal` and no `FutureWarning`.

Opening a store SHALL keep performing its one-time pre-2.0 moves (the YAML pre-v4 flat-layout move, the legacy memory-file split, the legacy embedding and counter file renames, and each SQLite table rebuild of a schema no SLayer 2.x release wrote), and reading an embedding below version 2 SHALL still convert it; each SHALL emit exactly one `FutureWarning` per store open when it applies, naming SLayer 3.0. A store-opening move of a schema SLayer 2.x wrote SHALL emit no `FutureWarning`.

`slayer storage upgrade` and the entry point for documents SLayer does not own SHALL emit none of these warnings, the store-opening moves included.

#### Scenario: A pre-2.0 dataset warns with the deprecation
- **WHEN** a dataset stored at version 15 is loaded three times through one storage instance
- **THEN** exactly one warning is emitted; it is a `FutureWarning`, its structured form is `stored_upgrade_needed` with `removal` `"3.0"`, and its message names the dataset, its datasource, SLayer 3.0 and `slayer storage upgrade`

#### Scenario: A pre-2.0 memory and datasource warn with the deprecation
- **WHEN** a memory stored at version 4 and a datasource config stored at version 2 are loaded
- **THEN** each emits exactly one `FutureWarning` stored-upgrade warning with `removal` `"3.0"`, naming the document, SLayer 3.0 and `slayer storage upgrade`

#### Scenario: A 2.x form warns as before
- **WHEN** a dataset stored at version 30, a memory at version 14 and a datasource config at version 3 are loaded
- **THEN** each emits its stored-upgrade warning as before, with no `removal` and no `FutureWarning`

#### Scenario: Released stores fall on the right side of the boundary
- **WHEN** the committed 0.10.2, 1.8.2 and 1.10.0 stores and the committed 2.0.0 store are each opened and fully loaded
- **THEN** every document of the 1.x and 0.10.2 stores that warns carries the 3.0 deprecation, and no document of the 2.0.0 store does

#### Scenario: Semantic-model and ontology upgrades stay undeprecated
- **WHEN** a semantic-model document with a `dialects` key and an ontology in the shape before Ossie 0.3.0 are loaded
- **THEN** each emits its stored-upgrade warning with no `removal` and no `FutureWarning`

#### Scenario: A pre-v4 flat-layout store warns once when opened
- **WHEN** a YAML store in the pre-v4 flat layout is opened
- **THEN** its files move as before and exactly one `FutureWarning` naming SLayer 3.0 reports the move; opening it again emits none

#### Scenario: A v1 embedding warns once per store open
- **WHEN** a store holding several embeddings stored at version 1 is opened and they are read through single, batch and per-dataset reads
- **THEN** they convert as before and exactly one `FutureWarning` naming SLayer 3.0 is emitted

#### Scenario: The CLI prints one line per pre-2.0 document
- **WHEN** a CLI command loads a store holding two pre-2.0 datasets
- **THEN** stderr carries exactly one `Deprecated: …` line per dataset

#### Scenario: The upgrade command is quiet
- **WHEN** `slayer storage upgrade` runs on a pre-v4 flat-layout YAML store holding version-15 datasets, a version-4 memory and version-1 embeddings
- **THEN** it upgrades the store and emits no `FutureWarning` and no stored-upgrade warning
