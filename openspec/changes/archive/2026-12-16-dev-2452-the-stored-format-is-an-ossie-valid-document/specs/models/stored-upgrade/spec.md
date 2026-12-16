## ADDED Requirements

### Requirement: Every released store upgrades into a quiet store that a save leaves unchanged
A committed store written by each of SLayer 0.10.2, 1.8.2, 1.10.0, 2.0.0, 2.1.0, 2.2.0 and 2.3.0 itself, in YAML and in SQLite, SHALL be upgraded whole by `slayer storage upgrade`. The 2.1.0, 2.2.0 and 2.3.0 stores SHALL each hold an ontology and a mapping document, the releases that store them. For each store:
- the upgrade SHALL exit 0, except that the 2.1.0 store exits 1 reporting only its document holding `::`, which stays unloadable per "Stored documents in an earlier form SLayer wrote upgrade";
- a load afterwards SHALL emit no upgrade warning, and every mapping SHALL resolve;
- saving every dataset, model, ontology and mapping unchanged SHALL leave every stored file and row byte-identical, SLayer's own files included;
- a second upgrade SHALL change no byte;
- every resolved model, ontology and mapping document SHALL pass upstream's validator;
- every query recorded from the release SHALL return the release's rows.

#### Scenario: A released store upgrades and stays put
- **WHEN** `slayer storage upgrade` runs on the committed 2.3.0 store, the store is reloaded, and every entity is saved unchanged
- **THEN** the upgrade exits 0, the reload warns nothing, the ontology and its mapping resolve, every file and row is byte-identical to the upgraded store, and every recorded query returns 2.3.0's rows

#### Scenario: The 2.1.0 store reports only its tightened document
- **WHEN** `slayer storage upgrade` runs on the committed 2.1.0 store
- **THEN** it exits 1 reporting only the document holding `amount::int`, every other document is upgraded, and the reload warns nothing

## MODIFIED Requirements

### Requirement: Stored documents in an earlier form SLayer wrote upgrade
A stored semantic-model document, dataset document, ontology document or `SLAYER` payload in an earlier form SLayer wrote that changes how its Ossie core content reads SHALL load: it SHALL be upgraded in memory on every load, the load SHALL warn per "A load warns when a document needs upgrading", and `slayer storage upgrade` SHALL store it in the current form, each part the upgrade does not change kept as written. An ordinary save SHALL store the current form of only the entities it edits. The forms SHALL be exactly these, each read as its requirement specifies: an expression's `dialects` key ("Stored dialects keys are renamed"), a version 1–3 relationship entry ("Released relationship entries upgrade to the core cardinality") and an ontology document in the shape before Ossie 0.3.0 (`ontologies/ontology-documents` › The ontology shape before Ossie 0.3.0 is refused as input and upgraded when stored). Because Ossie's own `version` did not change with these forms, a form SHALL be recognised by its content. A `SLAYER` payload's structural version steps (the version-1 vocabulary, a version-1 or -2 field `sql`, a version-3 payload without `source_kind`) SHALL stay governed by its version (`models/stored-format` › Each Ossie construct is stored as Ossie defines it) and read silently; the listed forms warn wherever they appear, inside an older payload included. Any other key Ossie does not define SHALL refuse the document per `models/semantic-model-documents` › Only Ossie's current document shape is accepted natively.

#### Scenario: Only listed forms upgrade
- **WHEN** a stored document holds a field expression with the key `dialects` and another stored document holds a model document key `dataset_refs`
- **THEN** the first loads with one upgrade warning naming it, and the second is unloadable with an error naming the unknown key `dataset_refs`

#### Scenario: The upgrade keeps the rest of the text
- **WHEN** `slayer storage upgrade` runs on a store whose split model's dataset document holds a field with `dialects`
- **THEN** that dataset document holds `nonportable_dialects` and every other byte of every stored file is unchanged

#### Scenario: A stored old-shape ontology upgrades
- **WHEN** `slayer storage upgrade` runs on a store holding ontology `Flights` in the shape before Ossie 0.3.0, written with comments and quoted names
- **THEN** its stored text holds `concepts` and each concept's `name`, every other byte is unchanged, and the next load warns nothing

### Requirement: slayer storage upgrade persists the current format

`slayer storage upgrade` SHALL bring every stored document that needs it to the current format, through the same upgrade a load applies. The documents are datasets, semantic-model documents, ontology documents, saved queries, memories and datasources, optionally limited by `--data-source`. Each changed document SHALL be written with its upgraded content and without the semantic checks of a client save, so a legacy document that loads (for instance one holding a cycle or a fanning reference) is upgraded rather than refused. A document SHALL be written only if its stored form is unchanged since the upgrade read it. Otherwise it SHALL be reported as a conflict and left as it is. Documents SHALL be written in no particular order, and no document SHALL be held back because another was refused, conflicted or unreadable. `--dry-run` SHALL print, per document, the difference the upgrade would make and SHALL write no document; opening the store still performs its one-time layout moves.

A document the upgrade cannot complete SHALL be reported with its identity and the reason, and SHALL be left untouched, while every other document is upgraded. The command SHALL then exit 1. Such documents include:
- one that fails to load, including a memory file that is not UTF-8 text;
- one with field `sql` waiting for a datasource dialect that neither the store nor `--datasource-type NAME=TYPE` supplies;
- one below version 8 whose datasource cannot be reached for type refinement.

`--datasource-type NAME=TYPE`, repeatable, SHALL supply the dialect of a datasource the store holds no config for.

#### Scenario: An old store upgrades
- **WHEN** `slayer storage upgrade` runs on a store holding v15 datasets, a v15 memory and a datasource
- **THEN** every document is stored at the current version, loading the store afterwards emits no upgrade warning, every query returns what it returned before, and the command exits 0

#### Scenario: A dry run shows the change and writes nothing
- **WHEN** `slayer storage upgrade --dry-run` runs on the same store
- **THEN** it prints each document's difference, every stored document's content is unchanged, and the command exits 0

#### Scenario: A legacy cycle is upgraded, not refused
- **WHEN** the store holds a dataset written before the current version whose derived fields form a cycle that a client save would refuse
- **THEN** the upgrade stores it at the current version

#### Scenario: A dataset waiting for its dialect
- **WHEN** the store holds a v15 dataset with field `sql` `UPPER(status)` and no config for its datasource
- **THEN** the upgrade reports the dataset and leaves it untouched, upgrades every other document and exits 1; run again with `--datasource-type warehouse=duckdb`, it upgrades the dataset and exits 0

#### Scenario: A corrupt document does not stop the others
- **WHEN** one stored dataset is corrupt and the others are valid
- **THEN** the valid ones are upgraded, the corrupt one is reported and untouched, embeddings are preserved, and the command exits 1

#### Scenario: An undecodable memory file does not stop the others
- **WHEN** a YAML store holds one memory file that is not UTF-8 text beside a valid v15 memory and a v15 dataset
- **THEN** a whole-store run reports that memory by its id and leaves it untouched, upgrades the others and exits 1; a `--data-source` run upgrades the dataset without failing on the memory

#### Scenario: A concurrent edit is not overwritten
- **WHEN** a document is changed in the store after the upgrade read it and before it would write it
- **THEN** the upgrade reports a conflict for it, leaves the newer content in place and exits 1

#### Scenario: An interrupted settle converges
- **WHEN** an upgrade that renames a datasource's library-colliding granularity is interrupted after writing some documents, whichever they are
- **THEN** a second run completes the rename and leaves one consistent store

#### Scenario: A refused dependent holds its datasource's rename
- **WHEN** a datasource defines the granularity `left`, one dependent dataset upgrades and another conflicts
- **THEN** the datasource is not held back: it is stored with `left_granularity` and `renamed_from: left`, which keeps the rename for the conflicted dataset; the command exits 1, the conflicted dataset still loads with `left_granularity`, and a later run that can complete it leaves one consistent store

#### Scenario: A concurrent edit of an old-shape ontology is not overwritten
- **WHEN** an ontology stored in the shape before Ossie 0.3.0 is changed after the upgrade read it and before it would write it
- **THEN** the upgrade reports a conflict for it, leaves the newer text in place and exits 1
