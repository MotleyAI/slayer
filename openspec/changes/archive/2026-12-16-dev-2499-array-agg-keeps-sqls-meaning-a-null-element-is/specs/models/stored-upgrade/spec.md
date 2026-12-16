## ADDED Requirements

### Requirement: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning

Every `ARRAY_AGG(DISTINCT x)` (the callee and `DISTINCT` in any letter case) in text stored before `ARRAY_AGG` took SQL's meaning SHALL keep the meaning it had: `collect(x)`. This SHALL hold at every nesting depth and in every place stored Mode B text lives:
- a stored dataset's fields, metrics and filters, and the stages of its `source_queries`;
- a saved query, all its stages included;
- a memory's queries.

A custom aggregation's formula is SQL the database runs as written; it SHALL NOT be rewritten.

These SHALL be upgraded by their own version (the `SlayerModel`, `SlayerQuery` and `Memory` versions this change introduces), rewriting the text in place to `collect(x)`.

A stored semantic-model or dataset document SHALL be upgraded when its datasource was stored at a datasource version below the one this change introduces:
- Text an entity's `SLAYER` entry already holds SHALL be rewritten in place to `collect(x)`.
- An Ossie core expression holding it — a field's or a metric's `sql`, an `OSSIE_SQL_2026` entry or an `ANSI_SQL` entry, on a dataset field, a dataset metric or a model-scoped metric — SHALL keep its text byte for byte. SLayer's reading SHALL be held instead in that entity's `SLAYER` entry, as SLayer's own definition fingerprinted against the core expression, so a later change to the core text by another tool drops it.

The upgrade SHALL apply in memory on every load and warn per "A load warns when a document needs upgrading". `slayer storage upgrade`, and the first write to the datasource's documents (an import included), SHALL persist it for every document of the datasource and stamp the datasource's version, in one write under `models/stored-format` › Writes to a datasource's documents are serialised and recoverable; no other write, a datasource config save included, SHALL stamp that version. After it, a reload SHALL warn nothing, and saving every entity unchanged SHALL store every file byte for byte as before. Fresh input SHALL keep SQL's meaning: a query, a save, variable-bound text, and every `slayer import-osi` import or re-import, which carries no earlier override.

#### Scenario: A stored dataset metric keeps its value
- **WHEN** a DuckDB dataset stored by 2.3.0 has the metric `statuses` with expression `array_agg(distinct status)` over the statuses `paid`, `paid`, NULL and `open`
- **THEN** a query reading it returns `['open', 'paid']`, loading it warns naming the dataset, and after `slayer storage upgrade` its stored expression is `collect(status)`

#### Scenario: A nested stage and a memory keep their values
- **WHEN** a saved query stored by 2.3.0 has a second stage measuring `ARRAY_AGG(DISTINCT status)`, and a memory stored by 2.3.0 holds the same query
- **THEN** both return `['open', 'paid']` before and after `slayer storage upgrade`, which stores each with `collect(status)`

#### Scenario: A stored document keeps its core text
- **WHEN** a DuckDB datasource stored by 2.3.0 holds a document whose dataset metric `statuses` and model-scoped metric `all_statuses` have the portable `sql` `ARRAY_AGG(DISTINCT status)` and `ARRAY_AGG(DISTINCT orders.status)`
- **THEN** both return `['open', 'paid']` before and after `slayer storage upgrade`; afterwards each core `sql` is unchanged byte for byte, each entity's `SLAYER` entry holds `collect`, and a reload emits no upgrade warning

#### Scenario: A quiet, byte-stable upgraded store
- **WHEN** a store upgraded by `slayer storage upgrade` is loaded and every entity is saved unchanged
- **THEN** no upgrade warning is emitted and every stored file is byte for byte as before

#### Scenario: A re-import takes SQL's meaning
- **WHEN** the same document is imported again with `slayer import-osi` after the upgrade
- **THEN** `statuses` returns a list holding `'open'`, `'paid'` and one NULL, and the document holds no `collect` override

#### Scenario: A core text edited elsewhere drops the override
- **WHEN** after the upgrade another tool changes the core `sql` of `statuses` to `ARRAY_AGG(DISTINCT region)`
- **THEN** a query reading `statuses` takes SQL's meaning of the new text

## MODIFIED Requirements

### Requirement: Stored documents in an earlier form SLayer wrote upgrade
A stored semantic-model document, dataset document, ontology document or `SLAYER` payload in an earlier form SLayer wrote that changes how its Ossie core content reads SHALL load: it SHALL be upgraded in memory on every load, the load SHALL warn per "A load warns when a document needs upgrading", and `slayer storage upgrade` SHALL store it in the current form, each part the upgrade does not change kept as written. An ordinary save SHALL store the current form of only the entities it edits. The forms SHALL be exactly these, each read as its requirement specifies: an expression's `dialects` key ("Stored dialects keys are renamed"), a version 1–3 relationship entry ("Released relationship entries upgrade to the core cardinality") and an ontology document in the shape before Ossie 0.3.0 (`ontologies/ontology-documents` › The ontology shape before Ossie 0.3.0 is refused as input and upgraded when stored). Because Ossie's own `version` did not change with these forms, a form SHALL be recognised by its content. A `SLAYER` payload's structural version steps (the version-1 vocabulary, a version-1 or -2 field `sql`, a version-3 payload without `source_kind`) SHALL stay governed by its version (`models/stored-format` › Each Ossie construct is stored as Ossie defines it) and read silently; the listed forms warn wherever they appear, inside an older payload included. A document's `ARRAY_AGG(DISTINCT x)` is no content-recognised form: it SHALL upgrade by its datasource's stored version, per "Stored ARRAY_AGG(DISTINCT) keeps collect's meaning". Any other key Ossie does not define SHALL refuse the document per `models/semantic-model-documents` › Only Ossie's current document shape is accepted natively.

#### Scenario: Only listed forms upgrade
- **WHEN** a stored document holds a field expression with the key `dialects` and another stored document holds a model document key `dataset_refs`
- **THEN** the first loads with one upgrade warning naming it, and the second is unloadable with an error naming the unknown key `dataset_refs`

#### Scenario: The upgrade keeps the rest of the text
- **WHEN** `slayer storage upgrade` runs on a store whose split model's dataset document holds a field with `dialects`
- **THEN** that dataset document holds `nonportable_dialects` and every other byte of every stored file is unchanged

#### Scenario: A stored old-shape ontology upgrades
- **WHEN** `slayer storage upgrade` runs on a store holding ontology `Flights` in the shape before Ossie 0.3.0, written with comments and quoted names
- **THEN** its stored text holds `concepts` and each concept's `name`, every other byte is unchanged, and the next load warns nothing
