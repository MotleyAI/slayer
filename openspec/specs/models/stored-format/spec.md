# models/stored-format Specification

## Purpose
Defines what the YAML and SQLite stores write for datasets, relationships and models: Ossie model and dataset documents laid out as Ossie multi-file models, one datasource model per datasource, and the stored form of every Ossie construct, fixed so that a store needs no further format migration before SLayer follows Ossie 0.4.0.

## Requirements

### Requirement: Every stored dataset is an Ossie dataset in its datasource's folder
The YAML store SHALL keep each datasource's datasets, relationships and models in `semantic_models/<data_source>/`, as Ossie documents recognised by content:
- a **model document** is an Ossie document whose `datasets` entries are each an inline dataset or a reference (`name` and `iri`) to a dataset document, as Ossie's multi-file models define it; it is **split** when at least one entry is a reference, and **flat** otherwise;
- a **dataset document** holds `version` and one `dataset`, and is referenced from `datasets` of exactly one model document of the same folder.

A model SLayer creates SHALL be split: the datasource model, and a model created from a list of datasets. A model stored from a text the user gives (saved, created from content, or imported) SHALL keep the layout the text is written in, and every stored model SHALL keep its layout until "A model's layout is switched explicitly" switches it. A dataset a save adds to a model SHALL be stored inline in its `datasets` when the model document is flat, and as a new dataset document referenced from its `datasets` when the model document is split. No text SLayer writes SHALL hold the key `dataset_refs`.

The SQLite store SHALL hold the same documents, as their text exactly as written, in a `documents` table keyed by datasource and the file name the YAML store would use. Datasource configs, the datasource priority, memories and embeddings are not part of this layout and SHALL keep their 2.0 storage.

#### Scenario: A standalone dataset is a dataset document
- **WHEN** `create_dataset` saves dataset `orders` of datasource `shop` without a `semantic_model`
- **THEN** `semantic_models/shop/orders.dataset.yaml` holds `version` and the dataset `orders` as an Ossie dataset, and the model document `shop` holds the entry `{name: orders, iri: orders.dataset.yaml}` in `datasets` and no `dataset_refs` key

#### Scenario: SQLite holds the same texts
- **WHEN** the same save runs against a SQLite store
- **THEN** the `documents` table holds the text of `orders.dataset.yaml` and of the model document `shop`, under those file names for datasource `shop`

### Requirement: The datasource model holds every dataset not in a named document
The model whose `name` equals its datasource's name SHALL be the datasource model. It SHALL hold every dataset of the datasource that no other model holds, each stored as "Every stored dataset is an Ossie dataset in its datasource's folder" stores a dataset a save adds to a model. Relationships among its datasets SHALL be its core `relationships` when Ossie can express their cardinality, and held in their declaring dataset's `SLAYER` entry when it cannot (`models/semantic-model-documents` › Relationships Ossie cannot express live in the dataset's SLAYER entry). A relationship between datasets of two different models SHALL be held in the `SLAYER` entry of the model document holding its `from` dataset. The datasource model SHALL be created by the first save that adds a dataset to it, and SHALL be deleted when its last dataset leaves it. It SHALL be a semantic model like any other: listed, inspected, edited (description, `ai_context`, model-scoped metrics, relationships) and deleted, with the same cascade, through every semantic-model surface. Creating a document whose name equals that of an existing datasource model (`create_semantic_model`, or an import adding a document) SHALL be refused as a name collision; replacing the datasource model's text SHALL be a replace like any other, and saving a document named like the datasource when it has no datasource model SHALL create it.

#### Scenario: A model-scoped metric over standalone datasets
- **WHEN** datasource `shop` holds datasets `orders` and `customers` in no named document, and `edit_semantic_model(name="shop", data_source="shop")` adds the metric `revenue_per_customer` with expression `SUM(orders.amount) / COUNT(DISTINCT customers.id)`
- **THEN** a query naming `revenue_per_customer` returns its value, and `semantic-models list` lists `shop`

#### Scenario: The last dataset leaving deletes the datasource model
- **WHEN** the only dataset of datasource model `shop` is deleted
- **THEN** the datasource model `shop` no longer exists

### Requirement: A dataset moves between models by its reference
Moving a dataset from one model of a datasource to another (`create_semantic_model` with `datasets` and `edit_semantic_model` with `add_datasets`, each taking a dataset from any model of the datasource, the datasource model included) SHALL move its reference entry from the one model's `datasets` to the end of the other's, with the relationships it takes part in, and SHALL leave the text of its dataset document unchanged. A dataset declared inline in a model document SHALL stay inline when the model is edited.

#### Scenario: A move keeps the dataset file
- **WHEN** `create_semantic_model(name="sales", data_source="shop", datasets=["orders"])` moves `orders` out of the datasource model `shop`
- **THEN** the text of `orders.dataset.yaml` is unchanged, `sales` references it from `datasets`, `shop` no longer does, and `orders` answers queries as before

#### Scenario: A move back into the datasource model
- **WHEN** `edit_semantic_model(name="shop", data_source="shop", add_datasets=["orders"])` runs while `orders` belongs to `sales`
- **THEN** `orders` belongs to the datasource model `shop`, as the last entry of its `datasets`, and the text of its dataset document is unchanged

### Requirement: Stored file names are derived from names and recorded in the reference
A new model document SHALL be stored as `<stem>.semantic_model.yaml` and a new dataset document as `<stem>.dataset.yaml`. `<stem>` SHALL be the entity's name when the name is made only of ASCII letters, digits, `_` and `-`, and otherwise the name with every other UTF-8 byte percent-encoded. A stem longer than 120 bytes, one equal to a Windows-reserved device name, or one equal, ignoring case, to an existing entry of the folder SHALL be cut to fit and get `-` followed by the first 12 hexadecimal digits of the SHA-256 of the name. The file name SHALL be recorded, percent-encoded as a single path segment, as the dataset document's `iri`, and SHALL be kept while the entity keeps its name. A model document stored by 2.0 SHALL keep its file name.

#### Scenario: A name that is not a file name
- **WHEN** a dataset named `orders/2024 Q1` is saved
- **THEN** its file is `orders%2F2024%20Q1.dataset.yaml`, its `iri` is that file name percent-encoded once more, and the dataset reads back named `orders/2024 Q1`

#### Scenario: Names differing only in case
- **WHEN** datasets `"Orders"` and `orders` are saved to one datasource on a case-insensitive file system
- **THEN** they get two different files, each reached through its own `iri`

### Requirement: Writes to a datasource's documents are serialised and recoverable
Every write to a datasource's documents SHALL hold one lock per datasource folder in the YAML store, and SHALL run in one immediate transaction in the SQLite store, across choosing file names, checking ownership, and creating, patching, renaming, moving and deleting documents. A YAML write that changes several files SHALL record a journal in the folder before its first file write and remove it after its last. A load that finds a pending journal SHALL read the store as if the journaled operation had completed, without writing; the next write to the datasource, or `slayer storage upgrade`, SHALL complete it. A dataset document SHALL be written before the reference to it is added, and its reference SHALL be removed before the file is deleted.

#### Scenario: Concurrent creation in two models
- **WHEN** two saves create a dataset named `Orders` in model `sales` and a dataset named `orders` in the datasource model at the same time
- **THEN** both datasets are stored in different files and neither save overwrites the other's file

#### Scenario: An interrupted move
- **WHEN** a move of `orders` from model `shop` to model `sales` stops after any one of its file writes
- **THEN** the next load lists `orders` in `sales` only, and the next write to the datasource leaves the files in that state

### Requirement: A model that does not resolve is isolated
A model document whose datasets do not resolve SHALL be unloadable with a typed error naming the model document and each file involved, following `models/document-isolation`. An entry of `datasets` holding an `iri` is a reference. The rule covers a reference that lacks `name` or holds a key other than `name` and `iri`; one whose `iri` is not one path segment of the folder; one naming a file that is missing, differs in case from the folder's entry, is not a regular file, or leads out of the folder; one naming a file that is not YAML or JSON, or not a dataset document; one whose dataset `version` or `name` differs from the model or the reference; two references to one file; and a dataset name the model holds more than once. A dataset document referenced by two models SHALL follow the collision rule of `models/semantic-model-documents`. A dataset document no model references SHALL be ignored by loads, with a structured load warning naming its file.

#### Scenario: A reference to a missing file
- **WHEN** model `sales` holds the `datasets` entry `{name: returns, iri: returns.dataset.yaml}` and that file does not exist
- **THEN** `sales` is unloadable with an error naming `sales` and `returns.dataset.yaml`, and the datasource's other models load

#### Scenario: A reference without a name
- **WHEN** model `sales` holds the `datasets` entry `{iri: orders.dataset.yaml}` and that file is a valid dataset document
- **THEN** `sales` is unloadable with an error naming `sales` and the entry, and the datasource's other models load

#### Scenario: A stray dataset document
- **WHEN** `semantic_models/shop/` holds `draft.dataset.yaml` that no model references
- **THEN** no dataset `draft` is visible, and loading the datasource warns naming `draft.dataset.yaml`

### Requirement: Each Ossie construct is stored as Ossie defines it
Every dataset, field, metric, relationship and model SHALL be stored with its Ossie-expressible content in Ossie core and its SLayer-only content in its `SLAYER` entry, never approximated in core:
- `source`: as written, a string or a `{kind: table, identifier: [...]}` object; a string SLayer writes is the table reference spelled per `models/table-names` or the query; the queries of a query-backed dataset and every row filter in the `SLAYER` entry;
- `primary_key` and `unique_keys` at dataset level, composite keys included; a key naming a field core does not hold in the dataset's `SLAYER` entry;
- `nonportable_extensions` at model, dataset, field, metric and relationship level, every other vendor's entry kept as written;
- `ai_context` at every level, as written;
- `dimension.is_time` as written, and absent when it was never set;
- every `expression.nonportable_dialects` entry, including entries for dialects SLayer cannot run; an entry SLayer derives in memory at load SHALL never be stored;
- a relationship in its declared direction with its `cardinality` (`OneToMany`, `OneToOne`; none for many-to-one unless the stored text spells `ManyToOne`), a many-to-many or unset-cardinality relationship between datasets of one model in its declaring dataset's `SLAYER` entry, and a relationship between datasets of two models, whatever its cardinality, in the `SLAYER` entry of the model holding its `from` dataset;
- `datatype` as written; a list type as `Opaque` with the list type in the `SLAYER` entry;
- a field's and a metric's display label as `display_name`, and every `extended_metadata` property (`group_labels`, `hidden`, `desired_direction`, `default_aggregation`, `default_time_granularity`) in core, as `models/extended-metadata` specifies; a field's Ossie `label` as written.

SLayer's versioning of what it stores SHALL be the `version` of each `SLAYER` payload; a document whose entities carry no `SLAYER` entry SHALL read as current. Each `SLAYER` entry SHALL be `{vendor_name: SLAYER, data}` with `data` holding `version` (4; 5 for a payload holding `source.composite`, a condition or a range key, the first version that reads them), `kind`, `entity`, `fingerprint` and, by kind:
- `field`: `field` with `expression`, `filter`, `datatype`, `format`, `granularity`, `time_zone`, `allowed_aggregations`, `meta`, `element_type`, `db_type`, `sampled`, `sampled_values`, `distinct_count`, `not_null`;
- `dataset`: `source` (`sql_table`, `source_kind`, `sql`, `filters`, `source_queries`, `query_variables`, `composite`), `hidden`, `access_tags`, `default_time_dimension`, `meta`, `aggregations`, `fields`, `metrics`, `relationships` (SLayer-only members, many-to-many and unset-cardinality relationships among them, each with its cardinality), `enforced_keys`, `enforced_not_null`, and `primary_key` and `unique_keys` (only the keys naming a field core does not hold; a field member carries no key flag);
- `metric`: `dataset` and `metric`;
- `relationship`: `declarations`, each a `dataset` (the relationship's `from`) and a `relationship` carrying no cardinality, its fingerprint covering the core `cardinality` (absent read as `ManyToOne`);
- `semantic_model`: `metrics` (model-scoped metrics core cannot hold), `relationships` (relationships whose `from` dataset it holds and whose `to` dataset another model holds) and `documents` (boundaries of a merged export).

A payload SLayer writes SHALL be minimal: it SHALL hold no key whose value is the key's default (the value it has when unset, such as `false` or an empty list), at any depth, the members of its `fields`, `metrics` and `relationships` included. An entity SHALL get no `SLAYER` entry when its entry would hold nothing core does not already hold: a named relationship whose SLayer settings are all defaults, or a dataset metric whose content core holds entirely. The `fingerprint` SHALL be fingerprint version 2, computed over the payload's minimal form and the entity's core content, so a fuller payload and its minimal form have one fingerprint version-2 value; a fingerprint version 1, as 2.x wrote it, SHALL keep verifying as it did.

A version-3 payload SHALL read as version 4 without `source_kind`, each embedded expression's `dialects` key read as `nonportable_dialects`; a field payload's `hidden` and a metric payload's label, as a payload written before this release holds them, SHALL read as the entity's `extended_metadata.hidden` and `display_name`, which a save of the entity writes in core; a field payload's `sql`, as payload versions 1 and 2 hold it, SHALL read as its expression; a `primary_key` or `unique` flag on a field member of a dataset payload, as payload versions 1–3 hold it, SHALL read as the dataset's key; a payload holding default values SHALL read as its minimal form; a version 1–3 relationship payload SHALL read as `models/stored-upgrade` › Released relationship entries upgrade to the core cardinality specifies.

This shape SHALL NOT change without a new payload version that every later release reads.

#### Scenario: Constructs survive a round trip
- **WHEN** an Ossie document whose datasets carry a string `source`, a composite `primary_key`, a two-field `unique_keys` entry, a `SNOWFLAKE` extension on a field, `ai_context` on a relationship, `is_time: false` on a `Date` field, a `BIGQUERY` dialect entry, an `OSSIE_SQL_2026` dialect entry, a `Decimal`, a `Time` and a `DateTimeTz` field, a field `label`, a structured `source` with a part holding a dot, and on a field and a metric a `display_name` and every `extended_metadata` property is imported, stored in YAML and in SQLite, loaded, saved unchanged and exported
- **THEN** each of these appears in the export exactly as in the original

#### Scenario: A key over a SLayer-only field is stored in the SLAYER entry
- **WHEN** a dataset whose field `region` reads a joined dataset, and so lives in the dataset's `SLAYER` entry, is saved with `unique_keys: [[order_id], [region, line_number]]`
- **THEN** core holds `unique_keys: [[order_id]]`, the `SLAYER` entry holds `unique_keys: [[region, line_number]]`, and the dataset loads with both keys

#### Scenario: A released payload's field flags read as keys
- **WHEN** a document stored by 2.3 holds a version-3 dataset payload whose field members `a` and `b` each set `primary_key: true`
- **THEN** the dataset loads with the primary key `[a, b]` and no upgrade warning

#### Scenario: A load's derived dialect entry is not stored
- **WHEN** a field whose only expression is a `SNOWFLAKE` entry is loaded on a DuckDB datasource, and its description is edited
- **THEN** the stored field holds its original expression and no other dialect entry

#### Scenario: A released field's hidden flag moves to core on save
- **WHEN** a document stored by 2.3 holds a field whose version-3 `SLAYER` entry sets `hidden: true`, and the field's description is edited
- **THEN** the field loads hidden, and the saved field holds `extended_metadata: {hidden: true}` and no `hidden` in its `SLAYER` entry

#### Scenario: A payload holds no defaults
- **WHEN** `create_dataset` saves a dataset with a time zone on one field, a row filter, no access tags and no hidden members
- **THEN** its `SLAYER` entry holds the field's `time_zone` and the filter, and no `hidden: false`, no `not_null: false`, no empty list or mapping and no `query_variables` key at any depth

#### Scenario: A relationship with default settings has no SLAYER entry
- **WHEN** a one-to-many relationship named `customers_orders` is saved with a left join and default trust
- **THEN** it is stored in core with its `cardinality` and no `SLAYER` entry, and it loads with the same name, join type and trust

#### Scenario: A plain dataset metric has no SLAYER entry
- **WHEN** a dataset metric `total` with expression `SUM(amount)` and no SLayer-only attribute is saved
- **THEN** it is stored in core and has no `SLAYER` entry

#### Scenario: A fuller payload reads as its minimal form
- **WHEN** a stored field's version-4 payload holds `hidden: false` and `allowed_aggregations: []` with a fingerprint version 1, and a stored relationship's payload holds only default settings
- **THEN** both load with no upgrade warning and the meaning of their minimal forms, and their fingerprints verify

#### Scenario: Non-null evidence is stored in the SLAYER entries
- **WHEN** a dataset whose field `email` declares `not_null: true` and which lists `phone` in `enforced_not_null` is saved in YAML and in SQLite, and loaded
- **THEN** the field's `SLAYER` entry holds `not_null: true`, the dataset's `SLAYER` entry holds `enforced_not_null: [phone]`, both payloads are version 4, and the dataset loads with both; a document stored before this release loads with no `not_null` and no `enforced_not_null`

#### Scenario: A composite's payload is version 5
- **WHEN** a semantic-model document holding the `key` composite `customer` and its member `profiles` is saved
- **THEN** `customer`'s `SLAYER` entry is version 5, `profiles`'s is version 4, and both load as saved

### Requirement: Names are stored as written
Every name SHALL be stored exactly as written, as any non-empty string, with no length limit, and SHALL load live (`queries/identifier-case` › Any non-empty string is a name). A dataset, field, metric or relationship name starting with `__slayer_` SHALL be no exception: it SHALL load with no warning, queries SHALL read it, search SHALL list it, and a save SLayer authors that adds one SHALL succeed.

#### Scenario: A dotted field name round-trips
- **WHEN** an Ossie document declares a field named `amount.usd` beside a field `amount`
- **THEN** the document loads with no warning, a query of `sum(orders."amount.usd")` and one of `sum(orders.amount)` both succeed, and exporting reproduces `amount.usd` unchanged

#### Scenario: Every name class round-trips on both built-in stores
- **WHEN** a document whose dataset, field, metric and relationship names hold a space, a dot, a colon, a double quote, a slash, a non-ASCII letter, a keyword and a leading digit is saved to the YAML store and to the SQLite store, and read back
- **THEN** each store returns every name exactly as written, with no warning

#### Scenario: A reserved-prefix name loads inert
- **WHEN** an Ossie document declares a dataset `__slayer_ds`, a field `__slayer_x`, a metric `__slayer_m` and a relationship `__slayer_r`
- **THEN** the document loads with no warning, `inspect` and `datasets_summary` show no warning for any of them, search lists the dataset, field and metric, a query of `sum(orders.__slayer_x)` succeeds, and exporting reproduces each name unchanged

#### Scenario: Authoring a reserved-prefix name is refused
- **WHEN** a dataset tool adds a field named `__slayer_x`, a metric named `__slayer_m` and a relationship named `__slayer_r`, and a dataset named `__slayer_ds` is saved
- **THEN** each save succeeds and the stored document declares each name

### Requirement: Every stored model is Ossie-valid
For every model a store holds, its resolved document SHALL pass the vendored `ossie-schema.json` and upstream `validation/validate.py`, and each of its dataset documents' `dataset` SHALL pass the vendored schema's `Dataset` definition. Every model document SLayer writes SHALL pass Ossie's split-model schema (`ossie-split-model-schema.json`), and every dataset document SLayer writes SHALL pass Ossie's dataset-document schema (`ossie-dataset-schema.json`), both as vendored from apache/ossie PR 827.

#### Scenario: A store passes upstream's validator
- **WHEN** a store holding a datasource model, a split named model and a flat named model is resolved model by model
- **THEN** upstream's validator reports no error for any resolved document

#### Scenario: Stored documents pass the multi-file schemas
- **WHEN** the same store's documents are read as written
- **THEN** every model document passes the split-model schema and every dataset document passes the dataset-document schema

### Requirement: The format-freeze corpus loads with no migration
Until SLayer follows Ossie 0.4.0, every later release SHALL load a semantic-model, dataset, ontology or mapping document stored in this format, with its `SLAYER` payloads, as current: with no upgrade step and no upgrade warning, with the meaning it has in this release (a later release may only accept what this one refuses), and with a save of an unchanged entity reproducing its stored text byte for byte (`An unchanged entity is saved as stored`). The queries a payload embeds, datasource configs, the datasource priority, memories and embeddings are not covered, and keep their versioned upgrades (`models/stored-upgrade`). A later change to this format SHALL be a new `SLAYER` payload version with its own upgrade.

A committed corpus of a YAML store and a SQLite store written in this format SHALL hold every construct of "Each Ossie construct is stored as Ossie defines it": every relationship cardinality including a spelled `ManyToOne`, a many-to-many and an unset-cardinality relationship in a dataset's `SLAYER` entry, a relationship between two models, every key of every payload kind, a hidden dataset metric; the datasource model in each layout, a split, a flat, a mixed and a switched named model; case-twin names, names that are not file names and names whose file name is cut and hash-suffixed; and an ontology document with a mapping document. Every later release SHALL load it with no upgrade warning, and a save of each unchanged document SHALL reproduce its stored text byte for byte. Every payload of the corpus SHALL be minimal, every resolved model document SHALL pass the vendored core schema and upstream `validation/validate.py`, and its ontology and mapping documents SHALL pass upstream's validator.

#### Scenario: The corpus is current
- **WHEN** the format-freeze corpus is opened and each document is loaded and saved unchanged
- **THEN** no upgrade warning is emitted and every stored text is unchanged

#### Scenario: The corpus is minimal and valid
- **WHEN** every payload and document of the format-freeze corpus is read as stored
- **THEN** no payload holds a default value or an entry that only repeats core, and upstream's validator reports no error for any resolved model, ontology or mapping document

### Requirement: A dataset keeps its position in a model's datasets
Resolving a model document SHALL replace each reference with the dataset its document holds, in that entry's place, so the resolved document's `datasets` are in the stored order. A save SHALL keep every entry of `datasets` at its position: a dataset that stays in a model keeps its place relative to the others, whether it is inline or referenced; a dataset added or moved into a model SHALL be appended; a dataset that leaves a model SHALL leave the order of the others unchanged; a replacement of the whole document SHALL take the order of the submitted `datasets`.

#### Scenario: Interleaved datasets round-trip
- **WHEN** a model document's `datasets` are the inline dataset `a`, a reference to `b`, the inline dataset `c` and a reference to `d`, and the description of `c` is edited
- **THEN** the model reads its datasets as `a`, `b`, `c`, `d`, and the stored `datasets` hold the same four entries in the same order, `a` and `c` inline, `b` and `d` as references

#### Scenario: A dataset leaving keeps the others in place
- **WHEN** dataset `b` of that model moves to another model and is then moved back
- **THEN** after the move out the model's `datasets` are `a`, `c`, `d`, and after the move back they are `a`, `c`, `d`, `b`

### Requirement: A model's layout is switched explicitly
Creating or editing a semantic model through every surface (Python, REST, MCP, CLI and the client) SHALL accept `layout`, `flat` or `split`, for every model, the datasource model included. `flat` SHALL store every dataset of the model inline in its `datasets` and delete the dataset documents it referenced; `split` SHALL store every dataset of the model as its own dataset document, named by "Stored file names are derived from names and recorded in the reference", referenced from `datasets` in the same position. A mixed model SHALL convert fully either way, and a model already in the requested layout SHALL be left unchanged. The resolved document SHALL be unchanged in every Ossie-defined key, and the parts of a model document the switch does not touch SHALL keep their text. The switch SHALL be one write under "Writes to a datasource's documents are serialised and recoverable", planned after the write lock is taken. Without `layout`, a create or edit SHALL keep the layout rule of "Every stored dataset is an Ossie dataset in its datasource's folder".

#### Scenario: A split model switched to flat
- **WHEN** the split model `sales` references `orders.dataset.yaml` and `customers.dataset.yaml`, and is edited with `layout: flat`
- **THEN** `sales.semantic_model.yaml` holds both datasets inline in their former order, both dataset documents are deleted, and `sales` resolves to the same document as before

#### Scenario: A flat model switched to split and back
- **WHEN** the flat model `sales` is edited with `layout: split` and then with `layout: flat`
- **THEN** after the first edit each dataset is a dataset document referenced in its former position, after the second the model document holds every dataset inline again with no dataset document left, and both resolve to the original document

#### Scenario: A mixed model switched to split
- **WHEN** model `sales` holds `orders` inline and references `customers.dataset.yaml`, and is edited with `layout: split`
- **THEN** both datasets are dataset documents referenced from `datasets`, and `sales` resolves to the same document as before

#### Scenario: The datasource model switched to flat
- **WHEN** the datasource model `shop` is edited with `layout: flat`, and a dataset is then added to it through `create_dataset`
- **THEN** `shop.semantic_model.yaml` holds every dataset inline, including the new one, and no dataset document of `shop` remains

#### Scenario: A switch interrupted mid-write recovers
- **WHEN** a `layout: split` switch of `sales` is interrupted after its dataset documents are written and before its model document is
- **THEN** the next read of the datasource completes the switch from its journal, and `sales` resolves to the same document as before

### Requirement: An unchanged entity is saved as stored
A save SHALL keep the stored text of every dataset, field, metric, relationship and model whose content equals the content its last load produced, in-memory upgrades included, and SHALL write only the entities whose content differs. A dataset moved between models SHALL keep its dataset document's text, and a renamed entity SHALL count as changed. Only `slayer storage upgrade`, the one-time label copy, and a save of a 2.0 standalone dataset, which moves it into this layout (each as `models/stored-upgrade` specifies), SHALL write an entity whose content did not change, and each SHALL write it in the current form. Saving an edited entity SHALL keep every core key it holds that the edit does not touch, every `expression.nonportable_dialects` entry included.

#### Scenario: Re-saving an upgraded store changes nothing
- **WHEN** a store that `slayer storage upgrade` has upgraded is loaded, and every dataset and model is saved unchanged
- **THEN** every stored file and row is byte-identical to the upgraded store

#### Scenario: Re-saving a released document changes nothing
- **WHEN** a dataset of a semantic-model document stored by 2.1, with a metric `sum(amount_col)` and a metric over a custom aggregation, is loaded and saved unchanged
- **THEN** its stored text is unchanged, and it loads with the upgrade warning until `slayer storage upgrade` runs

#### Scenario: An edit keeps the dialect entries
- **WHEN** a field holding a core `SNOWFLAKE` dialect entry and a `SLAYER` entry has its description edited
- **THEN** the stored field holds the edited description, the same `SNOWFLAKE` entry and no other change

#### Scenario: Only the edited entity is rewritten
- **WHEN** one field's description is edited in a dataset whose other fields are stored in an earlier form
- **THEN** only that field's stored text changes

### Requirement: A newer Ossie version needs no migration
When SLayer adopts an Ossie version later than the one a stored document declares, it SHALL keep loading the document as current, valid against the version it declares, and SHALL write the newer version only into documents a save changes. `slayer storage upgrade` SHALL re-stamp unchanged documents to the newer version only when asked to, and no surface SHALL require it.

#### Scenario: A document declaring the earlier version
- **WHEN** a later release supporting a newer Ossie version opens a store whose documents declare `0.3.0.dev0`
- **THEN** every document loads with no upgrade warning, and an unchanged save keeps `version: 0.3.0.dev0`

### Requirement: Conditions and range keys are stored in the SLAYER entry

A relationship with a condition SHALL be held, whole, in the `SLAYER` entry of its declaring dataset (of the document,
when it crosses models), and SHALL NOT be written to a document's top-level `relationships`, where Ossie would read it
as an equality join. A dataset's `range_keys` SHALL be held in the dataset's `SLAYER` entry, each `start` and `end` as
written: a field name, or a list of field names. A payload holding a
condition or a range key SHALL be version 5, and a payload holding a range key one of whose bounds is a list SHALL be
version 7, the first version that reads one; every other payload SHALL be written as before this change, so that an
entity with neither is saved byte for byte as stored. A version-4 payload SHALL read as version 5 with no condition
and no range key. A relationship's fingerprint SHALL cover its condition. The stored document SHALL stay Ossie-valid.

#### Scenario: A conditioned relationship round-trips

- **WHEN** `orders` with `tier_at_sale` (a condition) and `tier_history` with a range key are saved and loaded
- **THEN** the document's top-level `relationships` holds no entry for `tier_at_sale`, the `SLAYER` entry of `orders`
  holds it with its condition, the `SLAYER` entry of `tier_history` holds the range key, both payloads are version 5,
  the document passes the native validity check, and the loaded datasets equal the saved ones

#### Scenario: A dataset with neither is unchanged

- **WHEN** a dataset with no range key and no conditioned relationship, stored before this change, is loaded and
  saved without edits
- **THEN** its stored text is unchanged and its payloads keep version 4

#### Scenario: A condition is added to a stored relationship

- **WHEN** a relationship stored in the document's `relationships` gains a condition and its dataset is saved
- **THEN** its entry leaves `relationships` and the relationship is held in the `SLAYER` entry; removing the condition
  and saving restores the core entry

#### Scenario: A list bound round-trips

- **WHEN** `levels` with the range key `{key: [account, line], start: [date, seq], end: [next_date, next_seq]}` is
  saved and loaded
- **THEN** its `SLAYER` entry holds both bounds as lists, the payload is version 7, the document passes the native
  validity check, and the loaded dataset equals the saved one

#### Scenario: A range key of single fields keeps its version

- **WHEN** `tier_history`, stored before this change with a version-5 payload, is loaded and saved without edits
- **THEN** its stored text is unchanged, and its bounds stay field names

### Requirement: A dataset's statement text is stored in the SLAYER entry

A query-backed dataset's statement text (`lang/stored-statements`) SHALL be held in the dataset's `SLAYER` entry, as
`source_statement` beside `source_queries` in its `source`, exactly as given, and SHALL NOT be written to the core
`source`, where Ossie would read it as a query of the database. A payload holding a statement text SHALL be
version 6; every other payload SHALL be written as before this change, so that a dataset with no text is saved byte
for byte as stored. A version-4 or version-5 payload SHALL read as version 6 with no statement text. The dataset's
fingerprint SHALL cover the text. The stored document SHALL stay Ossie-valid. A hand edit of the dataset's core
content that makes its `SLAYER` entry no longer apply SHALL make the text not apply with it.

#### Scenario: A statement text round-trips

- **WHEN** a dataset saved from a statement holding a line break and a quoted identifier is stored in YAML and in
  SQLite, as a standalone dataset and in a model document, and loaded
- **THEN** each `SLAYER` entry holds `source_statement` equal to the given text and is version 6, the core `source`
  is the dataset's name, the document passes the native validity check, and the loaded dataset equals the saved one

#### Scenario: A dataset with no text is unchanged

- **WHEN** a query-backed dataset stored before this change is loaded and saved without edits
- **THEN** its stored text is unchanged and its payload keeps its version

#### Scenario: A text is removed

- **WHEN** a dataset saved from a statement is saved again with JSON stages
- **THEN** its `SLAYER` entry holds no `source_statement` and is written at the version of a dataset that never held one

### Requirement: A column field is stored in Ossie's spelling

A field with no `expression` SHALL be stored with its core `expression.sql` naming the column the field reads, as
`models/field-expressions` › "A field reads its own column the same way in every position" denotes it on the
datasource's database: the field's name written bare when it is a letter or `_`, then letters, digits or `_`, and
SLayer reads it back as the same column; else the column's name double-quoted, each double quote in it written twice.
It SHALL carry no dialect entry for that form. A loaded field whose core `expression.sql` is so spelled, or is its own
name as written (as earlier releases stored it), and that carries no other form, SHALL load with no `expression`.
Saving, loading and saving again SHALL write the same file. A file written by an earlier release SHALL load and query
the same columns with no migration.

#### Scenario: A hyphenated column field
- **WHEN** a DuckDB dataset with field `a-b` and no expression is saved
- **THEN** its stored field is `name: a-b` with `expression: {sql: '"a-b"'}`, it loads with no expression, and saving it again writes the same file

#### Scenario: A column field with a space is stored in core
- **WHEN** a DuckDB dataset with field `Unit Price` and no expression is saved
- **THEN** its stored `expression.sql` is `'"Unit Price"'` and it has no `DUCKDB` dialect entry

#### Scenario: A folded dollar-sign name
- **WHEN** a Snowflake dataset with field `a$b` and no expression is saved
- **THEN** its stored `expression.sql` is `'"A$B"'`, and it loads with no expression

#### Scenario: A quoted expression that is not the field's own column stays
- **WHEN** a Snowflake dataset with field `foo` of expression `"foo"` is saved and loaded
- **THEN** the field still has expression `"foo"` and reads the lower-case column `foo`

#### Scenario: A file written by an earlier release
- **WHEN** a store holds a DuckDB dataset written by an earlier release with field `a-b` stored as `expression: {sql: a-b}`, and field `Unit Price` stored as a `DUCKDB` dialect entry `"Unit Price"` with `expression: Unit Price` in its `SLAYER` entry
- **THEN** both fields load with no expression, `sum(t."a-b")` and `sum(t."Unit Price")` return their columns' sums, and the next save writes `'"a-b"'` and `'"Unit Price"'` in core
