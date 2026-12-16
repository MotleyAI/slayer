## MODIFIED Requirements

### Requirement: Each Ossie construct is stored as Ossie defines it
Every dataset, field, metric, relationship and model SHALL be stored with its Ossie-expressible content in Ossie core and its SLayer-only content in its `SLAYER` entry, never approximated in core:
- `source`: as written, a string or a `{kind: table, identifier: [...]}` object; a string SLayer writes is the table reference spelled per `models/table-names` or the query; the queries of a query-backed dataset and every row filter in the `SLAYER` entry;
- `primary_key` and `unique_keys` at dataset level, composite keys included;
- `nonportable_extensions` at model, dataset, field, metric and relationship level, every other vendor's entry kept as written;
- `ai_context` at every level, as written;
- `dimension.is_time` as written, and absent when it was never set;
- every `expression.nonportable_dialects` entry, including entries for dialects SLayer cannot run; an entry SLayer derives in memory at load SHALL never be stored;
- a relationship in its declared direction with its `cardinality` (`OneToMany`, `OneToOne`; none for many-to-one unless the stored text spells `ManyToOne`), a many-to-many or unset-cardinality relationship between datasets of one model in its declaring dataset's `SLAYER` entry, and a relationship between datasets of two models, whatever its cardinality, in the `SLAYER` entry of the model holding its `from` dataset;
- `datatype` as written; a list type as `Opaque` with the list type in the `SLAYER` entry;
- a field's and a metric's display label as `display_name`, and every `extended_metadata` property (`group_labels`, `hidden`, `desired_direction`, `default_aggregation`, `default_time_granularity`) in core, as `models/extended-metadata` specifies; a field's Ossie `label` as written.

SLayer's versioning of what it stores SHALL be the `version` of each `SLAYER` payload; a document whose entities carry no `SLAYER` entry SHALL read as current. Each `SLAYER` entry SHALL be `{vendor_name: SLAYER, data}` with `data` holding `version` (4), `kind`, `entity`, `fingerprint` and, by kind:
- `field`: `field` with `expression`, `filter`, `datatype`, `format`, `granularity`, `time_zone`, `allowed_aggregations`, `meta`, `element_type`, `db_type`, `sampled`, `sampled_values`, `distinct_count`;
- `dataset`: `source` (`sql_table`, `source_kind`, `sql`, `filters`, `source_queries`, `query_variables`), `hidden`, `access_tags`, `default_time_dimension`, `meta`, `aggregations`, `fields`, `metrics`, `relationships` (SLayer-only members, many-to-many and unset-cardinality relationships among them, each with its cardinality) and `enforced_keys`;
- `metric`: `dataset` and `metric`;
- `relationship`: `declarations`, each a `dataset` (the relationship's `from`) and a `relationship` carrying no cardinality, its fingerprint covering the core `cardinality` (absent read as `ManyToOne`);
- `semantic_model`: `metrics` (model-scoped metrics core cannot hold), `relationships` (relationships whose `from` dataset it holds and whose `to` dataset another model holds) and `documents` (boundaries of a merged export).

A payload SLayer writes SHALL be minimal: it SHALL hold no key whose value is the key's default (the value it has when unset, such as `false` or an empty list), at any depth, the members of its `fields`, `metrics` and `relationships` included. An entity SHALL get no `SLAYER` entry when its entry would hold nothing core does not already hold: a named relationship whose SLayer settings are all defaults, or a dataset metric whose content core holds entirely. The `fingerprint` SHALL be fingerprint version 2, computed over the payload's minimal form and the entity's core content, so a fuller payload and its minimal form have one fingerprint version-2 value; a fingerprint version 1, as 2.x wrote it, SHALL keep verifying as it did.

A version-3 payload SHALL read as version 4 without `source_kind`, each embedded expression's `dialects` key read as `nonportable_dialects`; a field payload's `hidden` and a metric payload's label, as a payload written before this release holds them, SHALL read as the entity's `extended_metadata.hidden` and `display_name`, which a save of the entity writes in core; a field payload's `sql`, as payload versions 1 and 2 hold it, SHALL read as its expression; a payload holding default values SHALL read as its minimal form; a version 1–3 relationship payload SHALL read as `models/stored-upgrade` › Released relationship entries upgrade to the core cardinality specifies.

This shape SHALL NOT change without a new payload version that every later release reads.

#### Scenario: Constructs survive a round trip
- **WHEN** an Ossie document whose datasets carry a string `source`, a composite `primary_key`, a two-field `unique_keys` entry, a `SNOWFLAKE` extension on a field, `ai_context` on a relationship, `is_time: false` on a `Date` field, a `BIGQUERY` dialect entry, an `OSSIE_SQL_2026` dialect entry, a `Decimal`, a `Time` and a `DateTimeTz` field, a field `label`, a structured `source` with a part holding a dot, and on a field and a metric a `display_name` and every `extended_metadata` property is imported, stored in YAML and in SQLite, loaded, saved unchanged and exported
- **THEN** each of these appears in the export exactly as in the original

#### Scenario: A load's derived dialect entry is not stored
- **WHEN** a field whose only expression is a `SNOWFLAKE` entry is loaded on a DuckDB datasource, and its description is edited
- **THEN** the stored field holds its original expression and no other dialect entry

#### Scenario: A released field's hidden flag moves to core on save
- **WHEN** a document stored by 2.3 holds a field whose version-3 `SLAYER` entry sets `hidden: true`, and the field's description is edited
- **THEN** the field loads hidden, and the saved field holds `extended_metadata: {hidden: true}` and no `hidden` in its `SLAYER` entry

#### Scenario: A payload holds no defaults
- **WHEN** `create_dataset` saves a dataset with a time zone on one field, a row filter, no access tags and no hidden members
- **THEN** its `SLAYER` entry holds the field's `time_zone` and the filter, and no `hidden: false`, no empty list or mapping and no `query_variables` key at any depth

#### Scenario: A relationship with default settings has no SLAYER entry
- **WHEN** a one-to-many relationship named `customers_orders` is saved with a left join and default trust
- **THEN** it is stored in core with its `cardinality` and no `SLAYER` entry, and it loads with the same name, join type and trust

#### Scenario: A plain dataset metric has no SLAYER entry
- **WHEN** a dataset metric `total` with expression `SUM(amount)` and no SLayer-only attribute is saved
- **THEN** it is stored in core and has no `SLAYER` entry

#### Scenario: A fuller payload reads as its minimal form
- **WHEN** a stored field's version-4 payload holds `hidden: false` and `allowed_aggregations: []` with a fingerprint version 1, and a stored relationship's payload holds only default settings
- **THEN** both load with no upgrade warning and the meaning of their minimal forms, and their fingerprints verify

### Requirement: The format-freeze corpus loads with no migration
Until SLayer follows Ossie 0.4.0, every later release SHALL load a semantic-model, dataset, ontology or mapping document stored in this format, with its `SLAYER` payloads, as current: with no upgrade step and no upgrade warning, with the meaning it has in this release (a later release may only accept what this one refuses), and with a save of an unchanged entity reproducing its stored text byte for byte (`An unchanged entity is saved as stored`). The queries a payload embeds, datasource configs, the datasource priority, memories and embeddings are not covered, and keep their versioned upgrades (`models/stored-upgrade`). A later change to this format SHALL be a new `SLAYER` payload version with its own upgrade.

A committed corpus of a YAML store and a SQLite store written in this format SHALL hold every construct of "Each Ossie construct is stored as Ossie defines it": every relationship cardinality including a spelled `ManyToOne`, a many-to-many and an unset-cardinality relationship in a dataset's `SLAYER` entry, a relationship between two models, every key of every payload kind, a hidden dataset metric; the datasource model in each layout, a split, a flat, a mixed and a switched named model; case-twin names, names that are not file names and names whose file name is cut and hash-suffixed; and an ontology document with a mapping document. Every later release SHALL load it with no upgrade warning, and a save of each unchanged document SHALL reproduce its stored text byte for byte. Every payload of the corpus SHALL be minimal, every resolved model document SHALL pass the vendored core schema and upstream `validation/validate.py`, and its ontology and mapping documents SHALL pass upstream's validator.

#### Scenario: The corpus is current
- **WHEN** the format-freeze corpus is opened and each document is loaded and saved unchanged
- **THEN** no upgrade warning is emitted and every stored text is unchanged

#### Scenario: The corpus is minimal and valid
- **WHEN** every payload and document of the format-freeze corpus is read as stored
- **THEN** no payload holds a default value or an entry that only repeats core, and upstream's validator reports no error for any resolved model, ontology or mapping document

## ADDED Requirements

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
