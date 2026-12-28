## MODIFIED Requirements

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
