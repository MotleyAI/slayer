## MODIFIED Requirements

### Requirement: The datasource model holds every dataset not in a named document
The model whose `name` equals its datasource's name SHALL be the datasource model. It SHALL hold every dataset of the datasource that no other model holds, each as a dataset document. Relationships among its datasets SHALL be its core `relationships` when Ossie can express their cardinality, and held in their declaring dataset's `SLAYER` entry when it cannot (`models/semantic-model-documents` › Relationships Ossie cannot express live in the dataset's SLAYER entry). A relationship between datasets of two different models SHALL be held in the `SLAYER` entry of the model document holding its `from` dataset. The datasource model SHALL be created by the first save that adds a dataset to it, and SHALL be deleted when its last dataset leaves it. It SHALL be a semantic model like any other: listed, inspected, edited (description, `ai_context`, model-scoped metrics, relationships) and deleted, with the same cascade, through every semantic-model surface. Creating a document whose name equals that of an existing datasource model (`create_semantic_model`, or an import adding a document) SHALL be refused as a name collision; replacing the datasource model's text SHALL be a replace like any other, and saving a document named like the datasource when it has no datasource model SHALL create it.

#### Scenario: A model-scoped metric over standalone datasets
- **WHEN** datasource `shop` holds datasets `orders` and `customers` in no named document, and `edit_semantic_model(name="shop", data_source="shop")` adds the metric `revenue_per_customer` with expression `SUM(orders.amount) / COUNT(DISTINCT customers.id)`
- **THEN** a query naming `revenue_per_customer` returns its value, and `semantic-models list` lists `shop`

#### Scenario: The last dataset leaving deletes the datasource model
- **WHEN** the only dataset of datasource model `shop` is deleted
- **THEN** the datasource model `shop` no longer exists

### Requirement: Each Ossie construct is stored as Ossie defines it
Every dataset, field, metric, relationship and model SHALL be stored with its Ossie-expressible content in Ossie core and its SLayer-only content in its `SLAYER` entry, never approximated in core:
- `source`: a string, the table reference spelled per `models/table-names` or the query; the queries of a query-backed dataset and every row filter in the `SLAYER` entry;
- `primary_key` and `unique_keys` at dataset level, composite keys included;
- `nonportable_extensions` at model, dataset, field, metric and relationship level, every other vendor's entry kept as written;
- `ai_context` at every level, as written;
- `dimension.is_time` as written, and absent when it was never set;
- every `expression.nonportable_dialects` entry, including entries for dialects SLayer cannot run; an entry SLayer derives in memory at load SHALL never be stored;
- a relationship in its declared direction with its `cardinality` (`OneToMany`, `OneToOne`; none for many-to-one unless the stored text spells `ManyToOne`), a many-to-many or unset-cardinality relationship between datasets of one model in its declaring dataset's `SLAYER` entry, and a relationship between datasets of two models, whatever its cardinality, in the `SLAYER` entry of the model holding its `from` dataset;
- `datatype` as written; a list type as `Opaque` with the list type in the `SLAYER` entry;
- a field's `label` in core; a metric's label in its `SLAYER` entry.

SLayer's versioning of what it stores SHALL be the `version` of each `SLAYER` payload; a document whose entities carry no `SLAYER` entry SHALL read as current. Each `SLAYER` entry SHALL be `{vendor_name: SLAYER, data}` with `data` holding `version` (4), `kind`, `entity`, `fingerprint` (fingerprint version 1, over the payload and the entity's core content) and, by kind:
- `field`: `field` with `expression`, `sql`, `filter`, `datatype`, `hidden`, `format`, `granularity`, `allowed_aggregations`, `meta`, `element_type`, `db_type`, `sampled`, `sampled_values`, `distinct_count`;
- `dataset`: `source` (`sql_table`, `source_kind`, `sql`, `filters`, `source_queries`, `query_variables`), `hidden`, `access_tags`, `default_time_dimension`, `meta`, `aggregations`, `fields`, `metrics`, `relationships` (SLayer-only members, many-to-many and unset-cardinality relationships among them, each with its cardinality) and `enforced_keys`;
- `metric`: `dataset` and `metric`;
- `relationship`: `declarations`, each a `dataset` (the relationship's `from`) and a `relationship` carrying no cardinality, its fingerprint covering the core `cardinality` (absent read as `ManyToOne`);
- `semantic_model`: `metrics` (model-scoped metrics core cannot hold), `relationships` (relationships whose `from` dataset it holds and whose `to` dataset another model holds) and `documents` (boundaries of a merged export).

A version-3 payload SHALL read as version 4 without `source_kind`, each embedded expression's `dialects` key read as `nonportable_dialects`; a version 1–3 relationship payload SHALL read as `models/stored-upgrade` › Released relationship entries upgrade to the core cardinality specifies.

This shape SHALL NOT change without a new payload version that every later release reads.

#### Scenario: Constructs survive a round trip
- **WHEN** an Ossie document whose datasets carry a string `source`, a composite `primary_key`, a two-field `unique_keys` entry, a `SNOWFLAKE` extension on a field, `ai_context` on a relationship, `is_time: false` on a `Date` field, a `BIGQUERY` dialect entry, a `Decimal`, a `Time` and a `DateTimeTz` field and a field `label` is imported, stored in YAML and in SQLite, loaded, saved unchanged and exported
- **THEN** each of these appears in the export exactly as in the original

#### Scenario: A load's derived dialect entry is not stored
- **WHEN** a field whose only expression is a `SNOWFLAKE` entry is loaded on a DuckDB datasource, and its description is edited
- **THEN** the stored field holds its original expression and no other dialect entry

## REMOVED Requirements

### Requirement: A model document stored with dataset_refs still reads
**Reason**: Only the unreleased DEV-2463 branch wrote this shape, between the stored format's first version and its alignment with Ossie PR 827; no released SLayer and no Ossie version defines it.
**Migration**: None for released stores. A development store holding `dataset_refs` is unloadable (an unknown key); list each reference as an entry of `datasets`.
