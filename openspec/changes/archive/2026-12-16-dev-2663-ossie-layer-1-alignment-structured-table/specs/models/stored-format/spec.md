## MODIFIED Requirements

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

SLayer's versioning of what it stores SHALL be the `version` of each `SLAYER` payload; a document whose entities carry no `SLAYER` entry SHALL read as current. Each `SLAYER` entry SHALL be `{vendor_name: SLAYER, data}` with `data` holding `version` (4), `kind`, `entity`, `fingerprint` (fingerprint version 1, over the payload and the entity's core content) and, by kind:
- `field`: `field` with `expression`, `sql`, `filter`, `datatype`, `format`, `granularity`, `allowed_aggregations`, `meta`, `element_type`, `db_type`, `sampled`, `sampled_values`, `distinct_count`;
- `dataset`: `source` (`sql_table`, `source_kind`, `sql`, `filters`, `source_queries`, `query_variables`), `hidden`, `access_tags`, `default_time_dimension`, `meta`, `aggregations`, `fields`, `metrics`, `relationships` (SLayer-only members, many-to-many and unset-cardinality relationships among them, each with its cardinality) and `enforced_keys`;
- `metric`: `dataset` and `metric`;
- `relationship`: `declarations`, each a `dataset` (the relationship's `from`) and a `relationship` carrying no cardinality, its fingerprint covering the core `cardinality` (absent read as `ManyToOne`);
- `semantic_model`: `metrics` (model-scoped metrics core cannot hold), `relationships` (relationships whose `from` dataset it holds and whose `to` dataset another model holds) and `documents` (boundaries of a merged export).

A version-3 payload SHALL read as version 4 without `source_kind`, each embedded expression's `dialects` key read as `nonportable_dialects`; a field payload's `hidden` and a metric payload's label, as a payload written before this release holds them, SHALL read as the entity's `extended_metadata.hidden` and `display_name`, which a save of the entity writes in core; a version 1–3 relationship payload SHALL read as `models/stored-upgrade` › Released relationship entries upgrade to the core cardinality specifies.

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

### Requirement: The datasource model holds every dataset not in a named document
The model whose `name` equals its datasource's name SHALL be the datasource model. It SHALL hold every dataset of the datasource that no other model holds, each stored as "Every stored dataset is an Ossie dataset in its datasource's folder" stores a dataset a save adds to a model. Relationships among its datasets SHALL be its core `relationships` when Ossie can express their cardinality, and held in their declaring dataset's `SLAYER` entry when it cannot (`models/semantic-model-documents` › Relationships Ossie cannot express live in the dataset's SLAYER entry). A relationship between datasets of two different models SHALL be held in the `SLAYER` entry of the model document holding its `from` dataset. The datasource model SHALL be created by the first save that adds a dataset to it, and SHALL be deleted when its last dataset leaves it. It SHALL be a semantic model like any other: listed, inspected, edited (description, `ai_context`, model-scoped metrics, relationships) and deleted, with the same cascade, through every semantic-model surface. Creating a document whose name equals that of an existing datasource model (`create_semantic_model`, or an import adding a document) SHALL be refused as a name collision; replacing the datasource model's text SHALL be a replace like any other, and saving a document named like the datasource when it has no datasource model SHALL create it.

#### Scenario: A model-scoped metric over standalone datasets
- **WHEN** datasource `shop` holds datasets `orders` and `customers` in no named document, and `edit_semantic_model(name="shop", data_source="shop")` adds the metric `revenue_per_customer` with expression `SUM(orders.amount) / COUNT(DISTINCT customers.id)`
- **THEN** a query naming `revenue_per_customer` returns its value, and `semantic-models list` lists `shop`

#### Scenario: The last dataset leaving deletes the datasource model
- **WHEN** the only dataset of datasource model `shop` is deleted
- **THEN** the datasource model `shop` no longer exists

## ADDED Requirements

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
