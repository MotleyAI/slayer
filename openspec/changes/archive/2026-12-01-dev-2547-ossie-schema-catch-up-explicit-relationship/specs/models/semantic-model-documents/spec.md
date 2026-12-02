## ADDED Requirements

### Requirement: A relationship is written in its declared direction
A relationship SLayer writes to a document's top-level `relationships` SHALL have its declaring dataset as `from` and its target as `to`, with `cardinality: OneToMany` for a one-to-many relationship, `cardinality: OneToOne` for a one-to-one relationship and no `cardinality` key for a many-to-one relationship. A relationship that is many-to-one, one-to-many or one-to-one, untrusted, LEFT-joined and without SLayer-only content SHALL be written without a `SLAYER` entry. A relationship a save does not change SHALL keep its stored text, an explicit `cardinality: ManyToOne` included.

#### Scenario: A one-to-one relationship needs no SLAYER entry
- **WHEN** `edit_dataset` adds a `one_to_one` relationship from document dataset `orders` to document dataset `invoices`
- **THEN** the document gains a relationship `from: orders`, `to: invoices`, `cardinality: OneToOne` with no `SLAYER` entry, and it reads back as `one_to_one`

#### Scenario: An explicit default survives an unrelated edit
- **WHEN** a document's relationship declares `cardinality: ManyToOne` and `edit_dataset` changes a field description of its `from` dataset
- **THEN** the saved text still holds `cardinality: ManyToOne`

#### Scenario: Changing the cardinality rewrites the key
- **WHEN** `edit_dataset` changes that relationship to `one_to_many` and then back to `many_to_one`
- **THEN** the document holds `cardinality: OneToMany` after the first save and no `cardinality` key after the second

### Requirement: Relationships Ossie cannot express live in the dataset's SLAYER entry
A many-to-many relationship and a relationship of unset cardinality SHALL NOT be written to a document's top-level `relationships`, where Ossie would read them as many-to-one. Each SHALL be held in the `SLAYER` entry of its declaring dataset and restored on every load, visible to native queries, `inspect` and search as a relationship of that dataset, and editable through the dataset tools. A relationship held there SHALL name only datasets of its own model; one into another model's dataset is held as "Dataset tools edit a document's datasets through the document" specifies.

#### Scenario: A many-to-many relationship stays out of the core list
- **WHEN** `edit_dataset` adds a `many_to_many` relationship from document dataset `orders` to document dataset `tags`
- **THEN** the document's top-level `relationships` does not hold it, the `SLAYER` entry of `orders` does, the document passes upstream's validator, and `orders` reads back with the relationship

#### Scenario: A many-to-many relationship gives no Ossie step
- **WHEN** that relationship is the only one between `orders` and `tags` and a strict query reads a metric of `orders` by a field of `tags`
- **THEN** it fails with `E_NO_PATH`

## RENAMED Requirements

- FROM: `### Requirement: Relationships decompose into named many-to-one relationships`
- TO: `### Requirement: Relationships decompose into named relationships of their declared cardinality`

## MODIFIED Requirements

### Requirement: Only Ossie's current document shape is accepted natively
A stored model document SHALL be an Ossie document of version `0.3.0.dev0`, either flat (`version`, `name`, a non-empty `datasets` of datasets) or a split model document as Ossie's multi-file models define it (`version`, `name`, a non-empty `datasets` whose entries are each a dataset or a reference holding exactly `name` and `iri`), and optionally `description`, `ai_context`, `relationships`, `metrics` and `nonportable_extensions`, with every nested entity in Ossie's shape; a stored dataset document SHALL hold exactly `version` and `dataset`. A key Ossie does not define, at any level, SHALL make the document unloadable with a typed error naming the document and the key; so SHALL an unknown `version`, the legacy `semantic_model` wrapper, and the legacy `custom_extensions` key. A form an earlier SLayer wrote SHALL load as `models/stored-upgrade` › Stored documents in an earlier form SLayer wrote upgrade specifies. The error for an earlier shape SHALL name `slayer import-osi` as the upgrade path. A document whose text repeats a key within one mapping, or holds a scalar its YAML tag cannot construct (such as a malformed timestamp), SHALL be invalid with a typed reason naming the key or the value, whichever SLayer surface reads the text (storage, import, export); a YAML merge key (`<<`) SHALL keep YAML 1.1 precedence (earlier merge sources win, explicit keys beat merged ones) as upstream's loader does. An unloadable document SHALL follow `models/document-isolation`.

#### Scenario: An unknown key refuses the document
- **WHEN** a stored document's dataset carries the key `grain`
- **THEN** loading the datasource reports the document as unloadable, naming `grain`, and none of its datasets are visible

#### Scenario: A legacy wrapper names the upgrade path
- **WHEN** a file in `semantic_models/shop/` holds a `semantic_model:` wrapper
- **THEN** the document is unloadable with an error naming `slayer import-osi`

#### Scenario: A repeated key refuses the document
- **WHEN** a stored document's dataset `orders` declares `source: db.s.orders` and then `source: db.s.other`
- **THEN** the document is unloadable with an error naming the repeated key `source`, and none of its datasets are visible

#### Scenario: A malformed timestamp refuses the document
- **WHEN** a stored document holds the value `!!timestamp not-a-date`
- **THEN** the document is unloadable with a typed error naming the value, and loading the datasource does not crash

#### Scenario: Merge keys keep their precedence
- **WHEN** a document's field mapping is `<<: [*first, *second]` where both anchors set `description`
- **THEN** the field loads with the description from `*first`

#### Scenario: The earlier dialects key still loads
- **WHEN** a stored document's field expression is `{dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}`
- **THEN** the document loads, the field evaluates, and one upgrade warning names the document

#### Scenario: A split model document loads
- **WHEN** `semantic_models/shop/` holds a model document `sales` whose `datasets` are references to `orders.dataset.yaml` and `customers.dataset.yaml`, both valid dataset documents
- **THEN** the datasource `shop` lists the datasets `orders` and `customers` of document `sales`

#### Scenario: A saved text with dataset_refs is refused
- **WHEN** `save_semantic_model_text` is given a text for model `sales` holding `dataset_refs: [{name: orders, iri: orders.dataset.yaml}]`
- **THEN** the save is refused with a typed error naming the unknown key `dataset_refs`, and the stored documents are unchanged

### Requirement: Ossie's version and SLayer's stored version never collide
A document's `version` SHALL be read only as the Ossie specification version. SLayer's versioning of what it stores SHALL be the `version` of each `SLAYER` payload, as `models/stored-format` specifies; a document whose entities carry no `SLAYER` entry SHALL be read as current. Migrations SHALL apply only to `SLAYER` payloads and to the earlier forms `models/stored-upgrade` › Stored documents in an earlier form SLayer wrote upgrade lists. A load SHALL never write the document back.

#### Scenario: A hand-written document needs no SLayer entry
- **WHEN** a document with `version: 0.3.0.dev0` and no `SLAYER` entry is loaded
- **THEN** it loads as current and its file is unchanged afterwards

### Requirement: Relationships decompose into named relationships of their declared cardinality
Each top-level relationship SHALL become a relationship on its `from` dataset, named by the relationship's `name`, targeting `to`, keyed by `from_columns` and `to_columns` (names of declared fields), with the cardinality its `cardinality` key declares (`ManyToOne` as `many_to_one`, `OneToMany` as `one_to_many`, `OneToOne` as `one_to_one`), `many_to_one` when the key is absent, and a LEFT join unless its `SLAYER` entry declares another join type. Any other `cardinality` value SHALL make the document invalid, naming the relationship. The declared cardinality SHALL prove the hop to-one as `models/join-cardinality` specifies. Relationships of standalone datasets SHALL keep their own declared cardinality. A relationship SHALL name only datasets of its own document.

#### Scenario: A declared relationship proves determination
- **WHEN** a document relates `orders` to `customers` by `orders_to_customers` on `[customer_id]` → `[id]`, and `customers` declares no primary key
- **THEN** a query of `sum(orders.amount)` by `customers.region` evaluates each order once, as attributable

#### Scenario: A one-to-many relationship loads on its from dataset
- **WHEN** a document declares `customers_to_visits` from `customers` to `visits` on `[customer_id]` → `[customer_id]` with `cardinality: OneToMany`
- **THEN** `customers` reads back with a one-to-many relationship `customers_to_visits` to `visits`, and a query of `count(visits.visit_id)` by `customers.region` evaluates each visit once

#### Scenario: An unknown cardinality refuses the document
- **WHEN** a stored document's relationship declares `cardinality: ManyToMany`
- **THEN** the document is unloadable with an error naming the relationship and the value

### Requirement: SLAYER entries are read on every load
An entity's `SLAYER` entry SHALL be applied on every load. Its content that duplicates Ossie core content SHALL apply only when the payload's fingerprint matches the entity's core content as stored; otherwise the core content SHALL apply alone. A payload that is malformed, of an unknown version, attached to an entity it does not describe, or one of several `SLAYER` entries on one entity SHALL be ignored; so SHALL a payload whose content would make its dataset invalid or names an entity the document does not hold. Each ignored payload SHALL produce a structured load warning naming the entity and the reason, visible on `inspect`, and SHALL affect no other entity. A relationship's `SLAYER` entry declaring a join type SHALL override the LEFT default. It SHALL declare no cardinality: the core `cardinality` key carries it, and the entry's fingerprint SHALL cover that key, so a hand edit of the cardinality makes the entry stale. An entry written by an earlier release SHALL upgrade per `models/stored-upgrade` › Released relationship entries upgrade to the core cardinality. A relationship's `SLAYER` entry SHALL restore exactly one relationship; an entry declaring several SHALL be ignored.

#### Scenario: A hand edit makes its payload stale
- **WHEN** a document dataset metric's core `sql` is edited by hand after its `SLAYER` entry recorded the formula `revenue / n`
- **THEN** the metric evaluates its edited core `sql`, and `inspect` shows a load warning naming the metric

#### Scenario: A relationship keeps its declared cardinality
- **WHEN** `edit_dataset` adds a `one_to_many` relationship from document dataset `customers` to document dataset `orders`
- **THEN** the relationship reads back as `one_to_many`, and the document holds it as `from: customers`, `to: orders`, `cardinality: OneToMany`

#### Scenario: An entry declaring several relationships is ignored
- **WHEN** a document relationship `orders_to_customers`'s `SLAYER` entry declares both `buyer` on `orders` and `placed` on `customers`
- **THEN** it loads as one many-to-one LEFT relationship `orders_to_customers` on `orders`, and `inspect` shows a load warning naming it

#### Scenario: A hand-edited cardinality makes the entry stale
- **WHEN** a trusted document relationship written by this release has `cardinality: OneToOne` added by hand in the stored text
- **THEN** it loads as an untrusted one-to-one relationship from its core content alone, and `inspect` shows a load warning naming it

### Requirement: Dataset tools edit a document's datasets through the document
Every operation that writes a dataset SHALL determine the model that holds it and SHALL patch only the affected entities of that model's documents: `create_dataset`, `edit_dataset`, `delete_dataset`, the REST and CLI dataset writes, field sampling updates, drift cleanup, cardinality persistence and ingestion upserts. Content Ossie can express SHALL be written as Ossie core; SLayer-only content (row filters, `hidden`, access tags, custom aggregations, query-backed or `sql`-mode sources, field formats and granularities, many-to-many and unset-cardinality relationships, and any definition that is not valid Ossie core in its position) SHALL be written in a `SLAYER` entry of that entity's `nonportable_extensions`, never approximated in core. A relationship edited on a dataset SHALL be written, when it relates datasets of two models, to the `SLAYER` entry of the model holding its `from` dataset; otherwise to its model's top-level `relationships` when Ossie can express its cardinality, and to the dataset's `SLAYER` entry when it cannot ("Relationships Ossie cannot express live in the dataset's SLAYER entry"). Reading the patched documents SHALL yield the dataset exactly as written through the tool. A dataset created without a `semantic_model` SHALL belong to its datasource model (`models/stored-format`); on a backend that does not implement the semantic-model hooks it SHALL be standalone.

#### Scenario: Adding a SLayer-only filter to a document dataset
- **WHEN** `edit_dataset` adds the row filter `status <> 'test'` and `hidden: true` to the document dataset `orders`
- **THEN** the document's `orders` entry gains a `SLAYER` extension entry carrying the filter and the flag, its Ossie fields are unchanged, and `orders` reads back with the filter applied

#### Scenario: A new relationship lands at the document's top level
- **WHEN** `edit_dataset` adds a relationship from document dataset `orders` to document dataset `stores`
- **THEN** the document's top-level `relationships` gains that relationship and no relationship is written inside the `orders` entry

#### Scenario: A dataset without a document joins the datasource model
- **WHEN** `create_dataset` saves `returns` to datasource `shop` without a `semantic_model`
- **THEN** `returns` belongs to the datasource model `shop`

### Requirement: Deleting document entities runs the dataset cascades
Deleting a document dataset SHALL run the same cascade as deleting a standalone dataset (its embeddings, its memory entities, relationships of other datasets that target it) and SHALL remove its relationships from the document, including each relationship another dataset of the document holds to it in that dataset's `SLAYER` entry; a delete that would break a model-scoped metric SHALL be refused as "Explicit changes never break a model-scoped metric" specifies. Deleting a document SHALL delete each of its datasets through that cascade, plus the embeddings of the document and of its model-scoped metrics.

#### Scenario: Deleting a document dataset strips memory entities
- **WHEN** a memory links the entity `shop.orders`, no model-scoped metric reads `orders`, and the document dataset `orders` is deleted
- **THEN** the memory no longer lists `shop.orders` and the document no longer declares `orders` or its relationships

#### Scenario: Deleting the target of a many-to-many relationship
- **WHEN** document dataset `orders` holds a many-to-many relationship to document dataset `tags` and `tags` is deleted
- **THEN** the `SLAYER` entry of `orders` no longer holds that relationship, and `orders` loads without a load warning

### Requirement: The native validity check agrees with upstream's validator
SLayer's validity check SHALL report a document invalid exactly when the vendored upstream `validation/validate.py` reports an error for it, on every sqlglot version SLayer supports, at load and at save alike, including:
- In a dataset-scoped `OSSIE_SQL_2026` metric, `AGG` SHALL be valid only as `AGG(source.measure)`: a single column argument qualified by `source` in any case, with no further qualifier, no `*`, a non-empty name and no `FILTER` clause, in a dataset that declares no field named `source`. Any other `AGG` call there SHALL be an error stating that `AGG` in a dataset-scoped metric takes a single `source.measure` reference; a `FILTER` clause and a field named `source` SHALL each be an error stating that cause.
- `AGG` in a field expression SHALL be an error stating that `AGG` is allowed only in metrics, as `AGG(dataset.metric)` in a model-scoped metric and `AGG(source.measure)` in a dataset-scoped metric.
- An alias at the root of an expression (`a AS b`, `a b`) SHALL be an error in every dialect the check parses.
- In `OSSIE_SQL_2026` (the top-level `sql`, or an `OSSIE_SQL_2026` entry it does not supersede), each of these SHALL be an error naming the construct: `INTERVAL`, an `IN` list with no value, an alias nested in the expression, `DISTINCT` without an argument, a `::` cast, a `[...]` array or subscript, a `{...}` literal, a `?`, `:name` or `@name` parameter, `LIKE ... ESCAPE`, and a `*` or `t.*` outside a function call. Other dialects SHALL be unaffected by these.
- In an `OSSIE_SQL_2026` field expression, an aggregate call without an `OVER` clause SHALL be an error naming each such function once, in order, and stating that a field expression is scalar. An aggregate in a window's `PARTITION BY` or `ORDER BY`, or in the windowed call's argument, counts as having no `OVER` clause. `AGG` stays with the `AGG` rule, and a call inside a subquery is not checked. Other dialects SHALL be unaffected.
- Every line of the vendored `compliance/expressions/valid.txt` SHALL pass the syntax check of an `OSSIE_SQL_2026` expression, and every line of `invalid.txt` SHALL fail it, except a construct upstream's validator still accepts (a top-level `SELECT`), which SHALL be accepted as upstream accepts it.

A stored document that a tightened rule makes invalid SHALL be unloadable with that error, per `models/document-isolation`; SLayer SHALL NOT rewrite the expression.

#### Scenario: A source-measure call is accepted
- **WHEN** a dataset-scoped metric's `sql` is `COALESCE(AGG(source.revenue), 0) - AGG(source.refunds)`
- **THEN** the document is valid

#### Scenario: AGG of a field in a dataset metric is refused
- **WHEN** a dataset-scoped metric `orders.revenue_total` has `sql: AGG(total_usd)` where `total_usd` is a field
- **THEN** the document is invalid with an error naming `orders.revenue_total` and stating that `AGG` in a dataset-scoped metric takes a single `source.measure` reference

#### Scenario: A field named source blocks source measures
- **WHEN** dataset `orders` declares a field named `source` and a metric with `sql: AGG(source.revenue)`
- **THEN** the document is invalid with an error stating that the dataset declares a field named `source`

#### Scenario: Vendor dialects are unaffected
- **WHEN** a dataset-scoped metric has only the entry `{dialect: SNOWFLAKE, expression: "AGG(total_usd)"}` and a field has only `{dialect: POSTGRES, expression: "order_date + INTERVAL '7 days'"}`
- **THEN** the document is valid

#### Scenario: Portable INTERVAL is refused
- **WHEN** a field has `sql: order_date + INTERVAL '7 days'`
- **THEN** the document is invalid with an error stating that `INTERVAL` is not part of `OSSIE_SQL_2026`

#### Scenario: An aggregate in a field is refused
- **WHEN** a field `revenue` has `sql: SUM(amount)`, and separately `sql: amount / SUM(amount) OVER ()`
- **THEN** the first document is invalid with an error stating that `revenue` calls SUM without an OVER clause in a field expression, and the second is valid

#### Scenario: Both sqlglot shapes of AGG are checked
- **WHEN** the same document with a model-scoped metric `AGG(nope)` is checked with `AGG` parsed as a generic function call and as sqlglot's dedicated `AGG` node
- **THEN** both checks report the same error for `AGG(nope)`

#### Scenario: An alias root is refused in a vendor dialect
- **WHEN** a field has only the entry `{dialect: SNOWFLAKE, expression: "amount AS total"}`, and another only `{dialect: POSTGRES, expression: "price quantity"}`
- **THEN** each document is invalid with an error stating that an expression was expected and an alias found, while `{dialect: SNOWFLAKE, expression: "CAST(amount AS NUMBER)"}` is valid

#### Scenario: Vendor syntax in portable sql is refused
- **WHEN** a field has `sql` `amount::int`, `tags[1]`, `ARRAY[1, 2]`, `{'a': 1}`, `:start_date`, `@start_date`, `?`, `name LIKE 'a!%' ESCAPE '!'`, `*` or `orders.*`
- **THEN** each document is invalid with an error naming the construct, the `::` one saying to write `CAST(x AS type)`, while `COUNT(*)`, `CAST(amount AS INT)` and `ARRAY(1, 2)` are valid

#### Scenario: The same vendor syntax in a dialect entry is accepted
- **WHEN** a field has only the entry `{dialect: POSTGRES, expression: "amount::int"}`
- **THEN** the document is valid

#### Scenario: A released document with a tightened construct is unloadable
- **WHEN** a document stored by 2.1 holds a field with `sql: amount::int`
- **THEN** the document is unloadable with the `::` error naming the field, its text is unchanged, and the datasource's other documents and datasets load

### Requirement: Trust, enforced keys and an unset cardinality round-trip
A relationship's `trusted` flag and a dataset's `enforced_keys` SHALL be written to the entity's SLAYER entry and restored on load. A relationship whose cardinality is unset SHALL NOT be written as an Ossie relationship: it SHALL be written to its dataset's SLAYER entry ("Relationships Ossie cannot express live in the dataset's SLAYER entry") and restored with no cardinality. An export SHALL write such a relationship with the cardinality its keys prove (`importers/osi-export` › Relationships), so it imports back with that cardinality. An Ossie relationship without a SLAYER entry SHALL load untrusted with the cardinality its `cardinality` key declares, `many_to_one` when absent, and a dataset without one with no enforced keys.

#### Scenario: An imported document is never trusted
- **WHEN** the Ossie retail model is stored and queried on data with customer C1 duplicated
- **THEN** EAST is 350

#### Scenario: A trusted relationship round-trips
- **WHEN** a document dataset's relationship is saved with `trusted: true`, the document is
  exported and imported again
- **THEN** the relationship is trusted and the duplicated-C1 query returns EAST 650

#### Scenario: An unset cardinality round-trips
- **WHEN** a document dataset's relationship is saved with no cardinality
- **THEN** it loads with no cardinality, not `many_to_one`, and the document's top-level `relationships` does not hold it

#### Scenario: An unset cardinality exports as the one its keys prove
- **WHEN** that relationship targets `customers` on its primary key, and the document is exported and imported again
- **THEN** the exported relationship carries no `cardinality` key, and it imports back as `many_to_one`

#### Scenario: Enforced keys round-trip
- **WHEN** a document dataset is saved with `enforced_keys: [[customer_id]]`
- **THEN** it loads with the same enforced keys
