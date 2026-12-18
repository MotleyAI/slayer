# Semantic models

A semantic model is an [Ossie](https://github.com/apache/ossie) (`0.3.0.dev0`) document that SLayer stores exactly as written: datasets, the relationships between them, and metrics that belong to the model as a whole. Every valid Ossie document is valid SLayer configuration and keeps its Ossie meaning.

```yaml
version: "0.3.0.dev0"
name: sales
description: Orders and the customers who place them
datasets:
  - name: orders
    source: orders
    primary_key: [order_id]
    fields:
      - {name: order_id, expression: {sql: id}, datatype: Integer}
      - {name: customer_id, expression: {sql: customer_id}, datatype: Integer}
      - name: amount
        expression: {sql: amount}   # no datatype: typed from the live column
    metrics:
      - name: total_revenue
        expression: {sql: SUM(amount)}
  - name: customers
    source: customers
    primary_key: [customer_id]
    fields:
      - {name: customer_id, expression: {sql: id}, datatype: Integer}
      - {name: region, expression: {sql: region}, datatype: String}
relationships:
  - name: orders_to_customers
    from: orders
    to: customers
    from_columns: [customer_id]
    to_columns: [customer_id]
metrics:
  - name: revenue_per_customer
    expression: {sql: AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)}
```

## The stored format

Every dataset the YAML and SQLite stores hold is an Ossie dataset inside an Ossie model, and each datasource's models
live in one folder, as Ossie multi-file models:

- **YAML storage**: `semantic_models/<data_source>/`.
- **SQLite storage**: the `documents` table, holding each document's text verbatim under the file name YAML would use.

A model document's `datasets` hold inline datasets, references to dataset documents (each exactly a `name` and the
`iri` of a dataset document in the same folder), or both; a dataset document holds `version` and one `dataset`. A
reference reads as its dataset in that entry's place, so a model keeps the order of its datasets across saves; a
dataset added or moved into a model is appended. Documents are recognised by their content, never their file names; a
model's identity is its `name`, any non-empty string. A model document whose references do not resolve (a missing,
shared or mis-named file, an `iri` leaving the folder, a different `version`) is unloadable with an error naming the
files involved, and the datasource's other models load. A dataset document no model references is ignored, with a
warning naming its file.

**Flat and split.** A model SLayer creates is split; a model stored from text you give keeps that text's layout, and
every model keeps its layout until you switch it with `layout: flat` or `layout: split` on create or edit (see
[Storage](../configuration/storage.md#yamlstorage-default)).

**The datasource model.** The model named exactly like its datasource holds every dataset no other model holds, each
as a dataset document. `create_dataset` without `semantic_model` adds to it; it is created by its first dataset and
deleted with its last. It is a semantic model like any other: listed, inspected, edited (description, `ai_context`,
model-scoped metrics, relationships) and deleted through every surface. Creating another document of its name is
refused as a name collision.

A document belongs to the datasource it is stored under, since an Ossie document carries no connection. Loading a
document never connects to the database and never writes to storage.

Only Ossie's `0.3.0.dev0` shape loads. A key Ossie does not define, at any level, makes the document unloadable with an error naming the key; so do an unknown `version`, the legacy `semantic_model` wrapper, the legacy `custom_extensions` key, a YAML or JSON mapping key repeated at any depth (repeated `<<` merge directives are allowed), and a scalar YAML cannot build, such as `2024-02-30`, each named with its line; a save or edit of such text is refused. Upgrade earlier shapes with [`slayer import-osi`](../osi/osi_import.md). An unloadable document does not affect other documents or datasets.

## What a document becomes

**Datasets.** Each Ossie dataset is a native [dataset](datasets.md) of the datasource, exposing exactly its declared fields: a source column no field declares is not on the dataset. Its `source` is a table or a query; a table's unquoted parts fold as the database folds them (Ossie's identifier rule), and SLayer writes every part it reads exactly, such as a mixed-case table name, quoted. A structured source, `{kind: table, identifier: [main, eu.customers]}`, names its table by its parts, each one exact name; an edit that changes the table keeps that shape, and SLayer's own writers store strings. Each field's and metric's `display_name` is its display label, and its `extended_metadata` (`hidden`, `group_labels`, `default_aggregation`, `default_time_granularity`, `desired_direction`) its presentation attributes; an Ossie `label` is a categorization, kept as written and shown by `inspect`. `primary_key` is the dataset's primary key and each `unique_keys` entry, of one field or several, one of its unique keys ([Keys](datasets.md#keys)); a member of a composite primary key is no sole identifier. `dimension.is_time`, or Ossie's default for the field's `datatype`, sets the [time role](datasets.md#the-time-role), which decides the dataset's time axis. Dataset-scoped `metrics` are the dataset's metrics.

**Relationships.** Each top-level relationship becomes a named LEFT relationship on its `from` dataset, of its `cardinality` (`ManyToOne`, `OneToMany` or `OneToOne`, measured from `from` to `to`; absent means `ManyToOne`). A core relationship names only datasets of its own model; one into another model's dataset is held in the `SLAYER` entry of the model holding its `from` dataset. A many-to-many or unset-cardinality relationship, which Ossie cannot express, is held in its declaring dataset's `SLAYER` entry.

**Metrics.** Each top-level metric is a [model-scoped metric](#model-scoped-metrics).

A document's datasets work everywhere a standalone dataset does: queries, `inspect`, search, memories and relationships from other datasets.

## Model-scoped metrics

A query names a model-scoped metric by its bare name, without a population:

```json
{"metrics": ["revenue_per_customer"]}
```

On four customers with 650 of revenue this returns one row, `revenue_per_customer = 162.5`. Add dimensions as usual:

```json
{"metrics": ["revenue_per_customer"], "dimensions": ["customers.region"]}
```

A bare name in a query resolves to a query alias first, then to a model-scoped metric of the datasource, and otherwise fails with `UnknownMetricError`. A model-scoped metric works anywhere a query metric does: as an entry, inside an expression (`revenue_per_customer * 100`), in a metric filter and as an order key. Its result key is its name unless the query aliases it.

A model-scoped metric evaluates exactly as its expression written in place: each aggregate runs over the rows of the dataset it reads, so `revenue_per_customer` returns the same values as the inline `AGG(orders.total_revenue) / count(distinct customers.customer_id)`.

Its expression reads like a query:

- `d.f` is field `f` of dataset `d` of the same document;
- a bare name is another model-scoped metric;
- `AGG(d.m)` is the dataset metric `m` of `d`.

Saving a model-scoped metric through SLayer refuses an unqualified field, a source column, a dataset of another document, a dataset metric without `AGG`, a circular definition, and a name equal to a reserved word, a library function or a dataset of the datasource.

Ossie does not define a metric that reads another model-scoped metric, an aggregate that reads several datasets, or a call to a [custom aggregation](datasets.md#custom-aggregations) a dataset of the document declares, such as `doubled_total(orders.amount)`. SLayer evaluates all three, and stores them in the document's `SLAYER` entry rather than in its core `metrics`.

`inspect(reference="revenue_per_customer", entity_type="metric")` shows a model-scoped metric's expression, description, `ai_context`, owning document and any load warning; `datasets_summary` lists a datasource's model-scoped metrics, and search finds them as `<data_source>.<metric>`.

### AGG

`AGG(d.m)` evaluates the dataset metric `d.m` as one aggregate and returns the same values as `d.m`. It works in model-scoped metrics, in queries, and in stored dataset metrics, where it follows that definition's own references (`AGG(m)` for a metric of the same dataset, `AGG(path.m)` across a to-one relationship). Its argument must be a single dataset metric: `AGG` of a field, of a model-scoped metric or of any other expression is refused. `AGG(orders.revenue)` over a metric that evaluates a source measure stays the engine's measure. `AGG(d.m) FILTER (WHERE c)` evaluates `d.m` with `c` on every aggregation it reads; Ossie does not define it, so a metric using it is kept in its entry's `SLAYER` extension.

In a document's portable `sql`, Ossie allows `AGG` only in metrics: as `AGG(dataset.metric)` in a model-scoped metric, and as `AGG(source.measure)` in a dataset-scoped metric, which evaluates a measure of the dataset's source. A field calling `AGG` makes the document invalid, and a dataset metric using any other `AGG` form is stored in its `SLAYER` entry. SLayer loads, stores and exports `AGG(source.measure)` unchanged. It evaluates it where the source is a measure relation: on BigQuery, a source written exactly as `SELECT * FROM GRAPH_EXPAND('<graph>')`, optionally with the arguments `start_node => '<label>'` and `flatten_results => TRUE`, whose measures and their types SLayer reads from BigQuery's catalog. `AGG` of a column that is not a measure, and any other read of a measure (a field, a dataset filter, a key, a metric reading it outside `AGG`), are refused. On every other engine and source a query reading such a metric fails with a typed error naming the engine or the unsupported source form, and so does any model-scoped metric that reads it; [engine compliance](../interfaces/engine-compliance.md) records why.

## One namespace per datasource

A SLayer datasource is the equivalent of one Ossie semantic model, so within a datasource:

- dataset names are unique across all models together;
- model-scoped metric names are unique across all documents, and differ from every dataset name.

Names compare as [identifier case](references.md) specifies. A save that would introduce a duplicate is refused, naming both owners. When stored files collide (two hand-placed documents declaring `orders`), the colliding dataset is unloadable in every owner, and so is everything in the same document that depends on it; the rest loads.

## Fields without a datatype

A field that declares no `datatype` loads with an unknown type. Before the first query that reads it, the engine reads the live type of the field's expression and caches it; the type is never written to the document. `inspect` shows such a field's type as `unknown (resolved from the live column at query time)`.

[`slayer validate-datasets`](schema-drift.md#untyped-findings) reports each such field as an `untyped` finding, and `--force-clean` writes the live type into the document.

## Ossie metadata

Each dataset's, field's, dataset metric's, relationship's and model-scoped metric's `ai_context` is read into its `ai_context` attribute ([agent context](datasets.md#agent-context)), each field's `dimension` into its `dimension`, and the dataset's, field's, dataset metric's and relationship's other vendors' `nonportable_extensions` into its `nonportable_extensions`; each field's Ossie `label` is read into its `meta` as `osi_label`, so `inspect` and search show them. They stay in the document as written; a save writes them back only where they changed, a foreign extension core rejects (a malformed one) staying in the `SLAYER` entry with a warning that export reports. A key naming a field core cannot hold (a field reading a joined dataset, or a filtered one) is stored in the dataset's `SLAYER` entry.

## SLAYER entries

Settings Ossie has no place for travel in a `nonportable_extensions` entry with `vendor_name: SLAYER` on the entity they belong to: row filters, a dataset's `hidden`, access tags, custom aggregations, query-backed and `sql`-mode sources, field formats and granularities, a relationship's join type or `trusted` flag, a many-to-many or unset-cardinality relationship, a dataset's `enforced_keys`, and any definition that is not valid Ossie in its position. A relationship's cardinality is its core `cardinality` key. A document without a `SLAYER` entry loads as plain Ossie: each relationship as an untrusted one of its core cardinality, each dataset with no enforced keys.

`SLAYER` entries are read on every load. An entry that repeats core content applies only while that content is unchanged: after a hand edit of the core, the core wins and `inspect` shows a load warning naming the entity. A malformed entry is ignored with a load warning and affects no other entity, as is a relationship's entry declaring more than one relationship.

## What loads but cannot be evaluated yet

A valid document can hold entities SLayer cannot evaluate yet:

- an expression SLayer's expression reader cannot parse, such as the subquery `(SELECT 1)`;
- a model-scoped metric reading a field unqualified or outside an aggregate (a call to an aggregation a dataset of the
  document declares is an aggregate; one named like a library function only over that dataset's values);
- a metric calling an aggregation a dataset of the document declares where the dataset owning the aggregated value
  does not declare it, or declares it ambiguously by case, or a model-scoped metric applying one under `OVER`;
- a metric calling a function SLayer does not know, neither built in, a library function nor an aggregation a dataset
  of the document declares (`foo(amount)` warns `calls foo, which SLayer does not know`); SLayer refuses to save one;
- a model-scoped aggregate naming no dataset, such as `COUNT(*)`;
- a dataset-scoped metric evaluating a source measure with `AGG(source.measure)` where its source is no measure
  relation SLayer evaluates ([engine compliance](../interfaces/engine-compliance.md));
- a dataset-scoped metric whose only runnable form is a non-portable entry qualifying a name by another dataset or by
  a name the document does not declare (Ossie makes that a warning, not an error);
- an expression with no form that runs on the datasource and no entry that [translates](datasets.md), such as one
  written only in `DAX` or `MDX`; its warning names each dialect, the datasource's dialect and why each entry was
  skipped;
- a model-scoped metric reaching any of these, directly or through other model-scoped metrics, whose warning names the chain.

Such an entity loads with a warning shown by `inspect`, `datasets_summary`, search and the import report.

Names are stored as written, any non-empty string, and load live: a reference double-quotes a name that is not a
regular identifier (`"My Orders"."Order Total"`). A dataset, field, metric or relationship whose name starts with the
reserved `__slayer_` loads inert: no query reads it, search
does not list it, an `ignored_stored_entity` warning names it, `inspect` and `datasets_summary` show it, and its text
round-trips through every save and export. SLayer refuses to author such a name. A query reading it fails with a typed error naming the entity and the reason; nothing else is affected. SLayer refuses to author such an entity itself.

A query without a population whose metrics read no dataset (`NOW()`) fails with `NoRowSourceError`.

## Editing

**Through the dataset tools.** `edit_dataset`, `delete_dataset`, `create_dataset` with `semantic_model`, the REST and CLI dataset writes, ingestion, sampling, `--force-clean` and `--persist-cardinality` all edit a document's datasets inside the document. Each field, metric, key and relationship is written as Ossie core in the form an export gives it (a SLayer formula such as `count_distinct(x)` as its Ossie SQL, the formula as written kept in its `SLAYER` entry); content with no Ossie form that keeps SLayer's meaning (a field reading another dataset, a transform, a many-to-many relationship) is written only as a `SLAYER` entry. A relationship added to a document dataset lands in the document's top-level `relationships`.

**Text fidelity.** A save patches only what it changes: comments, key order, quoting, blank lines and formatting of untouched parts are kept, in YAML and SQLite storage alike. Writes to a datasource's documents are serialised and a multi-file write is journaled, so no edit is lost and a crash never leaves a half-done move. A document edited by hand is picked up on the next query.

**The document itself.** Create, edit and delete documents through MCP (`create_semantic_model`, `edit_semantic_model`, `delete_semantic_model`), REST (`/semantic-models`), the [Python client](../reference/python-client.md#semantic-models) or the [CLI](../reference/cli.md#slayer-semantic-models). `create_semantic_model(datasets=[...])` and `edit_semantic_model(add_datasets=[...])` move datasets of any model of the datasource (the datasource model included) into a model by their reference: a dataset document's text stays as it is, and each relationship it takes part in moves to the model holding its `from` dataset. A dataset a save adds to a flat model is written inline; one added to a split model gets its own dataset document. `layout` switches a model between the two.

**Deleting.** Deleting a document dataset runs the usual dataset cascade (embeddings, memory links, relationships into it) and removes its relationships from the document. Deleting a document deletes all its datasets and model-scoped metrics.

**Changes never break a model-scoped metric.** A model-scoped metric reads datasets, their fields, dataset metrics through `AGG(d.m)`, and other model-scoped metrics by name. Saving, editing, deleting or moving a dataset, saving a dataset's SLayer extensions, and saving, editing or deleting a document are refused with `StoredDependentBreakError` when they would leave a stored metric reading something that is not there, directly or through other model-scoped metrics. The error lists every metric with the reference or chain that breaks, together with any [ontology mapping](ontologies.md) the change breaks. Remove or edit the metric first. A reference that was already unresolved never blocks a change. Changes that follow the database (ingest, applying schema drift) apply anyway with a `StoredDependentUnresolvedWarning` naming each metric, and each broken metric written in the document's Ossie core moves to its `SLAYER` entry, so the document stays Ossie-valid. A model-scoped metric reading something that is not there does not load: the load error names the reference or the chain, and every other entity still loads.

A save judges only what it adds or changes, plus whatever depends on that, so a stored metric SLayer cannot evaluate never blocks an unrelated edit.

**Access tags.** Through an [access-filtered store](../configuration/storage.md#access-filtered-storage), a document dataset the caller cannot access reads as deleted, relationships into it are pruned, and every model-scoped metric reading it, directly or through other model-scoped metrics, is unknown. The document's text reads without those entities; a replace or edit keeps them, and a write that names one, deleting a document that holds one, or a change that would break one raises `HiddenContentConflictError`.

## Import and export

- [Importing Ossie documents](../osi/osi_import.md): `slayer import-osi` stores documents natively, flat or split.
- [Exporting to Ossie](../osi/osi_export.md): `slayer export-osi` writes one document per datasource, or with
  `--layout split` a model folder.
