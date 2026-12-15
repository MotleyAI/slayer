## MODIFIED Requirements

### Requirement: Export writes one current-spec document per datasource
`slayer export-osi --datasource X` and the Python export API SHALL write the datasource's semantic model — every model of `X`, its datasource model included (and, on a backend without the semantic-model hooks, every standalone dataset) — as one flat current-spec Ossie document (`version: 0.3.0.dev0`) that validates against the pinned upstream Ossie schema, or, with `layout: split`, as that document split ("A split export writes a model folder"). Every dataset SHALL export by one rule: each Ossie-defined key of its stored entity exactly as stored, and, wherever the dataset's `SLAYER` entry changes what its core means (row filters, a query-backed or `sql`-structured source, SLayer-only fields and metrics), the rules below in place of the stored core for that content; a dataset with no stored entity (a backend without the semantic-model hooks) SHALL export by the rules below. When `X` holds exactly one model, none of whose entities carry such `SLAYER` content, no `--datasets` subset is given and extensions are not omitted, the output SHALL be that model as stored: its stored text unchanged when it is one flat document, and its resolved document when it references dataset documents (converted to JSON only when the output file is JSON). With `--no-extensions`, the output for such a document SHALL be that text with only its `SLAYER` entries removed, every other line kept. Otherwise the document SHALL hold every dataset, relationship and model-scoped metric of `X`; the document's `name` and `description` SHALL come from the datasource, except that when `X` holds exactly one model the document's `name`, `description`, `ai_context` and other vendors' non-portable extensions SHALL be that model's own; and each source model's `name`, `description`, `ai_context`, non-portable extensions and the names of its datasets SHALL be carried in a document-level `SLAYER` entry, so that importing the export into an empty datasource restores each source model. Datasets SHALL be ordered by name, and fields, metrics and relationships in a deterministic order, so that exporting unchanged content twice produces identical documents. Export SHALL NOT access the database directly; any metadata it needs SHALL be read through the query engine.

#### Scenario: Exported document validates
- **WHEN** a datasource with table-backed, sql-mode and query-backed models, joins and measures is exported
- **THEN** the document declares `version: 0.3.0.dev0` and validates against the pinned Ossie schema

#### Scenario: Deterministic output
- **WHEN** the same unchanged models are exported twice
- **THEN** the two documents are byte-identical

#### Scenario: No direct database access for table and sql-mode models
- **WHEN** a datasource holding only table-backed and sql-mode models is exported through an engine whose database client fails on every call
- **THEN** the export succeeds

#### Scenario: Imported source columns round trip
- **WHEN** a document whose dataset-scoped metrics read `source.quantity` and `source.amount` is imported, exported, validated, re-imported and exported again
- **THEN** both exports are byte-identical to the original document, and both metrics return the same values as before

#### Scenario: A single-document datasource exports verbatim
- **WHEN** a datasource holds only the document `sales`, whose text carries comments, and is exported to YAML
- **THEN** the output equals the stored text of `sales`

#### Scenario: No extensions strips only SLAYER entries
- **WHEN** a datasource holds only the document `sales`, one of whose datasets carries a `SLAYER` entry holding its `hidden` flag and a `DBT` entry, and is exported with `--no-extensions`
- **THEN** the output equals the stored text without the `SLAYER` entry, and the `DBT` entry and every other line are kept

#### Scenario: Two documents and a standalone dataset merge
- **WHEN** a datasource holds documents `sales` and `support` and the dataset `stores` of its datasource model with a relationship into `sales`'s dataset `orders`, and is exported and imported into an empty datasource
- **THEN** the export is one valid document holding all three models' datasets and the relationship, and the re-import restores the documents `sales` and `support` and the dataset `stores` in the datasource model

#### Scenario: A SLayer row filter exports as a filtered source
- **WHEN** dataset `orders` of the document `sales` carries the `SLAYER` row filter `status <> 'test'`, and the datasource is exported with and without extensions
- **THEN** in both exports the `source` of `orders` is a query returning exactly the rows of its table where the filter holds

#### Scenario: Stored Ossie keys export as stored
- **WHEN** a dataset of the datasource model declares a two-field `unique_keys` entry, a `Date` field with `is_time: false`, and a field whose expression carries a `DUCKDB` entry, and its DuckDB datasource is exported
- **THEN** the exported dataset carries the same `unique_keys` entry, `is_time: false` and the same expression with every dialect entry

### Requirement: Fields

Every field whose definition reads only its own dataset SHALL export as a field named by the field's name. Its expression SHALL read the dataset source's physical columns, with each path to another field of the same dataset replaced by that field's definition, on the syntax of the form it appears in. A field with a `filter` SHALL export with the expression `CASE WHEN <filter> THEN <value> END`, so that it is masked in every position, and every filter SHALL be applied exactly once however many definitions are replaced into one another. A field's display label, its Ossie `label`, its `description`, its `extended_metadata` properties and its imported Ossie `ai_context` SHALL export as the field's `display_name`, `label`, `description`, `extended_metadata` and `ai_context`; text that the importer appended to a description from `ai_context` SHALL NOT be exported a second time.

#### Scenario: Renamed column
- **WHEN** field `total_amount` has `expression: o_totalprice`
- **THEN** exported field `total_amount` has the expression `o_totalprice`

#### Scenario: Derived column over another derived column
- **WHEN** `net` is `orders.gross - discount` and `gross` is `price * quantity`
- **THEN** field `net`'s expression reads only `price`, `quantity` and `discount`

#### Scenario: Filtered column
- **WHEN** field `completed_amount` has `expression: amount` and `filter: status = 'completed'`, over rows (completed, 10), (open, 5), (completed, 7)
- **THEN** exported field `completed_amount` evaluates to 10, NULL and 7 on those rows

#### Scenario: Imported description is stable
- **WHEN** a document with a field carrying `description` and `ai_context` instructions is imported and then exported
- **THEN** the exported field's `description` equals the original `description`

### Requirement: SLayer-only content travels in a SLAYER extension

Unless extensions are disabled, every exported entity SHALL carry exactly one `nonportable_extensions` entry with `vendor_name: SLAYER`, whose `data` is a versioned payload object holding only what Ossie has no place for: a join's type, name, cardinality and declaring models; a measure's formula, model, name, type and metadata; a column's format, granularity, allowed aggregations, metadata, and its type and value/filter split; a model's hidden flag, access tags, default time dimension, metadata, custom aggregations, source structure (table or SQL plus row filters, or saved queries plus variables), and its SLayer-only columns and measures. SLayer-only columns are those reading joined models. SLayer-only measures are those not exportable as metrics: transforms, ranked `first`/`last`, windowed or partitioned aggregates, aggregates reading several models, and measures whose route to a model is ambiguous. Each payload SHALL carry a fingerprint of the Ossie content it was exported with. Non-portable extensions of other vendors recorded on an imported entity or document, including on models stored before SLayer recorded them as objects, SHALL be re-emitted under `nonportable_extensions` with their `data` object unchanged, whether or not extensions are disabled, after validation against the schema's extension shape; one whose `data` is not a JSON-representable object SHALL be reported and omitted. No exported document SHALL carry the key `custom_extensions`.

#### Scenario: Transform measure
- **WHEN** `orders` has the measure `revenue_growth: change_pct(revenue)`
- **THEN** no metric `revenue_growth` is exported, `orders`' extension carries it, and the report lists it as SLayer-only

#### Scenario: Cross-model operand
- **WHEN** `orders` has the measure `discounted: sum(amount * customers.rate)`
- **THEN** no metric `discounted` is exported and `orders`' extension carries it

#### Scenario: Column reading a joined model
- **WHEN** `orders` has the column `segment` with `sql: customers.segment`
- **THEN** dataset `orders` has no field `segment`, and its extension carries the column

#### Scenario: Foreign extension preserved
- **WHEN** an imported field carried a non-portable extension `{vendor_name: ACME, data: {k: 1}}`
- **THEN** the exported field carries that extension with `data` unchanged, next to its `SLAYER` extension, and the document validates against the vendored schema

#### Scenario: Document-level foreign extension
- **WHEN** the exported models were imported from a document whose root carried `{vendor_name: DBT, data: {project_name: shop}}`, and the export runs with and without extensions
- **THEN** both exported documents carry that entry at their root and validate against the vendored schema

#### Scenario: Model stored before the shape change
- **WHEN** a model stored by SLayer 1.8 records a field's foreign extension as `{vendor_name: ACME, data: '{"k": 1}'}` and another as `{vendor_name: ACME, data: 'not json'}`
- **THEN** the exported field carries the first with `data: {k: 1}`, omits the second, and the report names the second as malformed

## ADDED Requirements

### Requirement: A split export writes a model folder
`slayer export-osi --datasource X --layout split --out DIR` and the Python export API with `layout="split"` SHALL write the document "Export writes one current-spec document per datasource" defines as Ossie's multi-file models split it: into `DIR`, one split model document holding every model-level property of that document and, in `datasets`, one reference per dataset in the document's order and no inline dataset, plus one dataset document per dataset holding the document's `version` and that dataset. File names SHALL follow `models/stored-format` › Stored file names are derived from names and recorded in the reference, each reference's `iri` naming its file. Resolving the folder SHALL give a document equal to the flat export of the same content. The model document SHALL pass Ossie's split-model schema and each dataset document its dataset-document schema. An existing file of a name the export would write SHALL make the export fail with a typed error naming the file, writing nothing. `layout` SHALL default to `flat`, whose output is unchanged. A split export SHALL be YAML.

#### Scenario: A datasource exports split
- **WHEN** a datasource holding the datasets `orders` and `customers` and a relationship between them is exported with `--layout split` into an empty folder
- **THEN** the folder holds one model document whose `datasets` are references to two dataset documents, the relationship is in the model document, and resolving the folder equals the flat export

#### Scenario: Split export, import and export round-trip
- **WHEN** that folder is imported into an empty datasource and exported again with `--layout split` into another empty folder
- **THEN** both folders hold the same files with the same texts

#### Scenario: An existing file is never overwritten
- **WHEN** the target folder already holds a file named like one of the dataset documents
- **THEN** the export fails with a typed error naming that file, and no file in the folder changes

### Requirement: Display names and extended metadata export in core
Every exported field and metric SHALL carry its display label as `display_name` and its `extended_metadata` properties as Ossie defines them (`models/extended-metadata`), and no `SLAYER` entry SHALL hold a field's `hidden` flag or an exported metric's display label.

#### Scenario: A hidden field and a labelled metric export in core
- **WHEN** a dataset created through the dataset tools has field `ssn` with `hidden: true` and metric `revenue` with label `Revenue` and `desired_direction: higher_is_better`, and is exported
- **THEN** field `ssn` carries `extended_metadata: {hidden: true}`, metric `revenue` carries `display_name: Revenue` and `extended_metadata: {desired_direction: higher_is_better}`, and neither's `SLAYER` entry holds them
