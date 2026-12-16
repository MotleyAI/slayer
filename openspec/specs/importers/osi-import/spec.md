# importers/osi-import Specification

## Purpose
Imports Ossie (OSI) semantic-model documents into SLayer models: datasets become models, relationships become joins, metrics become measures, and anything that cannot be expressed exactly is reported rather than silently lost.

## Requirements

### Requirement: Current-spec documents import
The importer SHALL accept a flat Ossie document that holds one semantic model at its root (`version`, `name`, `datasets`, and optionally `description`, `ai_context`, `relationships`, `metrics`, `nonportable_extensions`). A document declaring `0.3.0.dev0` SHALL be stored as written after it passes the validity check ("Invalid documents are refused with every reason"). A flat document declaring an earlier version (`1.0`, `0.1.0`, `0.1.1` or `0.2.0.dev0`) SHALL be upgraded as Ossie's migration guidance prescribes — its `version` set to `0.3.0.dev0`, `custom_extensions` converted, root-level `dialects` and `vendors` declarations removed — then validated and stored, and the report SHALL list each change made. A document declaring any other version SHALL be refused with an error naming the version.

#### Scenario: Flat document imports end to end
- **WHEN** a file holds `version: 0.3.0.dev0`, `name: shop`, two datasets `orders` and `customers` with declared fields, a relationship `orders → customers`, and a model-scoped metric `SUM(orders.amount)`
- **THEN** the document `shop` is stored with its text unchanged, the datasource exposes datasets `orders` and `customers` with a many-to-one relationship from `orders` to `customers`, and the model-scoped metric answers by bare name

#### Scenario: Earlier flat document keeps importing
- **WHEN** the same document declares `version: 0.2.0.dev0`
- **THEN** it is stored declaring `0.3.0.dev0`, exposes the same datasets, relationship and metric, and the report lists the version change

#### Scenario: Unknown version
- **WHEN** a flat document declares `version: 0.4.0`
- **THEN** the import refuses it with an error naming the version and stores nothing for it

#### Scenario: Document-level extensions kept
- **WHEN** a document carries `nonportable_extensions: [{vendor_name: DBT, data: {project_name: tpcds_analytics}}]` at its root
- **THEN** the stored document keeps that entry unchanged

### Requirement: Legacy wrapper documents keep importing
A document whose root holds a `semantic_model` key and that does not declare `0.3.0.dev0` SHALL be treated as a legacy document. Each model of the wrapper (each element of an array, or the single object) SHALL be split into its own flat `0.3.0.dev0` document, carrying the model's content and every non-portable extension, as Ossie's migration guidance prescribes; no model SHALL be dropped and no existing document SHALL be overwritten by a split without the import naming it. A legacy dataset exposes its introspected source columns as well as its fields, so for each legacy dataset the importer SHALL introspect the datasource and write each source column that no field declares as a declared field reading that column, typed from the database; this upgrade alone SHALL require a reachable datasource. The report SHALL list each split and each field added. A legacy model-level metric's bare reference that exactly one dataset of the model declares (as a field, or as a column added by this upgrade) SHALL be written as `dataset.name`; a metric holding an ambiguous or unresolvable bare reference SHALL be stored as written and reported as not evaluable. The report SHALL list each rewritten metric.

#### Scenario: Legacy array with two models
- **WHEN** a file holds `semantic_model: [ {name: a, datasets: [...]}, {name: b, datasets: [...]} ]`
- **THEN** the datasource gains the flat documents `a` and `b`, and the report lists the split

#### Scenario: Legacy object-valued wrapper
- **WHEN** a file holds `semantic_model: {name: a, datasets: [...]}`
- **THEN** the datasource gains the flat document `a`

#### Scenario: Wrapper without a version
- **WHEN** a file holds `semantic_model: [...]` and no `version`
- **THEN** its models are upgraded as legacy, each stored declaring `0.3.0.dev0`

#### Scenario: Introspected columns become declared fields
- **WHEN** a legacy dataset `orders` declares only the field `order_id` and its source also has the column `amount`
- **THEN** the stored document's `orders` declares a field `amount` reading `amount`, and the report lists it

#### Scenario: Unqualified legacy metrics are qualified
- **WHEN** a legacy model declares `orders` with field `amount` and the model-level metric `total_amount: SUM(amount)`
- **THEN** the stored document's metric reads `SUM(orders.amount)`, it answers by bare name, and the report lists the rewrite

### Requirement: Invalid documents are refused with every reason
A document that is not valid Ossie SHALL be refused with every reason, each naming its entity: a root mixing both semantic-model shapes, a root that is none of a semantic-model, ontology or mapping document, an empty or malformed `semantic_model`, a wrapper declaring `0.3.0.dev0`, a key Ossie does not define, a duplicate name (compared as Ossie compares identifiers), a key or relationship naming an undeclared field, mismatched relationship key lengths, a relationship naming a dataset outside the document, a metric reference that breaks Ossie's metric scoping, an expression with neither `sql` nor a `nonportable_dialects` entry, and an extension whose `data` is not a JSON object. Ontology and mapping documents SHALL be refused by the rules of the `ontologies/ontology-documents` capability. A file whose YAML or JSON repeats an explicit mapping key, at any depth, SHALL be refused naming every repeated key and its line, as upstream `validate.py` refuses it; repeated YAML merge directives SHALL be allowed and a key a merge supplies SHALL be overridable. A scalar the YAML loader cannot build SHALL be a reason naming the value and its line, never an unhandled error. When the text cannot be read into a document (unparseable, a repeated key, an unbuildable scalar), those reasons SHALL be the only ones reported for the file. A refused document SHALL store nothing; the other files of the same import SHALL still be imported, and the command SHALL exit non-zero when any file was refused.

#### Scenario: Every reason is listed
- **WHEN** a document has a duplicate field name in `orders` and a relationship naming the undeclared field `customer_ref`
- **THEN** the import refuses it, naming both problems, and the other files of the import are stored

#### Scenario: Mixed shape
- **WHEN** a file holds both `semantic_model: [...]` and `datasets: [...]` at its root
- **THEN** that file is refused with an error naming it, the other files in the same import are stored, and the command exits non-zero

#### Scenario: Empty legacy wrapper
- **WHEN** a file holds `semantic_model: []`
- **THEN** that file is refused with an error naming it

#### Scenario: Wrapped 0.3 document
- **WHEN** a file declares `version: 0.3.0.dev0` and holds `semantic_model: [...]`, and another file in the same import is a valid flat document
- **THEN** the wrapped file is refused with an error naming it and saying `0.3.0.dev0` documents are flat, and the flat file is stored

#### Scenario: Ontology document
- **WHEN** a file holds none of root `datasets`, `semantic_model`, `ontology`, or the mapping keys `concept_mappings`, `ontology_ref` and `semantic_model_ref`
- **THEN** that file is refused with an error naming it as none of a semantic-model, ontology or mapping document

#### Scenario: Every repeated key is listed
- **WHEN** a YAML file's dataset `orders` declares `name` twice and its field `amount` declares `expression` twice, and another file in the same import is valid
- **THEN** the first file is refused naming both repeated keys with their lines, nothing of it is stored, the other file is stored, and the command exits non-zero

#### Scenario: A repeated key in JSON
- **WHEN** a JSON document repeats the key `source` in a dataset
- **THEN** the import refuses it naming `source` and its line

#### Scenario: Repeated merge directives are allowed
- **WHEN** a YAML document's field merges two anchors with two `<<` entries and overrides a merged key
- **THEN** the document imports, the field taking the overriding value

#### Scenario: An unbuildable scalar is a reason
- **WHEN** a YAML document's dataset `description` is the untagged value `2024-02-30`
- **THEN** the import refuses the file naming the value and its line, and the command exits non-zero without a traceback

#### Scenario: A repeated key is refused in flat and legacy documents
- **WHEN** a flat `0.3.0.dev0` document, and separately a legacy `semantic_model:` document, each repeat the key `source` in one dataset
- **THEN** each file is refused with an error naming the key `source`, and neither stores anything

### Requirement: The shipped example is a valid current-spec document
The worked example `docs/examples/13_osi_import/shop.osi.yaml` SHALL validate against the pinned upstream Ossie schema, SHALL import as a native document, and SHALL answer every query of its example notebook.

#### Scenario: Example validates and imports
- **WHEN** the worked example is validated against the pinned schema and imported into the demo DuckDB
- **THEN** validation passes, it is stored as a document, and its example queries return results

### Requirement: Upstream examples import
Every file of the upstream Ossie `examples/` directory at the pinned commit SHALL be vendored unchanged. Each core semantic-model example SHALL import as a native document and load; each ontology and mapping example SHALL import by the rules of the `ontologies/ontology-documents` capability, with no refusal.

#### Scenario: Renamed-fields example
- **WHEN** `renamed_fields.yaml` is imported
- **THEN** datasets `orders` and `customers` load, and `gross_revenue` returns the sum of `o_totalprice`

#### Scenario: TPC-DS example
- **WHEN** `tpcds_semantic_model.yaml` is imported
- **THEN** its five datasets load, and the report lists exactly its three window-function metrics as not evaluable yet

#### Scenario: Flights semantic model
- **WHEN** `flights.semantic_model.yaml` is imported
- **THEN** its six datasets load and the report lists nothing as not evaluable

#### Scenario: Ontology examples
- **WHEN** each of these runs is imported into its own empty store: `flights.ontology.yaml`, `flights.semantic_model.yaml` and `flights.mapping.yaml` into datasource `flights`; `flights.yaml` into datasource `flights`; `sap_business_partner.ontology.yaml`, `sap_business_partner.semantic_model.yaml` and `sap_business_partner.mapping.yaml` into datasource `sap`; `foaf_owl_import.yaml`
- **THEN** nothing is refused; the stores hold ontology `Flights` with mapping `flights_mapping` in `flights` (twice), ontology `sap_business_partner` with mapping `sap_business_partner_mapping` in `sap`, and ontology `foaf`; every mapping resolves; and the `flights.yaml` run reports its embedded mapping as an upgrade

### Requirement: Legacy custom_extensions keep importing
The importer SHALL read the legacy key `custom_extensions`, whose entries carry `data` as a JSON-encoded string, at every level that carries `nonportable_extensions` (document, dataset, field, metric, relationship), whatever version the document declares. Each legacy entry's string SHALL be decoded and stored as a `nonportable_extensions` entry with that object, after the entity's existing entries, as part of the upgrade the report lists. A legacy entry whose string does not decode to a JSON object SHALL refuse the document with that reason. A document that uses the legacy key anywhere SHALL add exactly one informational entry to the report, naming the document.

#### Scenario: SLayer 1.8 export restores
- **WHEN** a document declaring `0.3.0.dev0` carries its `SLAYER` payloads under `custom_extensions` as JSON strings
- **THEN** the stored document carries the same payloads as `nonportable_extensions` objects, its datasets read back with the same SLayer structure as the same document written with `nonportable_extensions`, and the report holds one informational entry naming the document

#### Scenario: Legacy key at every level
- **WHEN** a document carries a legacy `ACME` entry with `data: '{"k": 1}'` on its root, a dataset, a field, a metric and a relationship
- **THEN** each stored entity carries an `ACME` `nonportable_extensions` entry with `data` equal to `{k: 1}`, no `custom_extensions` key remains, and the report holds exactly one informational entry for the legacy key

#### Scenario: Both keys on one entity
- **WHEN** a field carries `nonportable_extensions: [{vendor_name: ACME, data: {a: 1}}]` and `custom_extensions: [{vendor_name: OTHER, data: '{"b": 2}'}]`
- **THEN** the stored field carries both entries under `nonportable_extensions`, `ACME` first

#### Scenario: Legacy string that is not an object
- **WHEN** a legacy entry's `data` is `'[1, 2]'` or `'not json'`
- **THEN** the import refuses the document, naming the entity and vendor

### Requirement: Extension data must be a JSON object
A non-portable extension entry SHALL be accepted only when its `data` is an object whose keys are strings and whose values, at every depth, are JSON values: strings, finite numbers, booleans, null, arrays and objects. A document holding an entry whose `data` is not an object, or holds a date, a timestamp, a non-finite number or a non-string key at any depth, SHALL be refused, naming the entity and vendor.

#### Scenario: Unquoted date under data
- **WHEN** a dataset's entry carries `data: {released: 2024-01-01}` with the date unquoted in YAML
- **THEN** the import refuses the document, naming the dataset and the vendor

#### Scenario: Nested non-finite number
- **WHEN** an entry carries `data: {stats: {ratio: .inf}}`, `{stats: {ratio: -.inf}}` or `{stats: {ratio: .nan}}`
- **THEN** the import refuses the document, naming the entity and the vendor

#### Scenario: Nested timestamp or non-string key
- **WHEN** an entry carries `data: {log: {at: 2024-01-01T00:00:00Z}}` or `data: {codes: {1: one}}`
- **THEN** the import refuses the document, naming the entity and the vendor

#### Scenario: Data that is not an object
- **WHEN** an entry carries `data: [1, 2]` or `data: text`
- **THEN** the import refuses the document, naming the entity and the vendor

### Requirement: Import stores the document natively, verbatim
`slayer import-osi <path> --datasource X` SHALL store each valid current-shape document it reads as a native semantic-model document of datasource `X` (`models/semantic-model-documents`), named by the document's `name`, with its text unchanged and in the layout it is written in: a flat document as one model document, a split model document with each dataset document it references ("Split models import"). It SHALL NOT introspect the datasource and SHALL NOT need it to be reachable, except to upgrade a legacy document ("Legacy wrapper documents keep importing"). Importing a document over an existing document of the same name SHALL replace it. Whether SLayer can evaluate each entity SHALL NOT be checked at import: an entity SLayer cannot evaluate yet SHALL be stored and listed in the import report with the reason.

#### Scenario: Import keeps comments and needs no database
- **WHEN** a valid document with comments is imported into a datasource whose database is unreachable
- **THEN** the import succeeds and the stored text equals the file's text

#### Scenario: A windowed metric is reported, not refused
- **WHEN** upstream's `tpcds_semantic_model.yaml` is imported
- **THEN** the document is stored whole with its text unchanged, and the report lists none of `cumulative_sales`, `brand_rank_in_store` and `monthly_sales_change` as not evaluable

#### Scenario: The TPC-DS window metrics evaluate
- **WHEN** the imported TPC-DS document is queried over a small fixture of `store_sales`, `date_dim`, `store` and `item` for `cumulative_sales` by `date_dim.d_date`, `brand_rank_in_store` by `store.s_store_sk` and `item.i_brand`, and `monthly_sales_change` by `date_dim.d_year` and `date_dim.d_moy`
- **THEN** each returns the values the metric's SQL gives when run by hand over the grouped fixture, and each queried without the grouping its window names fails with a typed error naming the missing key

### Requirement: Re-import replaces datasets converted in 1.x
When a document is imported into a datasource holding standalone datasets that a 1.x import created from a document of the same `name`, the import SHALL replace those datasets with the native document. Each model-scoped metric the 1.x import attached to an anchor dataset SHALL become the document's model-scoped metric and SHALL be listed in the report as moved. SLayer-only content of a replaced dataset that the new document does not express SHALL be carried into `SLAYER` entries of the corresponding document entity, and a field's hidden flag into its core `extended_metadata`, never dropped; content that names an entity the new document no longer declares SHALL be listed in the report. References to the replaced datasets by name SHALL keep resolving.

#### Scenario: An anchored metric moves into the document scope
- **WHEN** a 1.x import stored `orders.revenue_per_customer` from a document whose top-level metric `revenue_per_customer` it anchored on `orders`, and that document is imported again
- **THEN** `revenue_per_customer` answers by bare name, `orders.revenue_per_customer` no longer exists, and the report lists the move

### Requirement: Ontology and mapping documents import with their references
`import-osi` SHALL store an ontology document as a global ontology, whatever `--datasource` names, and a mapping document under `--datasource`. Within one import, ontology documents SHALL be imported first, semantic-model documents next and mapping documents last, so a mapping resolves against documents of the same import whatever the file order. A mapping whose ontology or semantic model was refused in the same import SHALL be refused, naming that document. Re-importing an ontology or mapping SHALL replace the stored one, subject to the integrity rules of the `ontologies/ontology-documents` capability.

#### Scenario: File order does not matter
- **WHEN** a folder holding `a.mapping.yaml`, `b.semantic_model.yaml` and `c.ontology.yaml`, where the mapping references the other two, is imported into datasource `ds`
- **THEN** all three are stored and the mapping resolves

#### Scenario: A refused ontology refuses its mapping
- **WHEN** an import holds an ontology whose concept extends an undeclared concept, and a mapping referencing that ontology
- **THEN** both are refused, the mapping's reason naming the refused ontology, and the command exits non-zero

### Requirement: Embedded ontology mappings are upgraded
An ontology document carrying the deprecated `ontology_mappings` SHALL import as follows: each entry's inline `semantic_model` SHALL be imported into `--datasource` as a semantic-model document by the rules for those documents; each entry SHALL become a standalone mapping in `--datasource` named by the entry's `name`, whose `ontology_ref.name` is the ontology's `name`, whose `semantic_model_ref.name` is the inline semantic model's `name`, and whose `concept_mappings` are the entry's; the ontology SHALL be stored without `ontology_mappings`. The report SHALL list exactly one upgrade entry naming the document. When the inline semantic model or the resulting mapping is refused, the whole document SHALL be refused and nothing of it stored.

#### Scenario: flights.yaml is upgraded
- **WHEN** `flights.yaml` is imported into datasource `flights` of an empty store
- **THEN** ontology `Flights` is stored without `ontology_mappings`, semantic model `Flights semantic model` and mapping `flights_mapping` are stored in `flights`, the mapping's concept mappings equal those of `flights.mapping.yaml`, and the report lists one upgrade entry naming `flights.yaml`

### Requirement: Relationship cardinality imports
The importer SHALL read a relationship's `cardinality` (`ManyToOne`, `OneToMany` or `OneToOne`) and store it in the document as written. A relationship without the key SHALL import as many-to-one. Any other value SHALL refuse the document, naming the relationship.

#### Scenario: A one-to-many relationship imports
- **WHEN** a document declares `customers_to_visits` from `customers` to `visits` with `cardinality: OneToMany`
- **THEN** the stored document holds the relationship as written and `customers` reads back with a one-to-many relationship to `visits`

#### Scenario: An unknown cardinality is refused
- **WHEN** a relationship declares `cardinality: ManyToMany`
- **THEN** the import refuses the document, naming the relationship and the value

### Requirement: The earlier dialects key keeps importing
The importer SHALL read an expression's earlier key `dialects` as `nonportable_dialects`, on every field and metric, whatever version the document declares, and SHALL store the document with the key respelled as part of the upgrade the report lists. A document that uses the earlier key anywhere SHALL add exactly one informational entry to the report, naming the document. An expression carrying both keys SHALL refuse the document, naming the entity.

#### Scenario: A SLayer 2.1 export restores
- **WHEN** a document exported by 2.1 holds a field whose expression is `{dialects: [{dialect: POSTGRES, expression: "amount / qty"}]}`
- **THEN** the stored document holds `{nonportable_dialects: [{dialect: POSTGRES, expression: "amount / qty"}]}`, the field evaluates as before, and the report holds one informational entry naming the document

#### Scenario: Both keys on one expression
- **WHEN** a metric's expression carries both `dialects` and `nonportable_dialects`
- **THEN** the import refuses the document, naming the metric

### Requirement: Split models import
`slayer import-osi <path>` and the Python import API SHALL accept a split model document, given as its file or within a folder, and SHALL classify every document of a folder by content as `models/stored-format` does: a document with a top-level `dataset` is a dataset document; any other is a model document, flat or split. A split model document SHALL be resolved as Ossie's multi-file models define it: the document is checked against the split-model schema; each reference's `iri` SHALL obey the same-folder rule and name a regular file of the document's own folder, compared exactly, case included; that file SHALL be a dataset document valid against the dataset-document schema, whose `version` equals the model document's and whose dataset's `name` equals the reference's `name`; and the resolved document SHALL pass the validity check ("Invalid documents are refused with every reason"). Every resolution error SHALL be reported naming the files involved, and a model with any error SHALL be refused whole, storing none of its files. A dataset document no imported model references SHALL be reported as a warning and SHALL NOT be imported. A resolved model SHALL be stored split, its model document and each dataset document with its text unchanged under its own file name; a file name that the datasource's folder already holds for a different document SHALL be replaced by a name the store derives, the reference's `iri` rewritten to it, so that the stored model resolves to the same document.

#### Scenario: A split folder imports
- **WHEN** a folder holds `sales.semantic_model.yaml` referencing `orders.dataset.yaml` and `customers.dataset.yaml`, both valid, and is imported into datasource `shop`
- **THEN** model `sales` is stored split with the three texts unchanged under their file names, and `shop` exposes `orders` and `customers` of `sales`

#### Scenario: Upstream's split example imports
- **WHEN** upstream's `examples/tpcds_split/` folder of PR 827 is imported
- **THEN** the model resolves to a document equal to upstream's `tpcds_semantic_model.yaml` in every Ossie-defined key, and is stored split

#### Scenario: A reference out of the folder is refused
- **WHEN** a split model document's reference has `iri: ../orders.dataset.yaml`, and another's names a missing file
- **THEN** each model is refused with an error naming the model document and the `iri`, and nothing of it is stored

#### Scenario: A version mismatch is refused once
- **WHEN** a referenced dataset document declares a `version` other than its model document's
- **THEN** the model is refused with one error naming both files

#### Scenario: A stray dataset document warns
- **WHEN** a folder holds a flat model document and a dataset document no model references
- **THEN** the flat model is imported, and the report warns that the dataset document was not imported, naming its file

#### Scenario: A clashing file name is renamed
- **WHEN** datasource `shop` already stores `orders.dataset.yaml` for dataset `orders` of its datasource model, and a split model `sales` is imported whose reference `{name: sales_orders, iri: orders.dataset.yaml}` names its own file of that name
- **THEN** `sales`'s dataset document is stored under another file name, its reference's `iri` names that file, the datasource model still resolves with `orders`, and `sales` resolves to the imported document
