## MODIFIED Requirements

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

## ADDED Requirements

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
