## MODIFIED Requirements

### Requirement: Every stored dataset is an Ossie dataset in its datasource's folder
The YAML store SHALL keep each datasource's datasets, relationships and models in `semantic_models/<data_source>/`, as Ossie documents recognised by content:
- a **model document** is an Ossie document whose `datasets` entries are each an inline dataset or a reference (`name` and `iri`) to a dataset document, as Ossie's multi-file models define it; it is **split** when at least one entry is a reference, and **flat** otherwise;
- a **dataset document** holds `version` and one `dataset`, and is referenced from `datasets` of exactly one model document of the same folder.

A dataset a save adds to a model SHALL be stored inline in its `datasets` when the model document is flat, and as a new dataset document referenced from its `datasets` when the model document is split; the datasource model is always split. No text SLayer writes SHALL hold the key `dataset_refs`.

The SQLite store SHALL hold the same documents, as their text exactly as written, in a `documents` table keyed by datasource and the file name the YAML store would use. Datasource configs, the datasource priority, memories and embeddings are not part of this layout and SHALL keep their 2.0 storage.

#### Scenario: A standalone dataset is a dataset document
- **WHEN** `create_dataset` saves dataset `orders` of datasource `shop` without a `semantic_model`
- **THEN** `semantic_models/shop/orders.dataset.yaml` holds `version` and the dataset `orders` as an Ossie dataset, and the model document `shop` holds the entry `{name: orders, iri: orders.dataset.yaml}` in `datasets` and no `dataset_refs` key

#### Scenario: SQLite holds the same texts
- **WHEN** the same save runs against a SQLite store
- **THEN** the `documents` table holds the text of `orders.dataset.yaml` and of the model document `shop`, under those file names for datasource `shop`

### Requirement: A dataset moves between models by its reference
Moving a dataset from one model of a datasource to another (`create_semantic_model` with `datasets` and `edit_semantic_model` with `add_datasets`, each taking a dataset from any model of the datasource, the datasource model included) SHALL move its reference entry from the one model's `datasets` to the end of the other's, with the relationships it takes part in, and SHALL leave the text of its dataset document unchanged. A dataset declared inline in a model document SHALL stay inline when the model is edited.

#### Scenario: A move keeps the dataset file
- **WHEN** `create_semantic_model(name="sales", data_source="shop", datasets=["orders"])` moves `orders` out of the datasource model `shop`
- **THEN** the text of `orders.dataset.yaml` is unchanged, `sales` references it from `datasets`, `shop` no longer does, and `orders` answers queries as before

#### Scenario: A move back into the datasource model
- **WHEN** `edit_semantic_model(name="shop", data_source="shop", add_datasets=["orders"])` runs while `orders` belongs to `sales`
- **THEN** `orders` belongs to the datasource model `shop`, as the last entry of its `datasets`, and the text of its dataset document is unchanged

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

### Requirement: Every stored model is Ossie-valid
For every model a store holds, its resolved document SHALL pass the vendored `ossie-schema.json` and upstream `validation/validate.py`, and each of its dataset documents' `dataset` SHALL pass the vendored schema's `Dataset` definition. Every model document SLayer writes SHALL pass Ossie's split-model schema (`ossie-split-model-schema.json`), and every dataset document SLayer writes SHALL pass Ossie's dataset-document schema (`ossie-dataset-schema.json`), both as vendored from apache/ossie PR 827.

#### Scenario: A store passes upstream's validator
- **WHEN** a store holding a datasource model, a split named model and a flat named model is resolved model by model
- **THEN** upstream's validator reports no error for any resolved document

#### Scenario: Stored documents pass the multi-file schemas
- **WHEN** the same store's documents are read as written
- **THEN** every model document passes the split-model schema and every dataset document passes the dataset-document schema

## ADDED Requirements

### Requirement: A dataset keeps its position in a model's datasets
Resolving a model document SHALL replace each reference with the dataset its document holds, in that entry's place, so the resolved document's `datasets` are in the stored order. A save SHALL keep every entry of `datasets` at its position: a dataset that stays in a model keeps its place relative to the others, whether it is inline or referenced; a dataset added or moved into a model SHALL be appended; a dataset that leaves a model SHALL leave the order of the others unchanged; a replacement of the whole document SHALL take the order of the submitted `datasets`.

#### Scenario: Interleaved datasets round-trip
- **WHEN** a model document's `datasets` are the inline dataset `a`, a reference to `b`, the inline dataset `c` and a reference to `d`, and the description of `c` is edited
- **THEN** the model reads its datasets as `a`, `b`, `c`, `d`, and the stored `datasets` hold the same four entries in the same order, `a` and `c` inline, `b` and `d` as references

#### Scenario: A dataset leaving keeps the others in place
- **WHEN** dataset `b` of that model moves to another model and is then moved back
- **THEN** after the move out the model's `datasets` are `a`, `c`, `d`, and after the move back they are `a`, `c`, `d`, `b`

### Requirement: A model document stored with dataset_refs still reads
A stored model document holding the key `dataset_refs`, the shape written before references became `datasets` entries, SHALL load: each `dataset_refs` entry SHALL be read as a reference placed after the entries of `datasets`, in its listed order, under the rules of "A model that does not resolve is isolated". The load SHALL emit no upgrade warning and SHALL NOT write. Every save that writes that model document through SLayer's own writer (a dataset save, a model edit, a move, an upgrade that writes it) SHALL write it in the current shape, each former `dataset_refs` entry an entry of `datasets` at the position it was read at. `slayer storage upgrade` SHALL NOT rewrite a model document for this reason alone. A pending journal holding such a document SHALL read and complete the same way.

#### Scenario: An old-shape document loads
- **WHEN** `semantic_models/shop/` holds a model document `sales` with the inline dataset `stores` in `datasets` and `dataset_refs` naming `orders.dataset.yaml` and `customers.dataset.yaml`
- **THEN** `sales` lists the datasets `stores`, `orders`, `customers` in that order, loading emits no upgrade warning, and no file changes

#### Scenario: The next save rewrites it
- **WHEN** the description of dataset `orders` of that model is then edited
- **THEN** the model document `sales` holds no `dataset_refs` key, its `datasets` are the inline `stores` followed by references to `orders.dataset.yaml` and `customers.dataset.yaml`, and it passes the split-model schema
