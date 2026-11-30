## MODIFIED Requirements

### Requirement: Only Ossie's current document shape is accepted natively
A stored model document SHALL be an Ossie document of version `0.3.0.dev0`, either flat (`version`, `name`, a non-empty `datasets` of datasets) or a split model document as Ossie's multi-file models define it (`version`, `name`, a non-empty `datasets` whose entries are each a dataset or a reference holding exactly `name` and `iri`), and optionally `description`, `ai_context`, `relationships`, `metrics` and `nonportable_extensions`, with every nested entity in Ossie's shape; a stored dataset document SHALL hold exactly `version` and `dataset`. A key Ossie does not define, at any level, SHALL make the document unloadable with a typed error naming the document and the key; so SHALL an unknown `version`, the legacy `semantic_model` wrapper, and the legacy `custom_extensions` key. The one exception is the key `dataset_refs` of a model document already stored, which SHALL read as `models/stored-format` defines; a text handed to SLayer to store (a text save, a created or adopted document, an import) that holds `dataset_refs` SHALL be refused with a typed error naming the key and stating that each reference belongs in `datasets`. The error for an earlier shape SHALL name `slayer import-osi` as the upgrade path. A document whose text repeats a key within one mapping, or holds a scalar its YAML tag cannot construct (such as a malformed timestamp), SHALL be invalid with a typed reason naming the key or the value, whichever SLayer surface reads the text (storage, import, export); a YAML merge key (`<<`) SHALL keep YAML 1.1 precedence (earlier merge sources win, explicit keys beat merged ones) as upstream's loader does. An unloadable document SHALL follow `models/document-isolation`.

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

#### Scenario: A split model document loads
- **WHEN** `semantic_models/shop/` holds a model document `sales` whose `datasets` are references to `orders.dataset.yaml` and `customers.dataset.yaml`, both valid dataset documents
- **THEN** the datasource `shop` lists the datasets `orders` and `customers` of document `sales`

#### Scenario: A saved text with dataset_refs is refused
- **WHEN** `save_semantic_model_text` is given a text for model `sales` holding `dataset_refs: [{name: orders, iri: orders.dataset.yaml}]`
- **THEN** the save is refused with a typed error naming `dataset_refs` and `datasets`, and the stored documents are unchanged
