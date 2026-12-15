## ADDED Requirements

### Requirement: Labels a datasource stored before this release keep displaying
A datasource whose config was stored before this release (config `version` below 5) SHALL have each field of its stored documents that carries a `label` and no `display_name` read with that `label` copied into `display_name`, the `label` kept; a load SHALL NOT write it. `slayer storage upgrade`, and the first write to the datasource's documents after this release (an import included), SHALL persist the copy for every document of the datasource and set its config `version` to 5, in one write under `models/stored-format` › Writes to a datasource's documents are serialised and recoverable. The copy SHALL run once per datasource: a datasource whose config is at version 5 SHALL read every `label` as Ossie's categorization only (`models/semantic-model-documents` › Datasets decompose into native datasets exposing exactly their declared fields). A 1.x or 2.0 standalone dataset upgraded into the stored format SHALL store its label as `display_name` only.

#### Scenario: A 2.3 document keeps its display labels
- **WHEN** a store written by 2.3 holds datasource `shop`, whose document `sales` declares field `amount` with `label: Sales Amount` and no `display_name`, and it is opened
- **THEN** `amount` displays as `Sales Amount`, and the stored text of `sales` is unchanged

#### Scenario: Persisting the copy
- **WHEN** `slayer storage upgrade` runs on that store, and the store is opened again
- **THEN** field `amount` carries both `label: Sales Amount` and `display_name: Sales Amount`, the config of `shop` is at version 5, no upgrade warning is emitted, and a second `slayer storage upgrade` changes nothing

#### Scenario: A document imported later is not copied
- **WHEN** after the upgrade a document whose field `qty` carries only `label: Inventory` is imported into `shop`
- **THEN** `qty` has no display label, and its stored text is unchanged

#### Scenario: The first write after the release persists the copy
- **WHEN** a document is imported into the not yet upgraded datasource `shop`
- **THEN** `sales` is stored with `amount`'s `display_name` copied, the imported document is stored as written, and the config of `shop` is at version 5

#### Scenario: A released standalone dataset
- **WHEN** a 2.0 standalone dataset with column label `Order Total` is upgraded into the stored format
- **THEN** its stored field carries `display_name: Order Total` and no `label`

## MODIFIED Requirements

### Requirement: Standalone datasets stored by 2.0 upgrade into the stored format
A load SHALL read each 2.0 standalone dataset (YAML `models/<data_source>/<name>.yaml`, SQLite `models` rows) through the existing upgrade, and present it as a dataset of its datasource model (`models/stored-format`), with the upgrade warning of "A load warns when a document needs upgrading" and without writing. `slayer storage upgrade` SHALL, per datasource, write each such dataset as a dataset document and write the datasource model listing them, then delete the legacy files or rows. A 2.0 document already named like its datasource SHALL become the datasource model and gain, at the end of its `datasets`, one entry per dataset it adopts, inline when the document is flat and a reference when it is split; its existing entries SHALL keep their positions. On the way, a dataset's `meta` entries `osi_ai_context`, `osi_nonportable_extensions`, `osi_is_time` and `osi_unique_keys` SHALL become its core `ai_context`, `nonportable_extensions`, `dimension.is_time` and `unique_keys`, and its `sql_table` SHALL become a `source` spelled per `models/table-names`. The upgrade of a datasource SHALL run under the datasource's write serialisation and SHALL compare every participating legacy file or row and model document with what it read; on any difference it SHALL leave the datasource's legacy form intact and report a conflict. An interrupted upgrade SHALL converge when run again. A dataset the upgrade refuses SHALL stay in its legacy form while the other datasets of its datasource are upgraded. A save of a legacy standalone dataset SHALL store it in the final form and remove its legacy file or row. A store holding both forms SHALL read correctly. Backends that do not implement the semantic-model hooks, and the public entry point of "Documents SLayer does not own upgrade without a store", SHALL keep the 2.0 dataset form.

#### Scenario: A 2.0 store upgrades
- **WHEN** `slayer storage upgrade` runs on a 2.0 YAML store whose datasource `shop` holds standalone datasets `orders` (`sql_table: public.Orders` on Postgres, a composite primary key, `meta.osi_ai_context`) and `customers`, with a many-to-one relationship between them
- **THEN** `semantic_models/shop/` holds `orders.dataset.yaml`, `customers.dataset.yaml` and the model document `shop` listing both, with the relationship in its `relationships`; `orders` has `source: public."Orders"`, a dataset-level `primary_key` and its `ai_context` in core; `models/shop/` is gone; and every query returns what it returned before

#### Scenario: A relationship with no cardinality upgrades into its dataset's SLAYER entry
- **WHEN** the same 2.0 store's relationship from `orders` to `customers` declares no cardinality
- **THEN** after the upgrade it is held in the `SLAYER` entry of `orders.dataset.yaml`, the model `shop` has no `relationships`, and it loads on `orders` with no cardinality

#### Scenario: Loading before the upgrade writes nothing
- **WHEN** the same 2.0 store is loaded before the upgrade
- **THEN** `orders` and `customers` load as datasets of the datasource model `shop` with the upgrade warning, and no file changes

#### Scenario: A same-named document is adopted
- **WHEN** a 2.0 store holds the document `shop` in `semantic_models/shop/` and standalone dataset `returns` of datasource `shop`
- **THEN** the upgrade appends the dataset `returns` inline to `datasets` of the flat document `shop` and changes nothing else of its text

#### Scenario: A concurrent edit is not overwritten
- **WHEN** a legacy standalone dataset is changed after the upgrade read it and before the upgrade wrote its datasource
- **THEN** the datasource's legacy form is intact, the upgrade reports a conflict and exits 1, and a later run upgrades it
