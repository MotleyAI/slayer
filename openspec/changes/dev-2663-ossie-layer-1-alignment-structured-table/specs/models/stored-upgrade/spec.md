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
