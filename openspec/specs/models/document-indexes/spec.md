# models/document-indexes Specification

## Purpose
A dataset whose rows are documents declares which of its fields hold each document's content, title, link and id, so that a later search can return the documents themselves.

## Requirements

### Requirement: A dataset can declare a document index
A dataset SHALL carry at most one document index, naming the dataset's fields that hold each document's `content`, `title` and `url`, and optionally its `id`. The declaration SHALL be stored with the dataset's other SLayer-only content in its document and SHALL round-trip through every storage backend unchanged. A dataset without a document index SHALL store nothing for it, so that every stored document without one keeps its text byte for byte.

#### Scenario: The declaration round-trips
- **WHEN** dataset `playbooks` is saved with a document index naming `page_text` as content, `page_title` as title, `page_url` as url and `page_id` as id, on YAML and on SQLite storage, and is loaded again
- **THEN** the loaded dataset carries the same document index, and every other line of its document is unchanged

#### Scenario: No index, no change
- **WHEN** each document of the format-freeze corpus is loaded and saved again
- **THEN** its stored text is unchanged

### Requirement: A document index is checked when its dataset is saved
Every save of a dataset carrying a document index SHALL be refused, with a typed error naming the dataset and the offending field, when the index names a field the dataset does not define. When the index names no `id`, the dataset's primary key SHALL be the id if it is a single field, and the save SHALL be refused when the primary key is empty or has several fields. A change that removes or renames a field the index names SHALL be refused in the same way. The check SHALL apply to every path that saves a dataset.

#### Scenario: A missing field is refused
- **WHEN** dataset `playbooks` is saved with a document index whose content field is `body`, and `playbooks` defines no field `body`
- **THEN** the save fails with a typed error naming `playbooks` and `body`, and the store is unchanged

#### Scenario: The id defaults to a single-field primary key
- **WHEN** dataset `playbooks` with primary key `[page_id]` is saved with a document index naming no id
- **THEN** the save succeeds and the index's id is `page_id`

#### Scenario: No usable primary key
- **WHEN** a dataset with primary key `[region, page_id]` is saved with a document index naming no id, and again with an empty primary key
- **THEN** each save fails with a typed error naming the dataset and saying the index needs an `id`

#### Scenario: Removing an indexed field is refused
- **WHEN** an edit removes field `page_url` from `playbooks`, whose document index names it as url
- **THEN** the edit fails with a typed error naming `playbooks` and `page_url`, and the dataset is unchanged

### Requirement: No surface exposes a document index yet
No tool, endpoint, command or client method SHALL accept a document index, and none of `inspect`, `datasets_summary` and `search` SHALL show one or read any dataset row for one.

#### Scenario: An indexed dataset looks unchanged to agents
- **WHEN** dataset `playbooks` carries a document index and is inspected in full, summarised and searched, through MCP and REST
- **THEN** no response mentions the document index, and every response and every query run is the same as for `playbooks` without a document index
