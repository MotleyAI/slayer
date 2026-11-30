## ADDED Requirements

### Requirement: Reads see every outside change to the stored documents
Every read of a datasource's stored documents SHALL reflect them as they are stored at the time of the read: a
document file or row edited, added or deleted outside SLayer SHALL be seen by the next load, on YAML and on SQLite
storage, without restarting the process. A storage SHALL read again only the documents that changed since it last
read them, or whose change since then it cannot rule out.

#### Scenario: A dataset document edited outside SLayer
- **WHEN** a dataset document of a datasource is loaded, then its file is edited outside SLayer to add a field
- **THEN** the next `get_dataset` returns the dataset with the new field

#### Scenario: An edit within the timestamp granularity
- **WHEN** a YAML dataset document is rewritten outside SLayer with text of the same size, keeping its modification
  time, right after SLayer read it
- **THEN** the next load returns the rewritten content

#### Scenario: A dataset document added and one deleted outside SLayer
- **WHEN** a dataset document is added to a datasource's documents with a reference to it in the datasource model,
  and another dataset's document and reference are deleted, outside SLayer
- **THEN** the next load lists the added dataset and no longer lists the deleted one

#### Scenario: A SQLite row changed by another client
- **WHEN** a stored document row of a SQLite store is updated, inserted or deleted through a raw SQL connection
- **THEN** the next load through the SLayer storage sees the change

#### Scenario: Another storage instance writes
- **WHEN** a second storage instance over the same store saves a dataset of a datasource, and the first instance
  then saves another dataset of that datasource
- **THEN** the stored documents hold both datasets

### Requirement: Saving many datasets equals saving them in turn
`save_datasets` SHALL leave the same stored texts, emit the same warnings in the same order, and report the same
failures as calling `save_dataset` for each dataset in order, each dataset that fails being reported and the others
saved. With `stop_at_first_failure`, the datasets after the first failure SHALL be neither saved nor validated, as
when a loop of `save_dataset` calls stops at the first exception. Ingestion and the dbt and Cube imports SHALL save
through it, each keeping its failure reporting.

#### Scenario: A failure in the middle of a batch
- **WHEN** a batch of three datasets is saved and the second fails validation
- **THEN** the first and third are stored as `save_dataset` would store them and the second is reported with the
  error `save_dataset` raises

#### Scenario: A dataset relating to a failed one
- **WHEN** a batch saves `orders`, which fails validation, and then `items`, whose relationship targets `orders`
- **THEN** `items` is stored as `save_dataset` stores it once `orders` has failed: with a relationship to a dataset
  the datasource does not hold

#### Scenario: Stopping at the first failure
- **WHEN** a dbt import saves five datasets and the third fails
- **THEN** the first two are stored, the last two are not, and the import raises the third's error

#### Scenario: Ingestion of many tables
- **WHEN** a datasource of twenty tables is ingested
- **THEN** the stored documents equal those of saving each ingested dataset in turn
