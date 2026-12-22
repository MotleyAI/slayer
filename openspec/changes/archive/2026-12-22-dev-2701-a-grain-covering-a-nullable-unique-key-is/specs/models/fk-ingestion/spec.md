## ADDED Requirements

### Requirement: Ingestion records enforced non-null key members
Column reflection SHALL report each live column's nullability as nullable, not nullable, or unknown, on every supported dialect: unknown exactly where the catalog read does not state it or fails. Ingestion and re-ingestion SHALL list in the dataset's `enforced_not_null` each member of its unique keys whose live column is reported not nullable, and no primary-key member. Re-ingestion SHALL add a missing entry and never remove one, and SHALL never set or clear a field's `not_null`. Importers (Ossie documents, Cube, dbt) SHALL NOT record `enforced_not_null` or set `not_null`.

Every scenario below SHALL be executed on DuckDB, SQLite and Postgres, and the first on each Tier-1 database.

#### Scenario: A NOT NULL unique column is recorded
- **WHEN** a table with `PRIMARY KEY (id)`, `email VARCHAR NOT NULL UNIQUE` and `phone VARCHAR UNIQUE` is ingested
- **THEN** the dataset has `unique_keys: [[email], [phone]]` and `enforced_not_null: [email]`, and lists neither `id` nor `phone`

#### Scenario: A composite key's NOT NULL members are recorded
- **WHEN** a table with `first_name VARCHAR NOT NULL`, `last_name VARCHAR` and `UNIQUE (first_name, last_name)` is ingested
- **THEN** `enforced_not_null` lists `first_name` only, and a grain covering `[first_name, last_name]` does not determine the dataset

#### Scenario: Re-ingestion fills the record
- **WHEN** a dataset ingested before this release from the first table, with no `enforced_not_null`, is re-ingested
- **THEN** it gains `enforced_not_null: [email]` and its other keys and fields are unchanged

#### Scenario: Unknown nullability records nothing
- **WHEN** column reflection cannot state a unique column's nullability
- **THEN** ingestion lists no entry for it, and re-ingestion keeps an entry recorded earlier

#### Scenario: An imported document records nothing
- **WHEN** an Ossie document, a Cube model and a dbt project, each with a unique key, are imported
- **THEN** no dataset lists `enforced_not_null` and no field declares `not_null`
