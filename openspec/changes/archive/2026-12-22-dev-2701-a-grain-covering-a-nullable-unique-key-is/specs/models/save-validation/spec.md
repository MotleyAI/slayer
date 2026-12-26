## ADDED Requirements

### Requirement: Enforced non-null fields name unique-key members of a table-backed dataset
A dataset's `enforced_not_null` SHALL list the fields whose source columns the database enforces as `NOT NULL`, each named once. Saving a dataset SHALL refuse an entry that is not a member of one of its unique keys, one naming a field that is not a base column or that has a `filter`, and any entry on a dataset backed by `sql` or a backing query. A save that changes a dataset's `source`, backing query or datasource SHALL drop its `enforced_not_null`; one that makes an entry's field read another column or a computed expression, or gives it a `filter`, SHALL drop that entry.

#### Scenario: An entry naming no unique-key member is refused
- **WHEN** a dataset with primary key `[id]` and `unique_keys: [[email]]` is saved with `enforced_not_null: [city]`
- **THEN** the save fails with a typed error naming the entry `city`

#### Scenario: A unique-key member may be recorded
- **WHEN** a table-backed dataset with `unique_keys: [[first_name, last_name]]` is saved with `enforced_not_null: [first_name, last_name]`
- **THEN** the save succeeds and a grain covering `[first_name, last_name]` determines the dataset

#### Scenario: A query-backed dataset cannot record enforced non-null fields
- **WHEN** a dataset whose `source` is a query is saved with an `enforced_not_null` entry
- **THEN** the save fails

#### Scenario: Repointing drops the record
- **WHEN** a dataset recording `email` in `enforced_not_null` is saved with a `source` naming another table
- **THEN** the stored dataset has no `enforced_not_null`

#### Scenario: Re-pointing a recorded field drops its entry
- **WHEN** a dataset recording `email` in `enforced_not_null` is saved with field `email` reading another column, or the expression `lower(contact)`
- **THEN** the stored dataset no longer lists `email` in `enforced_not_null`

#### Scenario: A filtered field holds no enforced non-null record
- **WHEN** a dataset recording `email` in `enforced_not_null` is saved with field `email` given `filter: "enabled = true"`
- **THEN** the stored dataset no longer lists `email` in `enforced_not_null`, and saving `enforced_not_null: [email]` while `email` keeps that filter fails
