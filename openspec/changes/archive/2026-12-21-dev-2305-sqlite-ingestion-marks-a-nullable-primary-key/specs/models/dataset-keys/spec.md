## MODIFIED Requirements

### Requirement: Ingestion declares every reflected key
Ingestion and re-ingestion SHALL declare a table's reflected primary key as the dataset's `primary_key` and each reflected unconditional unique key set, of one column or several, as an entry of its `unique_keys`, and SHALL record each as an enforced key as `models/fk-ingestion` › Ingestion records enforced keys specifies. On SQLite, a table's primary key SHALL be reflected as its primary key only when SQLite keeps every member non-NULL: each member is declared `NOT NULL` (as every primary-key column of a `WITHOUT ROWID` or `STRICT` table is), or the key is the table's rowid alias; any other declared primary key SHALL be reflected as a unique key set of its columns in declared order, so the dataset has no `primary_key` and declares that set in its `unique_keys`. A foreign key that names no parent columns SHALL refer to the parent's declared primary key either way. Re-ingestion SHALL add a missing key and never remove one. Schema drift SHALL treat a composite unique key's enforcement record as it treats any other (`models/schema-drift` › Drift clears a vanished enforced key).

#### Scenario: A composite unique constraint is declared
- **WHEN** a DuckDB table with `PRIMARY KEY (id)` and `UNIQUE (first_name, last_name)` is ingested
- **THEN** the dataset has `unique_keys: [[first_name, last_name]]`, records it as an enforced key, and a relationship onto both fields is trusted

#### Scenario: Re-ingestion adds the key to a stored dataset
- **WHEN** a dataset ingested before this release from that table is re-ingested
- **THEN** it gains `unique_keys: [[first_name, last_name]]` and its other keys are unchanged

#### Scenario: A dropped composite constraint clears its enforcement
- **WHEN** the `UNIQUE (first_name, last_name)` constraint is dropped and drift is applied
- **THEN** the enforced key is removed and the declared unique key stays

#### Scenario: An associated aggregate over a nullable SQLite primary key counts every row
- **WHEN** SQLite tables `sales (source_ref TEXT PRIMARY KEY, tag_id INTEGER, amount INTEGER)` holding `('a', 1, 10), (NULL, 1, 30), (NULL, 1, 40), ('d', 2, 90)` and `tags (tag_id INTEGER, label TEXT)` holding `(1, 'shared'), (1, 'shared'), (2, 'other')` are ingested, a relationship `sales → tags` on `tag_id` is added, and `sum(amount)` and `count(*)` of `sales` are queried by `tags.label` under the default association
- **THEN** `shared` has total 80 and count 3, and `other` has total 90 and count 1

#### Scenario: A SQLite primary key SQLite keeps non-NULL is declared the primary key
- **WHEN** SQLite tables keyed by `INTEGER PRIMARY KEY`, by `PRIMARY KEY (id)` on an `INTEGER` column, by `TEXT NOT NULL PRIMARY KEY`, by `TEXT PRIMARY KEY` in a `WITHOUT ROWID` table, by `TEXT PRIMARY KEY` in a `STRICT` table, and by `PRIMARY KEY (a, b)` over two `NOT NULL` columns are ingested
- **THEN** each dataset declares that key as its `primary_key` and records it as an enforced key

#### Scenario: A SQLite primary key that admits NULLs is declared a unique key
- **WHEN** SQLite tables keyed by `TEXT PRIMARY KEY`, by `INT PRIMARY KEY`, by `INTEGER PRIMARY KEY DESC`, and by `PRIMARY KEY (b, a)` over `a INTEGER NOT NULL` and a nullable `b TEXT` are ingested
- **THEN** each dataset has no `primary_key`, declares the key's columns in declared order (`[b, a]` for the composite) as an entry of its `unique_keys`, records that entry as an enforced key, and a relationship onto it is trusted

#### Scenario: A foreign key naming no parent columns refers to a demoted primary key
- **WHEN** a SQLite table `child (id INTEGER PRIMARY KEY, parent_code TEXT REFERENCES parent)` is ingested beside `parent (code TEXT PRIMARY KEY, label TEXT)`
- **THEN** `child` has a relationship onto `parent` joining `parent_code` to `code`, and it is trusted

#### Scenario: A dataset stored with a nullable SQLite primary key keeps it
- **WHEN** a dataset stored with `primary_key: [source_ref]` and `[source_ref]` recorded as enforced, read from a SQLite table keyed by `source_ref TEXT PRIMARY KEY`, is re-ingested and drift is applied
- **THEN** it keeps `primary_key: [source_ref]` and its enforced key, gains no `unique_keys` entry, and drift reports nothing for its keys
