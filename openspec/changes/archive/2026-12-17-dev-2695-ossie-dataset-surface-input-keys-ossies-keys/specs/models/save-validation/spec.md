## MODIFIED Requirements

### Requirement: Enforced keys name declared keys of a table-backed dataset
Saving a dataset SHALL refuse an `enforced_keys` entry that is not one of its declared key
sets (its primary key, or one of its unique keys, of one field or several), one naming a field that is not a base column,
and any `enforced_keys` on a dataset backed by `sql` or a backing query. A save that changes
a dataset's `source`, backing query or datasource SHALL drop its `enforced_keys`;
one that makes a field an enforced key names no longer a base column, or a different one,
SHALL drop that key.

#### Scenario: An undeclared enforced key is refused
- **WHEN** a dataset with primary key `id` is saved with `enforced_keys: [[email]]` and `email`
  is not unique
- **THEN** the save fails naming the entry

#### Scenario: A composite unique key may be enforced
- **WHEN** a table-backed dataset with `unique_keys: [[first_name, last_name]]` is saved with `enforced_keys: [[first_name, last_name]]`
- **THEN** the save succeeds and a relationship onto both fields is trusted

#### Scenario: A query-backed dataset cannot carry enforced keys
- **WHEN** a dataset whose `source` is a query is saved with an enforced key
- **THEN** the save fails

#### Scenario: Repointing drops enforced keys
- **WHEN** a dataset recording `[customer_id]` as enforced is saved with a `source` naming
  another table
- **THEN** the stored dataset has no enforced keys

#### Scenario: An enforced key on a computed field is refused
- **WHEN** a dataset is saved with `enforced_keys: [[customer_id]]` and field `customer_id`
  has the expression `lower(email)`
- **THEN** the save fails naming the entry

#### Scenario: Re-pointing a key field drops its enforced key
- **WHEN** a dataset recording `[customer_id]` as enforced is saved with field `customer_id`
  reading another column, or a computed expression
- **THEN** the stored dataset no longer records `[customer_id]` as enforced

## ADDED Requirements

### Requirement: A query-backed dataset's keys come from its backing query
Saving a dataset backed by a backing query SHALL refuse a `primary_key` or `unique_keys` entry that is not one of
the keys its backing query determines, naming the entry. The stored dataset SHALL carry the keys its backing query
determines.

#### Scenario: A key the backing query does not determine is refused
- **WHEN** a dataset backed by a query grouped by `status` is saved with `primary_key: [amount_sum]`
- **THEN** the save fails naming `[amount_sum]`

#### Scenario: A key the backing query determines is kept
- **WHEN** a dataset backed by a query grouped by `status` is saved with `primary_key: [status]`, or is loaded and
  saved again
- **THEN** the save succeeds and the stored dataset carries the keys its backing query determines
