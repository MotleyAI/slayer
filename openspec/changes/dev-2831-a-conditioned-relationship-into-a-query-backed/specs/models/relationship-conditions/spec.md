## ADDED Requirements

### Requirement: A condition reads a query-backed target as its backing query defines it

A condition whose target is a query-backed dataset SHALL read the target's fields as the dataset's backing query
defines them: its output columns, and the fields the dataset declares over them. The stored dataset need not list its
output columns, and where its stored columns differ from those its backing query defines, the backing query's SHALL
be read. A reference crossing such a relationship SHALL return the rows the same relationship returns into a
table-backed dataset holding the same rows, in every position `Conditioned hops work wherever hops work` names, for a
plain condition, an interval condition and a condition using `as_of()`, on every engine. A relationship a query
declares for itself SHALL read a query-backed target the same way.

#### Scenario: A plain condition into a query-backed dataset

- **WHEN** `acc_qb` is backed by `{population: accounts, dimensions: [accounts.id, accounts.is_active]}` and stored
  with no fields, `orders` declares `active_account` to `acc_qb` on `account_id = id` with condition
  `active_account.is_active = true`, and a query measures `sum(orders.amount)` with the filter
  `orders.active_account.id is not null`
- **THEN** it returns 410, as the same relationship into `accounts` does

#### Scenario: Every reader across the hop

- **WHEN** the same relationship is read by a query filter, by a dimension, by a filter of the dataset `orders`, and
  by a metric whose source crosses it
- **THEN** each returns the rows the same read returns when the relationship targets `accounts`

#### Scenario: An interval condition into a query-backed dataset

- **WHEN** `tier_qb` is backed by a query over `tier_history` showing `customer_id`, `tier`, `valid_from` and
  `valid_to`, with or without a range key, `orders` declares `tier_at_sale` to `tier_qb` with the interval condition
  on `order_date`, and a query measures `sum(orders.amount)` with the filter `orders.tier_at_sale.tier = 'gold'`
- **THEN** it returns 500, as the same relationship into `tier_history` does

#### Scenario: The target stored with its output columns

- **WHEN** `acc_qb` and `tier_qb` are saved through the engine, which stores their output columns, and the same
  queries run
- **THEN** they return the same rows

#### Scenario: Stored columns that lag the backing query

- **WHEN** `acc_qb` is stored listing only `id`, its backing query shows `id` and `is_active`, and a query reads
  across `active_account`
- **THEN** the condition binds `is_active` and the query returns the table-backed rows

#### Scenario: A condition with a dialect entry

- **WHEN** the condition of `active_account`, or of `tier_at_sale`, carries an entry for the datasource's dialect and
  the target is query-backed
- **THEN** the entry runs as written, and the query returns the rows it returns into the table-backed target

#### Scenario: A relationship the query declares

- **WHEN** a query extends `orders` with a conditioned relationship to `acc_qb` and reads a field across it
- **THEN** it returns the rows the same extension returns into `accounts`

### Requirement: A condition into a query-backed target is checked when its dataset is saved

Saving a dataset SHALL check the target-side names of a condition whose target is a stored query-backed dataset,
and the own-side names of a condition a query-backed dataset declares, against the columns that dataset's backing query defines and the fields it declares, whether or not the stored
dataset lists its output columns. A condition reading a name that is none of them SHALL be refused with the typed
error naming the relationship and the field. A check that needs a field's type SHALL run where the type is known;
query time SHALL keep every check as a fail-closed backstop. The save SHALL NOT run the backing query.

#### Scenario: A valid condition into a target stored with no fields

- **WHEN** `acc_qb` is stored with no fields and `orders` is saved declaring `active_account` to it with condition
  `active_account.is_active = true`
- **THEN** the save succeeds, and queries reading across the relationship return the table-backed rows

#### Scenario: A query-backed dataset's condition reading its own columns

- **WHEN** `acc_qb` is saved straight into storage with no fields, declaring `acct` to `accounts` on `id = id` with
  condition `acc_qb.is_active = true`
- **THEN** the save succeeds, and a query reading `acc_qb.acct.id` returns the rows it returns when `acc_qb` is saved
  through the engine

#### Scenario: An unknown field of a query-backed target

- **WHEN** the condition reads `active_account.nope`, and `acc_qb`'s backing query shows no `nope`
- **THEN** the save is refused with a typed error naming the relationship and `active_account.nope`, whether `acc_qb`
  is stored with its output columns or without

#### Scenario: A condition that cannot hold is refused when read

- **WHEN** a dataset stored without this check declares a condition reading a field its query-backed target does not
  have, and a query reads across the relationship
- **THEN** the query is refused with the typed error naming the relationship and the field, and a query that does not
  cross the relationship runs
