## ADDED Requirements

### Requirement: A query-backed dataset is read with its range keys

A query-backed dataset SHALL be read with the range keys it declares, as declared: an entry states the same about its
rows as an entry of a table-backed dataset does, and is not proven. Its `key`, `start` and `end` SHALL name columns
the dataset's backing query defines or fields the dataset declares. A hop into a query-backed dataset SHALL be an
interval hop under the rule for any dataset (`An interval hop is provably to-one`): provably to-one, and trusted when
the range key is an as-of key or the relationship is marked `trusted`.

Saving a query-backed dataset SHALL refuse a range key naming a column that is neither, whether or not the stored
dataset lists its output columns. A query reading a query-backed dataset stored with such a range key SHALL be
refused with the same typed error.

#### Scenario: An interval hop into a query-backed dataset is to-one

- **WHEN** `tier_qb` is backed by a query over `tier_history` showing `customer_id`, `tier`, `valid_from` and
  `valid_to`, declares `range_keys: [{key: [customer_id], start: valid_from, end: valid_to}]`, `orders.tier_at_sale`
  joins it on `customer_id` with the interval condition on `order_date`, and a query groups `sum(orders.amount)` by
  `orders.tier_at_sale.tier`
- **THEN** each order is counted once, under the version valid at its order date, with the values the same hop into
  `tier_history` returns, and the hop is judged to-one

#### Scenario: A range key naming a column the backing query lacks

- **WHEN** a query-backed dataset over `tier_history` is saved with `range_keys: [{key: [nope], start: valid_from,
  end: valid_to}]`, through the engine or straight into storage
- **THEN** the save is refused with a typed error naming the range key and `nope`

#### Scenario: A stored range key naming a missing column is refused when read

- **WHEN** a query-backed dataset is stored with a range key naming a column its backing query does not define, and a
  query reads the dataset
- **THEN** the query is refused with the typed error naming the range key and the column

#### Scenario: A range key over a declared field

- **WHEN** a query-backed dataset declares `valid_to` as a field over its output columns and a range key ending at
  `valid_to`
- **THEN** the range key is kept, and reads the declared field
