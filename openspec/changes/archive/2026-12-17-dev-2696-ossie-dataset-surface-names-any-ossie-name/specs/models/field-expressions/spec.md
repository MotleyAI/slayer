## MODIFIED Requirements

### Requirement: A physical reader is a bare source column without a filter

A field SHALL be a physical reader of a source column when the form it runs is that column's bare name, quoted or not, and it carries no `filter`. A quoted name SHALL be any name the database holds, including one with spaces, dots, a leading digit or a double quote written twice, and SHALL read the column spelled exactly so. Relationship keys, schema drift and live type refinement SHALL treat exactly the physical readers as base fields and SHALL compare each by the source column it reads. An expression over such columns, in a field's portable `sql`, a dialect entry, a `filter` or a dataset's `filters`, SHALL evaluate.

#### Scenario: A renamed reader is a base field
- **WHEN** field `customer_id` is `expression: cust_fk`
- **THEN** a relationship keyed on `customer_id` joins on the source column `cust_fk`, and drift checks `cust_fk` against the live table

#### Scenario: A filtered reader is not a base field
- **WHEN** field `paid_amount` is `expression: amount` with `filter: "status = 'paid'"`
- **THEN** a relationship keyed on `paid_amount` is refused with the join-key error

#### Scenario: A quoted non-regular column is a base field
- **WHEN** fields `total`, `first` and `xy` are `expression: '"Order Total"'`, `'"1st"'` and `'"x.y"'` over a table with those columns
- **THEN** each is a physical reader, a query summing `total` returns the column's sum on DuckDB and on SQLite, and drift checks each column by its exact name

#### Scenario: A relationship keyed on a quoted column
- **WHEN** field `Customer Id` of `orders` is `expression: '"Customer Id"'` and a relationship to `customers` is keyed on it
- **THEN** the dataset saves, and a query grouping orders by `customers.region` joins on the source column `Customer Id`

#### Scenario: An expression over quoted columns
- **WHEN** field `gross` is `expression: '"Order Total" * (1 + "tax.rate")'` with `filter: '"1st" > 0'`
- **THEN** a query summing `gross` returns the hand-computed value on DuckDB and on SQLite

#### Scenario: A dialect entry reading a quoted column
- **WHEN** field `total` is `{nonportable_dialects: [{dialect: DUCKDB, expression: '"Order Total"'}]}`
- **THEN** on DuckDB it is a physical reader of `Order Total`

## ADDED Requirements

### Requirement: A field that cannot be resolved fails only its readers
A stored field whose definition cannot be resolved for the datasource SHALL fail every query that reads it, with a typed error naming the field and the reason, and SHALL NOT fail any other query: one on its own dataset that does not read it, or one on a dataset related to it in either direction. A save that adds or changes such a definition SHALL keep being refused (`models/save-validation`).

#### Scenario: A sibling field still queries
- **WHEN** a stored dataset `orders` has a field `bad` whose definition cannot be resolved, beside a field `amount`
- **THEN** a query of `sum(orders.amount)` succeeds, and a query reading `orders.bad` fails with the typed error naming `bad`

#### Scenario: A related dataset still queries
- **WHEN** that `orders` has a relationship to `customers`
- **THEN** a query selecting `customers.region` alone succeeds, and so does a query grouping `sum(orders.amount)` by `customers.region`
