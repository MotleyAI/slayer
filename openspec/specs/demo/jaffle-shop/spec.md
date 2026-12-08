# demo/jaffle-shop Specification

## Purpose
Defines the bundled Jaffle Shop demo's guarantees: exact monetary values, a database that matches the
bundled schema, and a setup that heals stored demo models without discarding user edits.

## Requirements

### Requirement: Demo money is exact
The demo's monetary columns (`products.price`, `orders.subtotal`, `orders.tax_paid`,
`orders.order_total`, `supplies.cost`) SHALL be stored as exact decimals with two fractional digits,
converted exactly from the generator's integer cents, and the demo models SHALL declare that physical
type, so aggregates over them return exact decimal values with no floating-point noise.

#### Scenario: Revenue sums are exact
- **WHEN** `sum(order_total)` is queried by store and month on the demo
- **THEN** every value equals the exact sum of the stored two-digit decimals, with no float noise

#### Scenario: A user-set physical type survives setup
- **WHEN** a user has set a different non-empty physical type on a demo money column and the demo is
  set up again
- **THEN** the user's physical type is kept

### Requirement: A stale demo database is rebuilt
Demo setup SHALL regenerate the demo database when its tables or columns, or their types, differ from
the bundled schema, when it carries no generator stamp, or when its stamp names a different jafgen version,
Faker version or seed recipe than the current setup would use, and SHALL NOT regenerate an up-to-date one.
The stamp SHALL also record the number of years the database was built with; setup SHALL regenerate on a
different number of years only when the years were given explicitly, and SHALL reuse an otherwise
up-to-date database of any years when they were not. The stamp SHALL be invisible to ingestion: it SHALL
never become a dataset, whatever schemas are ingested. Regeneration SHALL never leave the demo without a
database file: the old file is replaced only by a complete new one. If another process holds the file,
setup SHALL fail with a one-line error naming the file.

#### Scenario: A demo built with floating-point money is rebuilt
- **WHEN** demo setup finds an existing demo database whose `orders.order_total` is a floating-point
  column
- **THEN** the database is regenerated with the bundled schema

#### Scenario: An up-to-date demo is reused
- **WHEN** demo setup runs twice in a row
- **THEN** the second run regenerates nothing

#### Scenario: A demo without a stamp is rebuilt
- **WHEN** demo setup finds a demo database with the bundled schema but no generator stamp
- **THEN** the database is regenerated and carries the current stamp

#### Scenario: A demo stamped by another generator version is rebuilt
- **WHEN** demo setup finds a demo database whose stamp names a different jafgen or Faker version or
  seed recipe
- **THEN** the database is regenerated

#### Scenario: Explicit years rebuild a demo of other years
- **WHEN** a 2-year demo database exists and `slayer datasources create demo --years 4` runs
- **THEN** the database is regenerated with 4 years of data

#### Scenario: Implicit years reuse a demo of any years
- **WHEN** a 4-year demo database exists and `slayer mcp --demo` or `slayer datasources create demo`
  without `--years` runs
- **THEN** the 4-year database is reused

#### Scenario: The stamp never becomes a dataset
- **WHEN** `slayer ingest --datasource jaffle_shop --all-schemas` runs on a stamped demo database
- **THEN** no dataset, skipped entry or hidden entry is reported for the stamp

### Requirement: Demo setup heals stored models without discarding edits
Every demo setup SHALL ingest the demo models through idempotent ingestion — creating missing models
and additively merging existing ones — and then apply the curated demo enrichment, so stored demo
models gain any joins, keys and curated metadata they lack while every user edit is kept.

#### Scenario: Join-less demo models regain their joins
- **WHEN** stored demo models have no joins (ingested by an affected release) and the demo is set up
  again
- **THEN** the models carry their FK joins and the README query
  `{"population": "orders", "metrics": ["sum(order_total)", "change_pct(sum(order_total))"], "dimensions": ["stores.name", "date_trunc('month', ordered_at)"]}`
  returns rows

#### Scenario: A user edit survives setup
- **WHEN** a user changed a demo column's description and the demo is set up again, with or without
  a rebuild
- **THEN** the changed description is kept

### Requirement: The demo carries an order status and a store region hierarchy
The demo SHALL give every order a non-null `orders.status` of `completed`, `refunded` or `cancelled`,
fixed by the order's id so the same order always gets the same status; refunded and cancelled orders
keep their amounts. The demo SHALL carry a `regions` table and give every store a non-null
`stores.region_id` referencing it, so `orders → stores → regions` is a two-hop join path. A generated
store with no region assignment SHALL fail demo setup with an error naming the store, leaving any
existing demo database in place.

#### Scenario: Orders carry a status
- **WHEN** the demo is built with the default two years of data
- **THEN** every order's status is one of `completed`, `refunded`, `cancelled`, and each of the three
  occurs

#### Scenario: An order's status is fixed by its id
- **WHEN** two demo databases are built from the same generated orders
- **THEN** each order has the same status in both

#### Scenario: Region is a two-hop dimension of orders
- **WHEN** `{"population": "orders", "metrics": ["count(*)"], "dimensions": ["stores.regions.name"]}`
  is queried on the demo
- **THEN** it returns one row per region that has orders, and the counts sum to the total order count

#### Scenario: An unassigned store fails setup
- **WHEN** the generated data contains a store with no region assignment and a demo database already
  exists
- **THEN** setup fails with an error naming that store, and the existing demo database is unchanged

### Requirement: The demo builds on every allowed sqlglot
Building the demo database SHALL succeed on every sqlglot version the package's dependency range allows, so `slayer datasources create demo`, `slayer mcp --demo` and `slayer serve --demo` work on a fresh install. Loading the generated data SHALL create and drop no view.

#### Scenario: Loading the demo creates no view
- **WHEN** the demo's generated data is loaded
- **THEN** the load succeeds and no statement it executes creates or drops a view

### Requirement: Demo data is deterministic
Demo generation SHALL be seeded so that two builds with the same jafgen and Faker versions, the same SLayer
seed recipe and the same number of years produce identical demo tables, apart from the shift that moves the
latest order date to today. Row counts and every value except customer names SHALL depend only on the
jafgen version, the seed recipe and the number of years. The demo SHALL never run an unseeded generator: when the bundled generator cannot be run
seeded, setup SHALL fail with an error naming jafgen. The row count that the CLI guide documents for the
demo SHALL be the count the CLI prints on a freshly built default demo.

#### Scenario: Two builds produce the same data
- **WHEN** the demo is built twice into empty storage with the default years
- **THEN** every demo table holds the same rows in both builds

#### Scenario: Generation does not depend on the working directory
- **WHEN** the demo generator runs twice from different working directories
- **THEN** every generated data file is byte-identical across the two runs

#### Scenario: The documented count matches
- **WHEN** `slayer query '{"population": "orders", "metrics": ["count(orders.*)"]}'` runs on a freshly built
  default demo
- **THEN** its output equals the expected-output block that `docs/getting-started/cli.md` shows for it

#### Scenario: An unseedable generator fails setup
- **WHEN** jafgen cannot be imported by the interpreter running slayer
- **THEN** demo setup fails with an error naming jafgen, and no demo data is generated

### Requirement: The demo carries a loyalty programme and promotions
The demo SHALL carry a `loyalty_accounts` table keyed by `customer_id`, which references `customers(id)`, with a
non-null `tier`, `joined_at` and `home_store_id` and a nullable `referrer_id` referencing `customers(id)`, holding an
account for about a third of the customers. `home_store_id` SHALL hold an existing store's id and SHALL carry no foreign
key. The demo SHALL carry a `promotions` table with a non-null `product_type` naming a product type, a `discount` stored
as a fraction, and `starts_at` / `ends_at` inside the span of the order dates, for every build's number of years.
No foreign key of either table SHALL be orphaned, and `verify()` SHALL report their row counts and orphan counts.

Demo setup SHALL leave these relationships stored:
- `loyalty_accounts` → `customers` on `customer_id`, named `customer`, one-to-one, as ingestion infers it;
- `loyalty_accounts` → `customers` on `referrer_id`, named `referrer`, many-to-one;
- `products` → `promotions` on `type = product_type`, declared many-to-many;
- no relationship for `home_store_id`.

Demo setup SHALL leave `customers` with a stored field `loyalty_tier` reading the account's tier through the `customer`
relationship, NULL for a customer without an account. Re-running setup SHALL keep the field, the many-to-many
relationship and user edits to either. No relationship SHALL add a second to-one route between two of the datasets
`customers`, `orders`, `items`, `products`, `regions`, `stores`, `supplies`, `tweets`.

#### Scenario: Both relationships to customers are stored with their names
- **WHEN** the demo is set up
- **THEN** `loyalty_accounts` has the relationships `customer` (one-to-one) and `referrer` (many-to-one) to
  `customers`, and no relationship on `home_store_id`

#### Scenario: Promotions relate to products many-to-many
- **WHEN** the demo is set up
- **THEN** `products` has a many-to-many relationship to `promotions` on `type = product_type`, and
  `{"metrics": ["sum(products.price * (1 - promotions.discount))"]}` is refused as reading across a to-many hop

#### Scenario: The loyalty tier is a field of customers
- **WHEN** `{"population": "customers", "metrics": ["count(customers.*)"], "dimensions": ["customers.loyalty_tier"]}`
  is queried on the demo
- **THEN** the counts sum to the number of customers, and the NULL row counts the customers without an account

#### Scenario: Setup again keeps the field and the many-to-many relationship
- **WHEN** the demo is set up a second time on the same storage
- **THEN** `customers.loyalty_tier` and the `products` → `promotions` relationship are still stored, once each

#### Scenario: No orphans in the new tables
- **WHEN** `verify()` runs on a freshly built demo
- **THEN** it reports row counts for `loyalty_accounts` and `promotions` and zero orphans for both `customer_id`,
  `referrer_id`, `home_store_id` and `product_type`

#### Scenario: An eight-table demo database is rebuilt
- **WHEN** setup finds a demo database built before these tables existed
- **THEN** it rebuilds the database, which then holds all ten tables

#### Scenario: Promotion dates follow the build's years
- **WHEN** the demo is built with one year and with three years
- **THEN** every promotion starts and ends between the first and the last order date of that build

#### Scenario: Bare documented references resolve as before
- **WHEN** `count(orders.*)` is queried by `regions.name`, by `stores.regions.name` and by `customers.name`, and
  `count(tweets.*)` by `customers.name`
- **THEN** each returns the rows it returned on the demo without these tables
