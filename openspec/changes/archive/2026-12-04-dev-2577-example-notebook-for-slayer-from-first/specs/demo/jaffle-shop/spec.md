## ADDED Requirements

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
