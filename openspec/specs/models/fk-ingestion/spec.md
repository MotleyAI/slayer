# models/fk-ingestion Specification

## Purpose
Defines how ingestion turns a datasource's live foreign-key constraints into model joins: every FK
relationship becomes exactly one addressable edge, whatever cycles or parallel pairs the FK graph holds.

## Requirements

### Requirement: FK cycles ingest verbatim
Ingestion SHALL emit one join per in-schema FK constraint between two distinct ingested objects,
whatever directed or undirected cycles the FK graph contains. A cycle MUST NOT suppress, drop or
re-key any join. Self-referencing and cross-schema FKs remain excluded.

#### Scenario: A 2-cycle keeps both FKs
- **WHEN** `transactions.coupon_usage_id → coupon_usages.id` and `coupon_usages.transaction_id →
  transactions.id` exist and the datasource is ingested
- **THEN** both joins are ingested, and every other FK join in the schema is ingested too

#### Scenario: A 3-cycle keeps every edge
- **WHEN** `employees → depts → offices → employees` FKs exist
- **THEN** all three joins are ingested and `employees.depts.offices.<field>` resolves

#### Scenario: Latest-child pointer keeps the main FK
- **WHEN** `orders.customer_id → customers.id` and `customers.last_order_id → orders.id` exist and a
  query rooted at `orders` selects `customer.name` (the edge name of the `customer_id` edge)
- **THEN** every order row carries the name of the customer its `customer_id` references

### Requirement: FK reflection failure loses only that table's joins
When reading one table's foreign keys fails, ingestion SHALL still ingest that table, with no joins
declared on it, and SHALL ingest every other table and join unaffected. Each failed key read (primary
key, foreign keys, unique constraints, unique indexes) SHALL be logged at WARNING level, naming the
table, the read that failed and the error. Each failed key read SHALL also be reported on the ingest
result, naming the table's location (schema, and catalog where the database has one), the read and the
error, once per location and read in one ingest; every ingest surface (MCP, CLI, REST) SHALL show it.
A failed key read SHALL NOT change the ingest's exit status or HTTP status, and a later ingest whose
read succeeds SHALL fill the missing key, unless a stored column with a key column's name reads
something else.

#### Scenario: One table's FK reflection fails
- **WHEN** reading the foreign keys of `orders` raises during ingestion
- **THEN** `orders` is ingested with its columns and no declared joins, and is not reported as skipped

#### Scenario: A failed key read is visible at the default log level
- **WHEN** reading the foreign keys of `orders` raises during ingestion
- **THEN** a WARNING log record names `orders`, the foreign-key read and the error message

#### Scenario: A failed key read is reported on every ingest surface
- **WHEN** reading the primary key of `customers` raises during an ingest run through MCP
  `create_datasource`, MCP `ingest_datasource`, the CLI and the REST API
- **THEN** each result names `customers` with its schema, the primary-key read and the error, the table
  is ingested without a primary key, and the CLI exit status and HTTP status are those of the same
  ingest without the failure

#### Scenario: Same-named tables in two schemas are reported apart
- **WHEN** a multi-schema ingest fails to read the primary key of `orders` in schema `a` but not in
  schema `b`
- **THEN** exactly one failure is reported, naming `orders` in schema `a`

#### Scenario: A re-ingest fills a lost key
- **WHEN** a table was ingested without its primary key because the read failed, and the datasource is
  re-ingested with the read succeeding
- **THEN** the model gains the primary key and the joins into it gain their cardinality

### Requirement: One edge per FK relationship
Each live FK relationship SHALL be represented by at most one edge between its two models, whatever
the edge's orientation or name. Two FK constraints that are exact inverses (mutual FKs on one key
pair) SHALL ingest as a single edge — the to-one half where cardinality says which that is, else a
deterministic choice — and both models SHALL ingest. A FK whose key pairs, in either orientation,
match an edge already stored between the two models SHALL NOT add an edge.

#### Scenario: Mutual FKs on one key pair
- **WHEN** `users.id REFERENCES profiles(user_id)` and `profiles.user_id REFERENCES users(id)` both
  exist and the datasource is ingested, then ingested again
- **THEN** both models are ingested, exactly one edge connects them, and the second ingest reports no
  error and adds no edge

#### Scenario: A FK stored in the reverse orientation is not re-added
- **WHEN** `customers` stores a join to `orders` whose key pairs are the swapped pairs of the live FK
  `orders.customer_id → customers.id`, named or not, and the datasource is re-ingested
- **THEN** no join from `orders` to `customers` is added

### Requirement: Parallel sets containing a FK edge are named
When two or more edges connect one unordered pair of models and at least one of them is FK-backed
(its key pairs, in either orientation, match a live FK), ingestion SHALL give every unnamed member of
that set an edge name; a hand-authored member is named from its own declaring-side key columns. An
edge with a user-set name SHALL never be renamed. Edges with no parallel twin SHALL stay unnamed, and
a parallel set with no FK-backed member SHALL NOT be touched.

#### Scenario: Two FKs to one target are addressable by name
- **WHEN** `orders.billing_address_id → addresses.id` and `orders.shipping_address_id → addresses.id`
  exist and a query rooted at `orders` selects `billing_address.city` and `shipping_address.city`
- **THEN** each column comes from its own address and the result keys are
  `orders.billing_address.city` and `orders.shipping_address.city`

#### Scenario: 2-cycle edges are named
- **WHEN** the `transactions` ↔ `coupon_usages` 2-cycle is ingested
- **THEN** the edges are named `coupon_usage` and `transaction`, and `transactions.coupon_usage.<field>`
  resolves to the coupon usage each transaction references

#### Scenario: A singleton edge stays unnamed
- **WHEN** `orders.customer_id → customers.id` is the only edge between `orders` and `customers`
- **THEN** that join has no name and `orders.customers.<field>` keeps its spelling

#### Scenario: A hand-authored member of a FK parallel set is named
- **WHEN** `orders` stores an unnamed hand-authored join to `addresses` on `legacy_addr = id` and
  re-ingest adds the live FK `orders.billing_address_id → addresses.id`
- **THEN** both edges are named (`legacy_addr` and `billing_address`) and each is addressable by name

#### Scenario: User-set names are kept
- **WHEN** a stored FK-backed edge is named `bill_to` by a user and a second FK to the same target
  appears on re-ingest
- **THEN** that edge keeps the name `bill_to` and only the new edge receives a generated name

### Requirement: Generated edge names are deterministic and collision-free
A generated edge name SHALL be the first valid, non-colliding candidate of: the FK stem (the
declaring-side key column name with a trailing `_id` or `_fk` removed, case-insensitively; a
composite key's stems joined by `_`; the column name itself when the stem is empty); then
`<declaring_dataset>_<stem>`; then that name suffixed `_2`, `_3`, and so on. A candidate collides when it
equals any model name in the datasource or any edge name incident to either endpoint model, including
names generated earlier in the same ingest. A candidate equal to a column name is not a collision.
The outcome SHALL NOT depend on table discovery or scan order.

#### Scenario: Stem equal to a model name falls back
- **WHEN** a parallel FK `orders.customer_id → people.id` has stem `customer` and a model named
  `customer` exists in the datasource
- **THEN** the edge is named `orders_customer`

#### Scenario: Stem already used by an incident edge falls back
- **WHEN** the stem of a new parallel edge equals an edge name already incident to one of its endpoints
- **THEN** the edge receives the next candidate, never a duplicate incident name

#### Scenario: Composite FK stem
- **WHEN** a parallel composite FK keys on `(order_id, line_no)`
- **THEN** its generated name is `order_line_no`

#### Scenario: Scan order does not change names
- **WHEN** the same schema is ingested twice with tables discovered in different orders
- **THEN** both ingests produce identical edge names

### Requirement: Re-ingest reconciles joins datasource-wide
Re-ingest SHALL add every live FK not already represented, as a new edge, even when its source model
already joins the same target; it SHALL NOT fail or discard a model's other merged columns or joins
because of an existing join. Naming SHALL apply to the merged, datasource-wide edge set, so a stored
unnamed edge on another model is named when its pair becomes parallel, and that model is saved. The
ingest report SHALL list added joins by edge reference and list every edge it named. Re-running an
ingest with no live change SHALL change nothing.

#### Scenario: A reverse FK appears
- **WHEN** `transactions → coupon_usages` is stored unnamed and re-ingest finds the new FK
  `coupon_usages.transaction_id → transactions.id`
- **THEN** the new edge is added on `coupon_usages`, both edges are named, `transactions` is saved
  with its edge's name, and the report lists both names

#### Scenario: A second FK to an existing target appears
- **WHEN** `orders → addresses` on `billing_address_id` is stored and re-ingest finds the new FK
  `shipping_address_id → addresses.id` plus a new column on `orders`
- **THEN** the new edge and the new column are both merged into `orders` and no ingestion error is
  reported

#### Scenario: Re-ingest is idempotent
- **WHEN** a datasource with cycles and parallel FKs is ingested and then re-ingested unchanged
- **THEN** the second ingest saves nothing and reports no additions

### Requirement: Re-ingest converges from a partial save
When a re-ingest stops after persisting only some of its model updates, running it again SHALL
produce exactly the documents and edge names an uninterrupted run produces.

#### Scenario: Interrupted re-ingest is completed by a rerun
- **WHEN** a re-ingest that adds and names several edges fails after any one of its model saves, and
  re-ingest is run again
- **THEN** every stored model equals the result of an uninterrupted re-ingest

### Requirement: A table whose model name is an edge name is skipped
Ingestion SHALL NOT create a model whose name equals an edge name already stored in the datasource;
it SHALL report that table as skipped, naming the colliding edge and the model that declares it.

#### Scenario: New table named like a stored edge
- **WHEN** `orders` stores an edge named `returns` and a new table `returns` appears on re-ingest
- **THEN** no `returns` model is created and the report lists `returns` as skipped because the name
  collides with the edge `returns` on `orders`

### Requirement: Ingestion reads every declared key on every supported SQLAlchemy version
Ingestion SHALL read each table's declared primary key, foreign keys, UNIQUE constraints and unique
indexes that constrain the whole table over plain columns, and SHALL use them for column primary-key
and uniqueness flags, joins and join cardinality, on every SQLAlchemy release the package's
dependency range allows. On DuckDB the keys SHALL be read from DuckDB's own catalog, never through
another database's catalog queries, scoped to the table's catalog and schema so a same-named table in
another attached catalog or schema contributes nothing. On SQLite the keys SHALL be read from SQLite's
own catalog, scoped to the table's schema (`main`, `temp` or an attached database), and no SQLite key
read SHALL run a statement that fails. A partial unique index, or a unique index with an expression
member, SHALL NOT count as a key.

#### Scenario: DuckDB demo keeps its joins on a fresh install
- **WHEN** the bundled Jaffle Shop demo is ingested with the newest SQLAlchemy release the dependency
  range allows
- **THEN** `items`, `orders`, `supplies` and `tweets` carry their FK joins (items → orders,
  items → products, orders → customers, orders → stores, supplies → products, tweets → customers),
  every model's primary key is set (`supplies` composite `id, sku`), and the README query
  `{"population": "orders", "metrics": ["sum(order_total)", "change_pct(sum(order_total))"], "dimensions": ["stores.name", "date_trunc('month', ordered_at)"]}`
  returns rows

#### Scenario: DuckDB UNIQUE constraints mark columns unique
- **WHEN** a DuckDB table declares `code VARCHAR UNIQUE` and `UNIQUE (a, b)`, and another table's FK
  references `code`
- **THEN** the ingested `code` column is unique, `(a, b)` counts as a composite key for join
  cardinality, and the FK join referencing `code` is inferred as to-one

#### Scenario: DuckDB composite and cross-schema keys
- **WHEN** a DuckDB table in a non-default schema declares a composite primary key and a composite FK
  to another table in that schema, and an attached second catalog holds same-named tables with
  different keys
- **THEN** the composite primary key and the composite join are ingested from the table's own catalog
  and schema only

#### Scenario: DuckDB unique indexes
- **WHEN** a DuckDB table has `CREATE UNIQUE INDEX ON t ("Mixed Case")` and
  `CREATE UNIQUE INDEX ON t (lower(name))`
- **THEN** `"Mixed Case"` counts as a single-column key and the expression index counts as no key

#### Scenario: The host database's generic catalog queries are not consulted on DuckDB
- **WHEN** SQLAlchemy's generic key reflection raises for every DuckDB table
- **THEN** DuckDB ingestion still produces every primary key, unique key and join

#### Scenario: SQLite keys are read without a failing statement
- **WHEN** a SQLite database holding a composite primary key, a `WITHOUT ROWID` table, a foreign key
  naming no parent columns, a composite foreign key, a UNIQUE constraint, a unique index, a partial
  unique index, a unique index over a column and an expression, a keyless table and a view is ingested
- **THEN** every declared key is ingested — the implicit foreign key resolving to the parent's primary
  key — the partial and the mixed column-and-expression index count as no key, the keyless table and
  the view have none, and no statement executed while reading keys fails

#### Scenario: SQLite keys are scoped to the table's schema
- **WHEN** a SQLite database has an attached database holding a same-named table with different keys,
  and a temporary table with keys
- **THEN** each location's keys are its own

### Requirement: Ingestion records enforced keys
Ingestion and re-ingestion SHALL record each reflected primary key and unconditional unique
key set of a table as an enforced key of its dataset iff the datasource's dialect enforces
unique keys. Postgres, MySQL, SQLite, SQL Server and DuckDB enforce them; Snowflake,
BigQuery, Redshift, Databricks, ClickHouse and Trino do not, and every supported dialect
SHALL state which. Partial and expression unique indexes are never recorded. Re-ingestion
SHALL add a missing enforced key and never remove one. Importers (Ossie documents, Cube,
dbt) SHALL NOT record enforced keys or set `trusted`.

#### Scenario: A DuckDB primary key is enforced
- **WHEN** a DuckDB table `customers` with `PRIMARY KEY (customer_id)` is ingested
- **THEN** the `customers` dataset records `[customer_id]` as an enforced key and a join onto
  it from `orders` is trusted

#### Scenario: A Snowflake primary key is not enforced
- **WHEN** a Snowflake table with a declared primary key is ingested
- **THEN** the dataset records the primary key and no enforced key

#### Scenario: A partial unique index is not enforced
- **WHEN** a Postgres table carries `UNIQUE (customer_id) WHERE active` and no other key
- **THEN** no enforced key is recorded

#### Scenario: Re-ingestion fills an enforced key
- **WHEN** a dataset stored without enforced keys is re-ingested from a DuckDB table with a
  primary key
- **THEN** the primary key is recorded as enforced and the change is reported as a metadata fill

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
