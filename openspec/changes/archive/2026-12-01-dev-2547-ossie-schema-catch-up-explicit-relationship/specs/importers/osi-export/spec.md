## MODIFIED Requirements

### Requirement: Relationships

Each join SHALL export as one relationship in its declared direction, keyed by field names: `from` its model, `to` its target, with `cardinality: OneToMany` for a one-to-many join, `cardinality: OneToOne` for a one-to-one join, and no `cardinality` key for a many-to-one join. Each join SHALL export as its own relationship, also when another join relates the same datasets on the same keys, so that the document holds one relationship per edge native traversal sees. A join whose cardinality is undetermined SHALL export only when the declared keys prove one: many-to-one when only the target side's keys are its primary key or a unique key, one-to-many when only the source side's keys are, one-to-one when both are. It SHALL otherwise be reported with the workaround of setting the join's cardinality. Many-to-many joins SHALL be reported. A join that exports with its cardinality SHALL NOT be reported as lossy for that cardinality. A relationship's `name` SHALL be the join's name, else a generated name; generated names SHALL be unique in the document.

#### Scenario: Many-to-one join
- **WHEN** `orders` joins `customers` many-to-one on `[customer_id, id]`
- **THEN** the document has a relationship `from: orders`, `to: customers`, `from_columns: [customer_id]`, `to_columns: [id]` and no `cardinality` key

#### Scenario: One-to-many join
- **WHEN** `customers` joins `orders` one-to-many on `[id, customer_id]` and `orders` declares no join to `customers`
- **THEN** the document has a relationship `from: customers`, `to: orders`, `from_columns: [id]`, `to_columns: [customer_id]`, `cardinality: OneToMany`

#### Scenario: One-to-one join
- **WHEN** `orders` joins `invoices` one-to-one on `[id, order_id]`
- **THEN** the document has a relationship `from: orders`, `to: invoices`, `cardinality: OneToOne`, and the report holds no entry about its cardinality

#### Scenario: A named mirror exports as a second relationship
- **WHEN** `orders` joins `customers` many-to-one on `[customer_id, id]` and `customers` declares the join `placed_orders` to `orders` one-to-many on `[id, customer_id]`
- **THEN** the document has two relationships on those keys: one `from: orders`, `to: customers`, and `placed_orders` `from: customers`, `to: orders` with `cardinality: OneToMany`

#### Scenario: Undetermined cardinality proven by keys
- **WHEN** a join with no cardinality targets `customers` on `customers.id`, its primary key, and its source keys are no key of its model
- **THEN** it exports as a relationship to `customers` with no `cardinality` key

#### Scenario: Undetermined cardinality not provable
- **WHEN** a join with no cardinality keys on columns that are a primary or unique key on neither side
- **THEN** no relationship is exported for it and the report suggests setting its cardinality

### Requirement: Each expression form exports as itself

A field's portable `sql` SHALL export as the field's `sql`, and each `nonportable_dialects` entry SHALL export as a `nonportable_dialects` entry with its text; an entry tagged with the datasource's own dialect, or a field's `sql` not yet converted, SHALL export under the Ossie token for the datasource's type. Every supported datasource type SHALL map to exactly one Ossie dialect token, which the importer reads as that datasource's own dialect. Datasource-dialect text SHALL never be exported as portable `sql`. When a field's definition has another field's definition replaced into it, the result SHALL be portable `sql` only when every replaced part is portable, and otherwise the entry for the datasource's dialect.

#### Scenario: Portable expression
- **WHEN** a DuckDB field is `expression: "price * quantity"`
- **THEN** its exported field has `sql: price * quantity` and no `nonportable_dialects`

#### Scenario: Dialect-only expression
- **WHEN** a Postgres field is `{nonportable_dialects: [{dialect: POSTGRES, expression: "amount / qty"}]}`
- **THEN** its exported field has no `sql` and one `nonportable_dialects` entry `POSTGRES` holding `amount / qty`

#### Scenario: A portable field over a dialect field
- **WHEN** a Postgres field `ratio` is `expression: "orders.part * 2"` and `part` is `{nonportable_dialects: [{dialect: POSTGRES, expression: "amount / qty"}]}`
- **THEN** exported `ratio` has no `sql` and one `POSTGRES` entry reading `(amount / qty) * 2`

#### Scenario: Export and re-import keep values
- **WHEN** a dataset with a derived, a filtered, a quoted and a dialect-only field is exported and imported again into the same DuckDB datasource
- **THEN** every field returns the same values as before
