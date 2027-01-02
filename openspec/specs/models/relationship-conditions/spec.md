# models/relationship-conditions Specification

## Purpose
Defines the `condition` a relationship may carry beside its equality pairs: what the expression may read, which rows
the relationship then relates, how its cardinality is judged, what is checked when it is saved, and how join paths,
stages and the inspection surfaces treat a conditioned hop.

## Requirements

### Requirement: A relationship may carry a condition

A relationship SHALL accept `condition`, a boolean expression written as a field's `expression` is: a string, or
an object holding portable `sql`, `nonportable_dialects` entries, or both, a string being shorthand for `{sql: …}`.
The rows the relationship relates SHALL be
exactly the pairs of rows satisfying every equality pair and the condition. `join_type`, `cardinality`, `trusted`,
the name and the aliases SHALL keep their meaning. A relationship with a condition MAY have empty `from_columns` and
`to_columns`; a relationship with neither pairs nor a condition SHALL be refused. A relationship without a condition
SHALL behave exactly as before this change. An object holding neither `sql` nor a dialect entry SHALL be refused. A
join a query declares SHALL accept a condition with the same meaning, in its portable form only: a query carries no
datasource SQL, so a dialect entry there SHALL be refused with a typed error.

#### Scenario: A filter on the join

- **WHEN** `orders` declares `active_account` to `accounts` on `account_id = id` with condition
  `active_account.is_active = true`, and a query groups `sum(orders.amount)` by `orders.active_account.name`
- **THEN** an order whose account is inactive lands in the NULL group, and each order's amount is counted once

#### Scenario: A band lookup with no equality pair

- **WHEN** `emp` declares `grade` to `salgrade` with no key pairs and condition
  `sal >= grade.losal and sal <= grade.hisal`, and a query groups `count(emp.*)` by `emp.grade.grade`
- **THEN** each employee is counted under the grade whose band holds its salary

#### Scenario: Neither pairs nor condition

- **WHEN** a relationship is declared with empty `from_columns` and `to_columns` and no condition
- **THEN** it is refused with a typed error naming the relationship

#### Scenario: An empty condition object

- **WHEN** a relationship declares `condition: {}`
- **THEN** it is refused with a typed error naming the relationship

#### Scenario: A query-declared join with a dialect entry

- **WHEN** a query declares a join whose condition holds a `POSTGRES` entry
- **THEN** the query is refused with a typed error naming the join and saying a query carries no datasource SQL

#### Scenario: A query-declared join with a condition

- **WHEN** a query declares a join from `orders` to `tier_history` with the pair `customer_id = customer_id` and an
  interval condition on `order_date`
- **THEN** the query returns what the same relationship stored on `orders` returns

### Requirement: A condition's dialect entry runs on its dialect, and its portable form is what is analysed

On a datasource whose dialect a condition has an entry for, the entry SHALL be the condition emitted, as the
datasource's own SQL, reaching the database as a field's dialect entry does (`models/field-expressions`) and never
rewritten; elsewhere the portable `sql` SHALL be, and a condition with no form for the datasource's dialect
SHALL be refused with a typed error naming the relationship and the dialect. The interval-hop proof
(`models/range-keys`), `as_of()`, stage inheritance and the open-end bound (`sql/conditioned-joins`) SHALL read the
portable `sql` only. A condition with no portable `sql` SHALL therefore be to-one only by its equality pairs or its
declared `cardinality`, SHALL NOT be inherited by a stage, and SHALL NOT use `as_of()`.

#### Scenario: A string is shorthand for the object

- **WHEN** one relationship declares `condition: "active_account.is_active = true"` and another
  `condition: {sql: "active_account.is_active = true"}`
- **THEN** the two are equal, and each is stored as written

#### Scenario: A dialect entry runs on its dialect

- **WHEN** a condition holds portable `sql` and a `POSTGRES` entry, and is queried on Postgres and on DuckDB
- **THEN** the Postgres statement's `ON` holds the entry's SQL and the DuckDB statement's the portable form

#### Scenario: The proof reads the portable form

- **WHEN** `tier_at_sale` holds the interval test as portable `sql` and a `POSTGRES` entry
- **THEN** the hop is an interval hop on every dialect

#### Scenario: Dialect entries only

- **WHEN** a condition holds only a `POSTGRES` entry, and its relationship declares no cardinality
- **THEN** the hop is unproven and read by association on Postgres, a query on DuckDB is refused with a typed error
  naming the relationship and the dialect, and a stage does not inherit the relationship

### Requirement: A condition reads fields of its two datasets

Inside a condition's portable `sql`, a bare name or a name qualified by the declaring dataset's name SHALL be a field of the declaring
dataset, and a name qualified by the relationship's name, else by the target dataset's name, SHALL be a field of the
target. A relationship from a dataset to itself that carries a condition SHALL be refused unless it is named. A
condition SHALL be row-level: an aggregate, a window function, or a path beyond the two datasets SHALL be refused. A
dialect entry SHALL read the two datasets as a field's dialect entry reads its own, and SHALL be refused at save time
when it holds an aggregate, a window function or a subquery; whether it is boolean is left to the database. A
field a condition reads MAY be a derived or windowed field.

#### Scenario: Target fields are read through the relationship's name

- **WHEN** `orders` declares `tier_at_sale` to `tier_history` with condition
  `order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or order_date < tier_at_sale.valid_to)`
- **THEN** `order_date` is read from `orders`, and `valid_from` and `valid_to` from `tier_history`

#### Scenario: An unnamed self-relationship with a condition

- **WHEN** `employees` declares an unnamed relationship to `employees` with a condition
- **THEN** the dataset is refused at save time with a typed error saying the relationship needs a name

#### Scenario: An aggregate in a condition

- **WHEN** a condition is `sum(amount) > tier_at_sale.threshold`
- **THEN** the dataset is refused at save time with a typed error naming the relationship and the aggregate

#### Scenario: An aggregate in a dialect entry

- **WHEN** a condition's `POSTGRES` entry is `SUM(amount) > t.threshold`, or holds a subquery
- **THEN** the dataset is refused at save time with a typed error naming the relationship and the dialect

#### Scenario: A path beyond the target

- **WHEN** a condition on `orders → tier_history` reads `tier_at_sale.customers.region`
- **THEN** the dataset is refused at save time with a typed error naming the reference

### Requirement: A condition is checked when its dataset is saved

Saving a dataset SHALL refuse a condition whose portable `sql` does not parse, is not boolean, reads a name that is no field of
either dataset, or uses `as_of()` outside a relationship condition. The check of target-side names SHALL run wherever
the target dataset is available at save time; query time SHALL keep the same checks as a fail-closed backstop.

#### Scenario: An unknown target field

- **WHEN** a condition reads `tier_at_sale.valid_until` and `tier_history` has no such field
- **THEN** the save is refused with a typed error naming the relationship and the field

#### Scenario: A non-boolean condition

- **WHEN** a condition is `order_date`
- **THEN** the save is refused with a typed error saying the condition is not boolean

### Requirement: A conditioned hop's cardinality is proven, declared or unproven

A conditioned hop SHALL be provably to-one when it is an interval hop (`models/range-keys`), when its equality pairs
cover a key of the target, or when its relationship declares a to-one `cardinality`. A provably to-one conditioned hop
SHALL be lowered so that no aggregate's home row is counted twice on data violating the claim, unless it is trusted
(`models/join-cardinality`). Any other conditioned hop SHALL be unproven and read by association. Traversed against
its declared direction, a conditioned hop SHALL relate the same rows with the inverted cardinality. A declared
cardinality contradicting what the keys prove SHALL be reported as for an unconditioned relationship.

#### Scenario: An undeclared, unproven condition associates

- **WHEN** `orders` declares `later_returns` to `returns` on `customer_id` with condition
  `later_returns.return_date >= order_date`, no cardinality, and a query groups `sum(orders.amount)` by
  `orders.later_returns.reason`
- **THEN** each order's amount is counted once in every reason group it is associated with, and never multiplied
  within a group

#### Scenario: The reverse direction

- **WHEN** a query rooted at `tier_history` measures `sum(tier_history.orders.amount)` through the inverse of
  `tier_at_sale`, grouped by `tier_history.tier`
- **THEN** each order's amount is counted under the version valid at its `order_date`, once

### Requirement: A conditioned hop is its own path

A conditioned hop SHALL belong to no path identity: two routes through a conditioned hop are the same path only when
they are the same sequence of hops. A conditioned relationship SHALL NOT be an Ossie step. Two relationships from one
dataset to one target SHALL be told apart by name, and a hop spelled by the target's name alone SHALL be refused as
ambiguous when more than one relationship matches, as for unconditioned relationships.

#### Scenario: Two bindings to one table

- **WHEN** `orders` declares `tier_at_sale` (instant `order_date`) and `tier_now` (instant `current_date()`) to
  `tier_history`, and a query groups `sum(orders.amount)` by `orders.tier_at_sale.tier` and `orders.tier_now.tier`
- **THEN** each order is counted under its tier at the order date and its tier today

#### Scenario: The target's name is ambiguous

- **WHEN** the same query reads `orders.tier_history.tier`
- **THEN** it is refused as ambiguous, naming both relationships

#### Scenario: A conditioned route is not identified with a plain one

- **WHEN** `a → b → c` has plain hops whose keys make `a.c ≡ a.b.c`, and `a` also declares a conditioned relationship
  `c_at` to `c`
- **THEN** `a.c_at` is a path distinct from `a.c` and `a.b.c`

### Requirement: A stage inherits a conditioned edge only with every field it reads

A query stage SHALL inherit a conditioned relationship only when the stage passes through every field of the stage
side that the equality pairs and the condition read; the inherited condition SHALL read the stage's fields in their
place. A relationship whose condition uses `as_of()` SHALL NOT be inherited.

#### Scenario: The instant passes through

- **WHEN** a stage over `orders` passes through `customer_id` and `order_date`, and a later stage reads
  `stage.tier_at_sale.tier`
- **THEN** it reads the tier valid at each stage row's `order_date`

#### Scenario: The instant is dropped

- **WHEN** the stage passes through `customer_id` only
- **THEN** the stage does not inherit `tier_at_sale`

### Requirement: Conditioned hops work wherever hops work

A reference crossing a conditioned hop SHALL be accepted in every position a reference crossing an unconditioned hop
of the same cardinality is: dimensions, measures, field and measure filters, order keys, raw rows, association,
restriction of a home by association, and a joined population step that follows a stored relationship.

#### Scenario: A filter across an interval hop

- **WHEN** a query measures `sum(orders.amount)` with the filter `orders.tier_at_sale.tier = 'gold'`
- **THEN** it sums the orders whose customer was gold at the order date

#### Scenario: A joined population follows a conditioned relationship

- **WHEN** a joined population joins `tier_history` to `orders` by the stored relationship `tier_at_sale`
- **THEN** its rows are those the relationship's pairs and condition select

### Requirement: Surfaces show and accept conditions

`inspect` (text and JSON), search text, the GraphQL catalogue, and the dataset tools of MCP, REST and the CLI SHALL
show a relationship's condition and accept it on create and edit. A hop's to-one flag in the GraphQL catalogue SHALL
follow the proof above.

#### Scenario: Inspect shows the condition

- **WHEN** `orders` is inspected
- **THEN** the row for `tier_at_sale` shows its key pairs and its condition, and the JSON form carries `condition`

#### Scenario: Edit sets a condition

- **WHEN** `edit_dataset` sets a condition on an existing relationship
- **THEN** the save-time checks run, and a valid condition is stored and shown by `inspect`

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
