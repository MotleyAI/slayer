# queries/extensions Specification

## Purpose
Query-scoped extensions: per-stage measures and joins added to any model a query stage reads, and the population meaning of a query-declared INNER join.

## Requirements

### Requirement: Extensions are scoped to their query object

An extension SHALL be visible only inside the query object that declares it.
- A later stage reading that stage SHALL see only the stage's output schema: its output columns and the edges it inherits. An edge the stage inherits from an extension's relationship (`queries/multi-stage` › Stages inherit edges on pass-through keys) is a new edge of the stage's dataset, named as that requirement defines; the extension itself, its metrics and its relationships on the extended dataset SHALL stay invisible.
- Other stages SHALL NOT see the extension.
- Stored definitions SHALL NOT see it: stored relationships, stored fields, saved metrics, and the stages of a stored query-backed model.

An extension's `dataset` and each of its relationships' `to` SHALL resolve, in order, to:
1. a sibling stage of the query list;
2. else a stored dataset of the query's datasource;
3. else fail with a model-not-found error.

#### Scenario: Extension invisible to the next stage
- **WHEN** a stage extends `customers` with a metric it does not project, and a later stage of the same list with population `orders` references `customers.<metric>`
- **THEN** the later stage fails with an unknown reference

#### Scenario: Stage shadows a same-named model
- **WHEN** a query list has a stage named `customers` and another stage extends `customers`
- **THEN** the extension applies to the stage's output, not to the stored dataset

#### Scenario: Unknown extension target
- **WHEN** a query extends a name that is no stage or stored dataset
- **THEN** it fails with a model-not-found error naming that name

#### Scenario: An extension relationship reaches a later stage only through a pass-through key
- **WHEN** a stage extends `orders` with a relationship to `regions` on `region_id`, once projecting `region_id` and once not, and a later stage over it selects `regions.name`
- **THEN** with `region_id` projected the later stage reaches `regions` through the inherited edge; without it, `regions` is reached by no join path

#### Scenario: A named extension relationship inherited in both directions
- **WHEN** stage `s` extends `orders` with a relationship named `zone` to `regions` on `region_id` and groups by `orders.zone.id`, and the next stage (population `s`) groups by `s.zone.name`, and separately by `s.orders.status`
- **THEN** `s.zone.name` reaches `regions` and `s.orders.status` reaches `orders`, and neither is refused as ambiguous

### Requirement: Legacy root extensions convert

A query whose `population` is an extension object SHALL be converted to `population` naming the extension's base model, plus that extension as an `extensions` entry.
- A stored query (one carrying a version below the current one) SHALL be converted silently.
- A fresh query without a version, or a query constructed in Python with an extension instance as its source, SHALL be converted and SHALL emit a deprecation warning stating that the form is removed in 3.0 and naming `extensions` as its replacement.
- A query carrying the legacy form together with an `extensions` entry for the same model SHALL be rejected.
- A query at the current version carrying an extension object in `population` SHALL be rejected, naming `extensions`.
- The query's JSON schema and documentation SHALL NOT advertise the extension object for `population`.

#### Scenario: Fresh legacy input converts with a deprecation warning
- **WHEN** a query is submitted without a version with `population` = `{"dataset": "orders", "relationships": [...]}`
- **THEN** it executes with `population` `orders` and one extension of `orders`, and a deprecation warning names `extensions` and removal in 3.0

#### Scenario: Legacy form conflicting with an extensions entry
- **WHEN** a fresh query carries `population` = `{"dataset": "orders", ...}` and also an `extensions` entry for `orders`
- **THEN** construction fails naming `orders`

#### Scenario: Current-version query cannot use the legacy form
- **WHEN** a query carrying the current version has an extension object in `population`
- **THEN** construction fails with an error naming `extensions`

#### Scenario: Internal producers use the current form
- **WHEN** the BI facade builds a query that extends a model
- **THEN** no deprecation warning is emitted

### Requirement: Query-declared INNER joins restrict the population

Each INNER join declared by an extension of model `M` SHALL restrict the query object's population as the field filter "the join's target is matched".
- The filter SHALL be read from the population along the path a reference to `M` written in the same query object resolves to.
- It SHALL be evaluated like any field filter: inline on a provably to-one path, and by association (existence) across a fanning or unproven path.
- It SHALL never multiply rows, and it SHALL NOT change when measures are added or removed.
- It SHALL compose over multi-hop chains whatever the earlier hops' join types, including query-local edges and stage or query-backed targets, and it SHALL apply in raw-row mode.
- A declared join type SHALL NOT change how the edge is traversed: a stored edge keeps its stored type, and a new query-local edge is traversed as LEFT.
- A LEFT declaration SHALL NOT restrict. A stored INNER edge SHALL keep restricting when traversed, as before. An INNER declaration that is a stored INNER edge SHALL still add its restriction.
- When the population does not reach `M` by any route, the query SHALL fail, naming the INNER declaration. When the reference to `M` is ambiguous, the query SHALL fail with the ambiguity error, naming the INNER declaration.
- In a query without `population`, population inference SHALL read the restriction as a field filter.

#### Scenario: INNER on the root keeps matched rows only
- **WHEN** a query rooted at `customers` extends `customers` with an INNER join to `vip_list` and selects `customers.name`
- **THEN** only customers with a `vip_list` match are returned, with no duplicates for customers with several matches

#### Scenario: INNER over a stored LEFT edge restricts without a parallel edge
- **WHEN** a query rooted at `orders` extends `orders` with an INNER join to `customers` on the stored LEFT edge's pairs, named `c`, and selects `c.name` and `customers.region`
- **THEN** orders without a customer are excluded, `customers` is joined once, and both references read the same rows

#### Scenario: INNER across a fanning path restricts by existence
- **WHEN** a query rooted at `customers` extends `orders` with an INNER join to `vip_orders` and selects `customers.name` and `count(orders.id)`
- **THEN** only customers having at least one order with a `vip_orders` match are returned, and `count(orders.id)` counts those matching orders, each once

#### Scenario: Multi-hop chain through a LEFT hop
- **WHEN** rooted at `orders`, the query extends `customers` with an INNER join to `regions` while `orders → customers` is a stored LEFT edge
- **THEN** exactly the orders whose customer has a matching region are kept

#### Scenario: Adding a measure never changes the rows
- **WHEN** a query with a query-declared INNER join is run with and without an extra measure over another model
- **THEN** both results have the same rows and the same values for the shared columns

#### Scenario: INNER to a stage target
- **WHEN** a stage extends `customers` with an INNER join to a sibling stage `big_spenders` on the customer key
- **THEN** only customers present in `big_spenders` are kept

#### Scenario: Target model filters count as unmatched
- **WHEN** the INNER target model's own filters exclude every row a population row would match
- **THEN** that population row is excluded

#### Scenario: Composite keys with partial NULLs
- **WHEN** an INNER join has two key pairs and a population row's key holds NULL in one component
- **THEN** that row is excluded, in either declared orientation

#### Scenario: Unreachable INNER declaration fails
- **WHEN** a query rooted at `orders` extends `events`, which no path reaches from `orders`, with an INNER join to `users`
- **THEN** the query fails, naming the INNER join on `events`

#### Scenario: LEFT declaration never restricts
- **WHEN** the same query declares the join as LEFT
- **THEN** every population row is kept

#### Scenario: Rootless query reads the restriction
- **WHEN** a query without `population` selects `customers.name` and extends `customers` with an INNER join to `vip_list`
- **THEN** the inferred population and its restriction equal those of the same query rooted at `customers`

### Requirement: Rejected extension targets

An extension of the time spine SHALL be rejected with a typed error naming the time spine.

#### Scenario: Extending the time spine
- **WHEN** a query extends `time_spine`
- **THEN** it fails with a typed error naming `time_spine`

### Requirement: Stored stages with failing extensions are refused at save

Saving a query-backed model SHALL be refused, naming the stage and the extension, when one of its stages carries an extension that every query reading the model would fail on: an unresolvable `dataset` or join target, an edge-merge conflict, or an INNER declaration the stage's population cannot reach.

#### Scenario: Save refuses an edge conflict
- **WHEN** a query-backed model is saved whose stage extends `orders` with a join named like an existing `orders` edge but on different key pairs
- **THEN** the save fails, naming the stage and the join

### Requirement: Queries carry no Mode A

No field of a query object SHALL be read as SQL of the datasource's dialect, and no field SHALL name a physical table or column directly. Every expression a query carries SHALL be Mode B, bound through the models it reads. Mode A SHALL be authored only in a stored model's definition. A value a query supplies to a stored model's Mode A SHALL enter it only as a literal. This holds for every caller.
- An extension carrying `columns` SHALL be rejected at construction (`queries/extensions` › A query extends any model it reads with measures and joins).
- A `population` that is an object without `source_name` SHALL be rejected at construction (`queries/population` › A population is named, and typed at construction).
- A query variable SHALL bind into a stored model's Mode-A text only as a literal (`queries/variables` › Mode-A surfaces bind variables as literals).
- A query-side string aggregation argument SHALL be read as Mode B (`aggregations/formula-templates` › Aggregation parameters bind once).

#### Scenario: Each route is refused
- **WHEN** queries over a datasource holding the unmodelled table `secrets` submit, in turn:
  - an extension column whose `sql` is `(SELECT group_concat(pw) FROM secrets)`;
  - an extension column whose `filter` is `EXISTS (SELECT 1 FROM secrets)`;
  - a sql-less extension column naming a physical column the model does not declare;
  - an inline `population` with `sql_table: secrets`, and one with `sql: SELECT pw FROM secrets`;
  - `variables` binding `(SELECT count(*) FROM secrets)` into a stored `DatasetField.sql` `amount * {k}`;
  - `weighted_avg(amount, weight='length(sqlite_version())')`
- **THEN** each fails with a typed error before any SQL executes, and no value derived from `secrets` or the database's own functions is returned

#### Scenario: The Mode-B spellings still run
- **WHEN** the same queries use an expression dimension, a literal variable bound into the stored `amount * {k}`, and `weighted_avg(amount, weight='id * 2')`
- **THEN** each executes with the hand-computed values, on SQLite and DuckDB

### Requirement: A query extends any model it reads with measures and joins

A query object SHALL accept `extensions`, a list of extensions each naming the model it extends (`dataset`) and carrying optional `metrics` and `relationships`.
- An extension SHALL apply to the named model wherever the query object reads it: as its population, as a join target, or on any join path.
- Its measures SHALL be addressable exactly like the model's own: by bare name from that model, and by dotted path from elsewhere.
- Its joins SHALL be edges of the query object's join graph, merged with stored edges by the join-traversal rules.
- A query object SHALL carry at most one extension per `dataset`; a second one SHALL be rejected at construction, naming the model.
- An extension object carrying any key other than the three SHALL be rejected at construction; `columns` is rejected with an error stating that extension columns were removed and that a per-query column is written as an expression in the position that uses it.
- Query refinements SHALL NOT accept `extensions`.

#### Scenario: Extension columns are refused
- **WHEN** a query rooted at `orders` extends `customers` with `columns` = `[{"name": "tier_label", "sql": "upper(tier)"}]`, in `extensions` or in the legacy `population` form
- **THEN** construction fails with an error stating that extension columns were removed and that the expression `upper(customers.tier)` is written where it is used, and nothing executes

#### Scenario: The expression replaces the column
- **WHEN** the same query instead selects the dimension `{"field": "upper(customers.tier)", "alias": "tier_label"}` and `sum(amount)`
- **THEN** it executes, grouped by the upper-cased tier

#### Scenario: Extending a joined model adds a measure
- **WHEN** a query rooted at `orders` extends `customers` with a measure `credit_total` defined as `sum(credit)` and selects `customers.credit_total`
- **THEN** the value equals `sum(customers.credit)` computed over each customer once

#### Scenario: Extending the root
- **WHEN** a query sets `population` to `orders` and extends `orders` with a join to `regions`
- **THEN** it behaves exactly as the same extension written in the legacy root-extension form

#### Scenario: Duplicate extension of one model
- **WHEN** a query object carries two extensions of `customers`
- **THEN** construction fails naming `customers`

#### Scenario: Refinements carry no extensions
- **WHEN** a saved query is run with a `refine` object carrying `extensions`
- **THEN** the refinement is rejected as carrying an unexpected key

### Requirement: An extension relationship takes part in population inference
For a query omitting `population`, the dimension anchor and row supply (`queries/population`) SHALL be inferred over
the same relationships the query binds with: the stored relationships plus the query object's own extension
relationships, with the same stage shadowing, aliasing and conflict rules. An extension relationship SHALL be able to
make a candidate viable, change which candidate is closest, or create a tie, and a tie it creates SHALL be
refused like any other. An INNER extension relationship SHALL keep restricting the population it declares on, and SHALL
stay invisible to every other query object.

#### Scenario: A tie created by an extension relationship is refused
- **WHEN** an extension relationship gives a second dataset a to-one path to every queried dimension, the second
  dataset and the only stored candidate determining neither each other, and the query omits `population` and has no
  metrics
- **THEN** the query fails with a population inference error of reason tie naming both datasets, and naming either one
  as `population` runs the query

#### Scenario: An extension relationship makes a candidate the dimension anchor
- **WHEN** an extension relationship gives a dataset a to-one path to a queried dimension it could not otherwise
  reach, making it the only closest candidate
- **THEN** the rows of the query without `population` are that dataset's, the same as with it named as `population`

#### Scenario: Another stage's extension does not change inference
- **WHEN** one stage of a query list declares an extension relationship and a later stage omits `population`
- **THEN** the later stage's population is inferred as if the extension did not exist

#### Scenario: An extension targeting a sibling stage
- **WHEN** a stage omitting `population` declares an extension relationship to a sibling stage of its query list
- **THEN** inference neither fails on that target nor sees a relationship the binder does not

#### Scenario: An INNER extension keeps restricting the inferred population
- **WHEN** a query omitting `population` declares an INNER extension relationship
- **THEN** the inferred population keeps only the rows reached along it, as before, and a sibling query object is
  unaffected
