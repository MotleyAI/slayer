# models/column-definitions Specification

## Purpose
Defines when a derived column's definition — its `DatasetField.sql` expression or its
`DatasetField.filter` value mask — is well-formed with respect to the join hops it
crosses from its declaring model, and how a malformed definition is reported at
model save time.

## Requirements

### Requirement: A derived column may reference only provably to-one targets

A derived `DatasetField.sql` or `DatasetField.filter` reference SHALL be a function of its
declaring model's row. When such a reference's join path from the declaring
model provably crosses a fanning hop — a hop that is not provably many-to-one
and whose declared cardinality in its traversal orientation is `one_to_many` or
`many_to_many` — the model save SHALL be rejected with an error naming the
column, its declaring model, the complete reference as spelled, the hop, and the
remedy (aggregate the reference as `<aggregation>(<reference>)`, or filter by it;
declare a to-one cardinality or a covering unique key if the hop is really
to-one). A hop that is provably many-to-one — its declared cardinality is
`many_to_one`/`one_to_one`, or its target-side join columns cover a unique key of
the target — SHALL be accepted with no error and no warning, even if its declared
cardinality is contradictorily `one_to_many` (the proof takes precedence over the
declaration).

Such a reference SHALL never revisit a model already on its join path from the
declaring model — the declaring model itself included. A revisiting path is circular: the model save SHALL be
rejected with a circular-definition error naming the column, its declaring model,
the complete reference as spelled, the revisited model, the hop that revisits it
and the model that hop leaves, plus the remedy (reference the column on the
revisited model directly if this row's value is meant, or declare the aggregate
on the model the hop leaves, which reaches the revisited model forward). The
circular rejection takes precedence over a fanning verdict on an earlier hop of
the same path, and applies identically whether the model is saved through the
storage backend or through the engine. Neither error labels whether the
reference sits in the column's `sql` or its `filter` — a filter is a value mask,
so the two are not distinguished. When the engine's save door reaches a revisit
by expanding another derived column the saved column references, the error
SHALL name that inner column and its own declaring model, never the referring
column or the model being saved. A revisit is judged once every model on the path
up to it is loaded: a known-but-unloaded intermediate model leaves the reference
skipped at save time, as for any unloaded target, with the query-time door
refusing it as unresolvable.

#### Scenario: sql reference across a declared one-to-many hop is rejected
- **WHEN** a model with a join declared `one_to_many` to a loaded target is saved with a derived column whose `sql` references a column on that target
- **THEN** the save is rejected with an error naming the column, the reference, the hop, and the aggregate-or-filter remedy

#### Scenario: filter reference across a declared one-to-many hop is rejected
- **WHEN** a model with a join declared `one_to_many` to a loaded target is saved with a column whose `filter` references a column on that target
- **THEN** the save is rejected with the same error

#### Scenario: to-one reference is accepted silently
- **WHEN** a model is saved with a derived column referencing a target across a hop that is provably many-to-one (declared `many_to_one`/`one_to_one`, or the target-side join columns cover a unique key)
- **THEN** the save succeeds with no error and no warning

#### Scenario: proof beats a contradictory to-many declaration
- **WHEN** a hop is declared `one_to_many` but its target-side join columns cover a unique key of the target
- **THEN** the hop is treated as provably to-one and a derived column crossing it is accepted with no error

#### Scenario: a fanning reference keeps the declaring-model qualifier as spelled
- **WHEN** `orders` (joined `one_to_many` to `line_items`) is saved with a derived column whose `sql` is `orders.line_items.qty`
- **THEN** the save is rejected with the fanning error whose reference is the complete spelling `orders.line_items.qty` and whose remedy is `<aggregation>(orders.line_items.qty)`

#### Scenario: sql reference that revisits a model on its path is rejected
- **WHEN** `customers` (joined to-one to `regions`) is saved with a derived column whose `sql` is `regions.customers.spend`
- **THEN** the save is rejected with the circular-definition error naming the column, model `customers`, reference `regions.customers.spend`, revisited model `customers`, hop `customers` leaving `regions`, and the remedy

#### Scenario: filter reference that revisits a model on its path is rejected
- **WHEN** `customers` is saved with a column whose `filter` is `regions.customers.spend > 0`
- **THEN** the save is rejected with the same error naming the column and reference `regions.customers.spend`, with no `sql`/`filter` label

#### Scenario: a revisit declared on the querying model is rejected
- **WHEN** `orders` (joined to-one to `customers`, itself joined to-one to `regions`) is saved with a derived column whose `sql` is `customers.regions.customers.spend`
- **THEN** the save is rejected with the circular-definition error naming revisited model `customers` and hop `customers` leaving `regions`

#### Scenario: a leading declaring-model qualifier keeps the full spelling
- **WHEN** `customers` is saved with a derived column whose `sql` is `customers.regions.customers.spend`
- **THEN** the save is rejected with the circular-definition error whose reference is the complete spelling `customers.regions.customers.spend`, with revisited model `customers`, hop `customers` leaving `regions`

#### Scenario: a to-one round trip is still circular
- **WHEN** two models are joined `one_to_one` in both orientations and one is saved with a derived column that walks to the other and back (`b.a.y` declared on `a`)
- **THEN** the save is rejected with the circular-definition error, not accepted as to-one

#### Scenario: a revisit takes precedence over an earlier fanning hop
- **WHEN** `orders` with a join declared `one_to_many` to `line_items` is saved with a derived column whose `sql` is `line_items.orders.amount`
- **THEN** the save is rejected with the circular-definition error, not the fanning error

#### Scenario: the engine's save door rejects the same definition identically
- **WHEN** the `regions.customers.spend` definition is saved through the engine's `save_dataset`
- **THEN** the save is rejected with the same circular-definition error, naming the same column, model, reference, revisited model, hop and remedy

#### Scenario: the engine's save door attributes a revisit inside a referenced column on another model to that column
- **WHEN** `customers.bad` (stored without save-time validation, `sql` `spend`, `filter` `regions.customers.spend > 0`) exists and `orders` is saved through the engine with a derived column whose `sql` is `customers.bad * 2`
- **THEN** the save is rejected with the circular-definition error naming column `bad` on model `customers` and reference `regions.customers.spend`, and its message says the reference is not a column of `customers` (never of `orders`)

#### Scenario: a known-but-unloaded intermediate model is skipped at save time
- **WHEN** `customers` is saved with a derived column whose `sql` is `regions.customers.spend` while `regions` is known to the datasource but cannot be loaded
- **THEN** the save succeeds with no circular error (the query-time door remains the check)

### Requirement: Unproven references are accepted with a save-time warning and a query-time backstop

When a derived `DatasetField.sql` / `DatasetField.filter` reference's path crosses a hop
that is neither provably many-to-one nor provably fanning — an undeclared hop,
or a hop whose only proof is that its reverse orientation covers the source's
unique key — the model save SHALL succeed and SHALL emit a warning naming the
column and the hop, once per column and hop however many of the column's
references cross it (a `sql` and a `filter` crossing the same hop warn once). Such a column is refused at query time by the input-safety
gate when it is aggregated as a column of its declaring model, and equally when
it ranks a `first`/`last` as the model's `default_time_dimension` (the permanent
backstop). A reference whose target model is not loaded or does not resolve SHALL be skipped at save time
(no error, no warning), leaving the query-time gate as the sole check; an ambiguous reference is rejected
(see "An ambiguous hop in a definition is rejected at save time").

#### Scenario: reverse-PK-covered undeclared hop warns and saves
- **WHEN** a model with an undeclared join whose reverse orientation covers the source's primary key is saved with a derived column referencing the target
- **THEN** the save succeeds and a warning names the column and the hop

#### Scenario: fully undeclared hop warns and saves
- **WHEN** a model with an undeclared join, provable in neither orientation, is saved with a derived column referencing the target
- **THEN** the save succeeds and a warning names the column and the hop

#### Scenario: sql and filter across the same unproven hop warn once
- **WHEN** a model with an undeclared join is saved with a column whose `sql` and `filter` both reference the join's target
- **THEN** the save succeeds and exactly one warning names the column and the hop, with no `sql`/`filter` label

#### Scenario: aggregating an unproven-hop column is still refused at query time
- **WHEN** a saved derived column across an unproven hop is aggregated as a column of its declaring model
- **THEN** the query fails closed with the input-safety error naming the hop and the cross-model remedy

#### Scenario: an unloaded target is skipped at save time
- **WHEN** a derived column references a target model that is not loaded at save time
- **THEN** the save succeeds with no error and no warning, and the query-time gate remains the only check

#### Scenario: a default_time_dimension across an unproven hop is refused when it ranks a first/last
- **WHEN** a model's `default_time_dimension` names a saved derived column across an unproven hop and a query selects `last(amount)` on that model with no explicit ranking column, temporal dimension or time dimension
- **THEN** the query fails closed with the input-safety error naming the column and the hop, exactly as the explicit `last(amount, <field>)` spelling does

### Requirement: A stored circular definition is refused at query time

A derived column whose definition revisits a model on its path and was stored
without save-time validation SHALL be refused whenever a query references it —
as an aggregate input from the declaring model or from a model reaching it over
a to-one hop, as a dimension, in a query filter, in raw-row mode, through
another derived column whose definition names it, and for a definition carried
in the column's `filter` — with the circular error naming the reference and the
revisited model, raised before any SQL executes and never with a value. The
query-typed spelling of the same path SHALL fail with the same error class. A
stored definition whose path reaches a model absent from the query's resolved
models SHALL be refused as unresolvable, never emitted verbatim.

#### Scenario: aggregated across a to-one hop
- **WHEN** `customers.revisit_spend` (stored with `sql` `regions.customers.spend`) is queried from `orders` as `sum(customers.revisit_spend)`
- **THEN** the query fails with the circular error naming reference `regions.customers.spend` and revisited model `customers`, and returns no rows

#### Scenario: aggregated on the declaring model
- **WHEN** the same column is queried from `customers` as `sum(revisit_spend)`
- **THEN** the query fails with the same circular error

#### Scenario: as a dimension, in a filter, and in raw-row mode
- **WHEN** the same column is used as a query dimension, in a query filter, or as a raw-row (`distinct_dimension_values=False`) dimension
- **THEN** each query fails with the same circular error before any SQL executes, never a `no such column` or schema-drift error and never the literal reference text as a value

#### Scenario: through a derived chain
- **WHEN** a derived column `chain` with `sql` `revisit_spend * 2` is aggregated
- **THEN** the query fails with the circular error naming reference `regions.customers.spend` and revisited model `customers`

#### Scenario: a filter-kind definition
- **WHEN** a stored column with `sql` `spend` and `filter` `regions.customers.spend > 0` is aggregated
- **THEN** the query fails with the same circular error

#### Scenario: the query-typed spelling fails with the same error class
- **WHEN** `sum(customers.regions.customers.spend)` is queried from `orders`
- **THEN** the query fails with the circular error, the same error class the stored definition raises, whose message names the circular join and the revisited model

#### Scenario: a path through an unresolved model is refused as unresolvable
- **WHEN** a stored definition's path walks into a model absent from the query's resolved models before it could revisit
- **THEN** the query fails with the unresolvable-join error naming that model, never emitting the reference verbatim

### Requirement: Revisits are frame-local
A revisit SHALL be judged within one definition alone — a derived column's `sql` or `filter`, a model
filter, a saved measure's formula — from its declaring model. A path typed in a query SHALL never be judged:
it is taken as written (`queries/references` › A written route is taken as written). Composing a definition onto a path SHALL never be a revisit: each occurrence of a model on
a composed path is a dataset of its own, identified by its path from the query root, and SHALL keep its own
join, type, format, home and time-dimension ownership. A definition whose own path revisits a model SHALL
still be refused with the circular error. A definition's references SHALL be read from its declaring model
whatever the spelling of the path it is composed onto, including a path whose last hop is spelled like a
relationship the definition names.

#### Scenario: A derived column composes across a cycle
- **WHEN** `orders` joins `customers` by the many-to-one edge `customer`, `customers` joins `orders` by the
  many-to-one edge `last_order`, `customers.last_amount` has `sql` `last_order.amount`, and a query rooted at
  `orders` selects the dimensions `id` and `customer.last_amount` over orders `11` and `12` of a customer whose
  latest order is `12` (amount `20`) and order `21` (amount `5`) of a customer whose latest order is `21`
- **THEN** the rows are `(11, 20)`, `(12, 20)` and `(21, 5)`, the latest order is joined as its own occurrence
  of `orders`, and `customer.last_amount` carries the type and format of `customers.last_amount`

#### Scenario: The same chain typed in one frame is refused
- **WHEN** the same query selects `customer.last_order.amount` instead
- **THEN** it runs and returns the same rows `(11, 20)`, `(12, 20)` and `(21, 5)` as `customer.last_amount`, the latest order joined as its own occurrence of `orders`

#### Scenario: Aggregating a composed derived column keeps its home
- **WHEN** the query aggregates `max(customer.last_amount)` grouped by `customer.name`
- **THEN** the aggregate is homed on `customers` and attributed per customer (`20` and `5`) with no broadcast
  warning

#### Scenario: Occurrences reached through different edges stay distinct
- **WHEN** `customers` also joins `orders` by a many-to-one edge `first_order` with
  `customers.first_amount` defined as `first_order.amount`, and a query rooted at `orders` selects the
  dimensions `amount`, `customer.first_amount` and `customer.last_amount`
- **THEN** the root, `customer.first_order` and `customer.last_order` are three occurrences of `orders`,
  each with its own join, and each value is read from its own occurrence

#### Scenario: A definition reads back into the population over the reverse hop
- **WHEN** `orders` joins `customers` by the many-to-one edge `customer`, customers `1`, `2` and `3` have
  credits `10`, `20` and `40`, customer `1` has three orders, customer `2` one and customer `3` none,
  `orders.ccred` is defined as `customer.credit`, and a query of population `customers` with
  `to_many_handling` `associate` aggregates `sum(customers.credit)` and, separately, `count(customers.*)` by
  `orders.ccred`
- **THEN** the sums are `(10, 10)`, `(20, 20)` and `(NULL, 40)`, the counts `(10, 1)`, `(20, 1)` and
  `(NULL, 1)`, and `customers` is joined a second time as its own occurrence behind the `orders` occurrence

#### Scenario: Reading back stays refused under error
- **WHEN** the same query sets `to_many_handling` to `error`
- **THEN** it fails with the association error, as before

#### Scenario: A same-named column of the owner is never read instead
- **WHEN** both datasets have a column `tier` — customers `gold`, `silver`, `bronze`, every order `o` — and
  `orders.ctier` is defined as `customer.tier`, and the query counts `count(customers.*)` by `orders.ctier`
  under `associate`
- **THEN** the rows are `(gold, 1)`, `(silver, 1)` and `(NULL, 1)`, never a row for `o`

#### Scenario: A derived field read back expands at its own occurrence
- **WHEN** `customers.utier` is defined as `upper(tier)`, `orders.cutier` as `customer.utier`, and the query
  counts `count(customers.*)` by `orders.cutier` under `associate`
- **THEN** the rows are `(GOLD, 1)`, `(SILVER, 1)` and `(NULL, 1)`

#### Scenario: A field filter reads back into the population
- **WHEN** `orders.rich` is the column `status` (every order `ok`) with the filter `customer.credit >= 20`, and
  the query counts `count(customers.*)` by `orders.rich` under `associate`
- **THEN** the rows are `(ok, 1)` and `(NULL, 2)`

#### Scenario: A definition naming its own dataset still reads its own row
- **WHEN** `orders.ustatus` is defined as `upper(orders.status)` and the query counts `count(customers.*)` by
  `orders.ustatus` under `associate`
- **THEN** the rows are `(OK, 2)` and `(NULL, 1)`

#### Scenario: The same field from its own dataset is unchanged
- **WHEN** a query of population `orders` counts `count(*)` by `ccred`
- **THEN** the rows are `(10, 3)` and `(20, 1)`

### Requirement: An ambiguous hop in a definition is rejected at save time
When a model is saved through the storage backend or through the engine, a reference in its own derived
`DatasetField.sql`, `DatasetField.filter` or model filters whose join path from the declaring model crosses a hop spanned
by two or more edges that the token does not disambiguate SHALL be rejected with an error naming the
column (or the model filter), its declaring model, the complete reference as spelled, and every candidate
edge, plus the remedy to spell the hop by an edge name. Ambiguity and revisits are judged in path order, and
both take precedence over a fanning verdict on the same path. The engine's save door and the storage door
SHALL reach the same verdict.

#### Scenario: An ambiguous derived reference is rejected at both doors
- **WHEN** `orders` declares two unnamed joins to `addresses` and is saved with a derived column `city`
  whose `sql` is `addresses.city`
- **THEN** the save is rejected, through the storage backend and through the engine alike, with the
  ambiguous-hop error naming `city`, `orders`, `addresses.city` and both candidate edges

#### Scenario: A revisit after an ambiguous hop is no longer missed
- **WHEN** a derived reference's path crosses an ambiguous hop before a hop that revisits a model
- **THEN** the save is rejected with the ambiguous-hop error, never accepted

#### Scenario: A named hop through the same pair saves
- **WHEN** the two `orders`→`addresses` edges are named `billing_address` and `shipping_address` and the
  derived column's `sql` is `billing_address.city`
- **THEN** the save succeeds

### Requirement: An edge-set change warns about the definitions it breaks
When a save changes a model's join edges relative to its stored version, every other model's derived
`DatasetField.sql`, `DatasetField.filter` and model filter in the datasource whose reference resolved before the save and
no longer resolves after it — because a hop became ambiguous or an edge it crossed was removed or renamed —
SHALL produce one warning naming that model, its column or model filter, the reference, the affected pair,
and the remedy. The save SHALL succeed. A save that does not change the model's join edges SHALL NOT
re-examine other models.

#### Scenario: A new parallel edge warns about a dependent derived column
- **WHEN** `shipments.city` has `sql` `orders.addresses.city` while `orders`↔`addresses` has one unnamed edge,
  and `orders` is then saved with a second unnamed join to `addresses`
- **THEN** the save succeeds with a warning naming `shipments`, `city`, `orders.addresses.city`, the pair
  `orders`↔`addresses` and the remedy to spell the hop by an edge name

#### Scenario: A removed edge warns about a dependent derived column
- **WHEN** `orders` is saved without its join to `addresses`
- **THEN** the save succeeds with a warning naming `shipments.city` as no longer resolvable

#### Scenario: An unchanged edge set re-examines nothing
- **WHEN** `orders` is saved with only a column change
- **THEN** no other model's definitions are re-examined and no dependent warning is raised
