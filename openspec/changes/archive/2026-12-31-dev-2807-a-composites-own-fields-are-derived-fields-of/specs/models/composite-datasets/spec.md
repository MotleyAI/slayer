## ADDED Requirements

### Requirement: A field that reads only a composite's rows is a column of them

The columns of a composite's rows SHALL be its key parts, its shared relationships, and each own or flattened field
whose expression reads nothing but such columns and, in a `base` composite, fields of its base member. Every other
own or flattened field reads a member and SHALL be no column of the rows. A column of the rows MAY be a relationship
key, from the composite and onto it, and MAY be named by `primary_key` and `unique_keys`, judged by
`models/join-keys` as any dataset's field is.

#### Scenario: A base field
- **WHEN** `order_desk` declares `payer` = `orders.payer_id` and a relationship `paid_by` to `customers` from `payer`,
  and is queried for `sum(order_desk.orders.amount)` by `order_desk.paid_by.name`
- **THEN** it saves, and the query returns `(Ann, 50)`, `(Bob, 170)`

#### Scenario: An expression over a base field
- **WHEN** `order_desk` declares `payer_key` = `orders.payer_id + 0` and the relationship from `payer_key`
- **THEN** it saves, and the same query returns the same rows

#### Scenario: An expression over a key part
- **WHEN** `customer` declares `id_copy` = `id + 0` and a relationship to `regions` from `id_copy`
- **THEN** it saves, and `count(customer.*)` by `customer.regions.name` returns `(North, 1)`, `(South, 1)`, `(NULL, 3)`

#### Scenario: A field over another column of the rows
- **WHEN** `order_desk` declares `payer` = `orders.payer_id` and `payer_again` = `payer`, and keys the relationship on
  `payer_again`
- **THEN** it saves

#### Scenario: A field across a joined member
- **WHEN** `order_desk` declares `region` = `customers.region_id` and a relationship `home` to `regions` from `region`
- **THEN** the save is refused naming `home` and `region`

### Requirement: A composite's own fields bind variables as any field's

A `{var}` placeholder in a composite's own field SHALL bind by `queries/variables` › A field's portable expression
binds variables, the composite's `query_variables` being its defaults. A composite holding such a field with no
default SHALL save, as one holding such a metric or filter does.

#### Scenario: Two composites default one variable differently
- **WHEN** composites `payee` and `payer`, each `customer` under that name with the field `tagged` =
  `profiles.plan || '{k}'`, default `k` to `-a` and to `-b`, `orders` relates to them on `customer_id` and on
  `payer_id`, and a query on `orders` filtered to order 10 selects `orders.payee.tagged` and `orders.payer.tagged`
- **THEN** it returns `(pro-a, free-b)`, and with `variables: {k: -z}` it returns `(pro-z, free-z)`

#### Scenario: No default
- **WHEN** `order_desk` declares `scaled` = `orders.amount * {k}` with no default and is saved, then queried for
  `sum(order_desk.scaled)` with no `k`, and for `count(order_desk.*)`
- **THEN** the save succeeds, the first query fails with the undefined-variable error naming `k`, and the second
  returns 3

### Requirement: A composite's own field takes its definition's type unless it states another

An own field of a composite that states no `datatype` SHALL take the type its definition evaluates to. A field with no
`datatype` is stored as `String`, so a stated `String` is not kept apart from none. A composite whose own field states
`String` while its definition evaluates to a known type other than `String` SHALL be refused when it is saved through
the engine, with an error naming the field, `String` and the type its definition evaluates to. A stated type other
than `String` SHALL be kept.

#### Scenario: No stated type
- **WHEN** `order_desk` declares `doubled` = `orders.amount * 2` with no `datatype`
- **THEN** it saves, and `sum(order_desk.doubled)` returns 440

#### Scenario: String stated over a number
- **WHEN** `order_desk` declares `amt` = `orders.amount` with `datatype: String`
- **THEN** the save is refused naming `amt`, `String` and `Decimal`, and no composite is stored

#### Scenario: String stated over a string
- **WHEN** `order_desk` declares `tier` = `customers.tier` with `datatype: String`
- **THEN** it saves, and `tier` has the same type before and after a reload

#### Scenario: Another type stated
- **WHEN** `order_desk` declares `amt` = `orders.amount` with `datatype: Float`
- **THEN** it saves, and `amt` is `Float` before and after a reload

## MODIFIED Requirements

### Requirement: A composite that every read would fail is refused when saved

Saving a composite SHALL be refused, with every problem listed, when any of these holds: a member names no dataset of
the datasource; two members share an alias; a member's alias equals the name of a relationship its dataset declares,
or, for a composite member, the name of one of its members or of a relationship declared on it; composites contain
each other, directly or through others; a `key` member leaves a key part unbound; more than one member is `complete`;
a composite field reads a member that is provably to-many from the composite; a shared relationship's `to` names no
dataset; a binding's count or type does not fit the target's primary key; a binding by relationship names no
relationship of the member to the target; a `time` binding is not an axis candidate; two shared relationships are
`time`; a `base` member's `from` names no member; a `base`
join's `on` names a field its side does not have, or, on a side that is a composite, a name that is no column of
that composite's rows; a `base` join's `type` is neither `left` nor `inner`; a `base`
composite's base has no key no two of its rows share; an exposure
entry names no field or metric of its member; two names of the composite collide; an expression does not parse, or
reads a name the composite does not reach; a composite field has no home dataset; a filter reads what not every row of
the composite has (`queries/composite-datasets` › A composite's filters decide its rows); a relationship declared on
the composite targets no dataset of the datasource, keys on a target field the target lacks, or keys on a name that is
no column of the composite's rows (› A field that reads only a composite's rows is a column of them); the
composite declares `enforced_keys`, `enforced_not_null` or `range_keys`. A
composite field reading a
member across a hop not provably to-one SHALL save with the warning a derived field gets (`models/column-definitions`).

#### Scenario: An unbound key part
- **WHEN** `customer`'s member `delivery` carries no `on` entry for `id`
- **THEN** the save is refused naming `delivery` and `id`

#### Scenario: A containment cycle
- **WHEN** composite `a` lists composite `b` as a member and `b` is saved listing `a`
- **THEN** the save of `b` is refused naming `a` and `b`

#### Scenario: A field over a to-many member
- **WHEN** `customer` gains member `orders` on `customer_id` and the field `last_amount` = `orders.amount`
- **THEN** the save is refused naming `last_amount` and `orders`

#### Scenario: A time binding that is no time field
- **WHEN** `sales` binds `date` for `events` to `amount`
- **THEN** the save is refused naming `events`, `date` and `amount`

#### Scenario: A collision from flattening
- **WHEN** `sales` flattens both `orders` and `returns`, which each expose a field `amount`, with no prefix
- **THEN** the save is refused naming `amount`, `orders` and `returns`

#### Scenario: Several problems at once
- **WHEN** a composite has an unknown member and two members sharing an alias
- **THEN** the refusal lists both

#### Scenario: A relationship keyed on a member's field
- **WHEN** `customer` declares a relationship to `regions` from its own field `plan`
- **THEN** the save is refused naming the relationship and `plan`, and suggesting a key part

#### Scenario: A join from a composite's name that is no column of its rows
- **WHEN** a `base` composite over `customer` lists a member joined on `customer`'s name `plan`
- **THEN** the save is refused naming the member and `plan`

#### Scenario: A composite declaring range keys
- **WHEN** `customer` is saved with a `range_keys` entry
- **THEN** the save is refused naming `range_keys`

#### Scenario: A base without a key
- **WHEN** a `base` composite's base dataset declares no primary key, and only a unique key whose field can be NULL
- **THEN** the save is refused naming the base
