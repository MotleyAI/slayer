## MODIFIED Requirements

### Requirement: A composite by base

A `base` composite SHALL name a base member and MAY list further members, each joined from the base or from another
member (`from`) by pairs of fields (`on`), with `type` `left` (the default) or `inner`, and the `cardinality` and
`trusted` settings a stored relationship takes. The members SHALL form a tree under the base. The base MAY be any
dataset: table-backed, query-backed or a composite. The base's rows SHALL be told apart by the first key no two of them
share: its primary key, else, for a query-backed base whose last stage groups, its grouping columns as the dataset
names them, NULL counting as one value, whether the dataset holds them as its primary key or as a unique key, and, for
a composite base, its key fields that flatten such columns of its own base, else a
unique key none of whose fields can be NULL. These relationships
SHALL belong to the composite alone: no stored relationship SHALL take part in a read through it, and no stored
dataset SHALL gain a relationship from it.

#### Scenario: A two-hop tree
- **WHEN** `order_desk` is saved
- **THEN** it saves with `customers` joined from `orders` and `regions` joined from `customers`

#### Scenario: The same dataset twice
- **WHEN** a `base` composite over `orders` lists `customers` as `buyer` on `customer_id` and as `payer` on `payer_id`
- **THEN** it saves with two members

#### Scenario: A base told apart by a unique key
- **WHEN** a `base` composite's base dataset declares no primary key and the unique key `customer_id`, a field that
  cannot be NULL
- **THEN** it saves, and a query through it reads one row per row of the base

#### Scenario: A grouped base with a NULL group
- **WHEN** a `base` composite's base is a query-backed dataset grouping `orders` by `customer_id`, one order having no
  customer
- **THEN** it saves, and a query through it reads each group, the NULL group included, with its fields

#### Scenario: A base grouped by an unaliased expression
- **WHEN** a `base` composite's base is a query-backed dataset grouping `orders` by `customer_id` (aliased) and by
  `payer_id + 0` (unaliased), with `sum` of `amount` as `total`
- **THEN** it saves, and a query through it reads the four groups with totals 100, 50, 70 and 5, the group with no
  customer included

#### Scenario: A grain written in another case
- **WHEN** a `base` composite's base is a query-backed dataset grouping `orders` by `orders.CUSTOMER_ID`, with `sum` of
  `amount` as `total`
- **THEN** it saves, and a query through it reads `(1, 150)`, `(2, 70)` and `(NULL, 5)`

#### Scenario: The base's own dataset as a member
- **WHEN** a `base` composite over `customers` lists `customers` again as `referrer` on `region_id` = `id`
- **THEN** it saves, and a query through it reads each customer with its `referrer`'s fields

#### Scenario: A composite as the base
- **WHEN** `people`, a `base` composite over `customers` that flattens it and declares `primary_key: [id]`, is the base
  of a composite listing `regions` on `region_id` = `id`
- **THEN** it saves, and a query through it reads `(Ann, North)`, `(Bob, South)`, `(Cy, North)`

#### Scenario: A composite base keyed on a grouped grain
- **WHEN** `b`, a `base` composite that flattens a query-backed dataset grouping `orders` by `customer_id` and declares
  `primary_key: [customer_id]`, is the base of composite `c`
- **THEN** a query through `c` reads `b`'s NULL group with its total 5, as a query through `b` does

#### Scenario: A join written in another case
- **WHEN** a `base` composite joins `regions` on `REGION_ID` = `ID`, from a plain base or from a composite base
- **THEN** it saves, and a query through it reads the same rows as the join written `region_id` = `id`

#### Scenario: The stored dataset is unchanged
- **WHEN** `order_desk` is saved and `orders` is inspected
- **THEN** `orders` shows only its stored relationships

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
no column of the composite's rows (a key part, a shared relationship, or a field of a `base` composite's base); the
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
