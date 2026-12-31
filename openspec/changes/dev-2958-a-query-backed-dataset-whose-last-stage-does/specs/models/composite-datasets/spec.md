## MODIFIED Requirements

### Requirement: A composite by key

A `key` composite SHALL list one or more key parts and members that each bind every key part to one of their own
fields (`on`). The key parts SHALL be fields of the composite and its primary key. At most one member SHALL be marked
`complete`. A member that is a composite SHALL bind each key part to an expression over the columns of that
composite's rows. A member whose bound fields cover one of its own keys SHALL be to-one from the composite; any
other member SHALL be to-many.

#### Scenario: The customer entity
- **WHEN** `customer` is saved
- **THEN** it saves, `inspect` shows the field `id` as its primary key and the fields `plan`, `channel` and `zone`, and
  each of its three members as to-one

#### Scenario: A member keyed by an ungrouped backing query
- **WHEN** `cell_totals` is a query-backed dataset whose last stage selects `c.month`, `c.region`, `c.target` and `coalesce(t.amount, 0) AS amount` from `cells c` (primary key `[month, region]`) `left`-joined to a stage grouping `sales` by `month` and `region`, and a `key` composite on `[month, region]` lists it as a member binding both, with the field `amount` reading it
- **THEN** it saves with that member to-one, and a query through it reads one row per cell with `amount` 12, 0 and 1

#### Scenario: A member that is not unique on the key
- **WHEN** `orders` is added to `customer` as a member on `customer_id`
- **THEN** it saves, and `inspect` shows `orders` as to-many

### Requirement: A composite by base

A `base` composite SHALL name a base member and MAY list further members, each joined from the base or from another
member (`from`) by pairs of fields (`on`), with `type` `left` (the default) or `inner`, and the `cardinality` and
`trusted` settings a stored relationship takes. The members SHALL form a tree under the base. The base MAY be any
dataset: table-backed, query-backed or a composite. The base's rows SHALL be told apart by the first key no two of them
share: its primary key, else, for a query-backed base whose last stage groups, its grouping columns as the dataset
names them, NULL counting as one value, whether the dataset holds them as its primary key or as a unique key, and, for
a composite base, its key fields that flatten such columns of its own base, else, for a
query-backed base whose last stage does not group, the first key that stage derives
(`models/join-cardinality` › Stage outputs carry their provable uniqueness), NULL counting as one value, else a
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

#### Scenario: A base whose last stage does not group
- **WHEN** a `base` composite's base is the query-backed dataset `cell_totals`, whose last stage selects `c.month`, `c.region`, `c.target` and `coalesce(t.amount, 0) AS amount` from `cells c` (primary key `[month, region]`) `left`-joined to a stage grouping `sales` by `month` and `region`
- **THEN** it saves, and a query through it reads one row per cell with `amount` 12, 0 and 1

#### Scenario: An ungrouped base with a null-padded key part
- **WHEN** a `base` composite's base is a query-backed dataset selecting `o.id AS order_id`, `l.id AS line_id` and `l.qty` from `orders o` `left`-joined to `lines l` on `l.order_id = o.id`, one order having no line
- **THEN** it saves, and a query through it reads each row of the base, the order with no line included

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
