# models/composite-datasets Specification

## Purpose
The composite dataset: a dataset defined over member datasets instead of a table or a saved query — what it may
declare, what a save refuses, how it stays valid, who may see it, how it is stored and where it is shown.

Scenarios use the **composite shop**, datasource `shop`:

- `profiles(id, plan)`, primary key `id`: `(1, pro)`, `(2, free)`, `(3, pro)`.
- `acquisition(customer_id, channel)`, unique key `customer_id`: `(2, ads)`, `(3, seo)`, `(4, ads)`.
- `delivery(customer_id, zone)`, unique key `customer_id`: `(1, north)`, `(5, south)`.
- `regions(id, name)`, primary key `id`: `(1, North)`, `(2, South)`.
- `customers(id, name, tier, region_id)`, primary key `id`, many-to-one to `regions`: `(1, Ann, gold, 1)`,
  `(2, Bob, silver, 2)`, `(3, Cy, gold, 1)`.
- `orders(id, customer_id, payer_id, amount, order_date)`, primary key `id`, many-to-one to `customers` on
  `customer_id`, metric `revenue` = `sum(amount)`: `(10, 1, 2, 100, 2025-01-05)`, `(11, 1, 1, 50, 2025-02-10)`,
  `(12, 2, 2, 70, 2025-02-11)`, `(13, NULL, 3, 5, 2025-03-01)`.
- `returns(id, customer_id, amount, return_date, processed_at)`, primary key `id`, `default_time_dimension`
  `return_date`, many-to-one to `customers`, metric `return_amount` = `sum(amount)`:
  `(20, 1, 30, 2025-01-20, 2025-02-02)`, `(21, 3, 10, 2025-04-03, 2025-04-04)`.
- `events(id, amount, event_ts, event_date)`, primary key `id`, `event_date` a `Date` field defined as
  `CAST(event_ts AS DATE)`: `(30, 1, 2025-01-07 10:00)`, `(31, 2, 2025-05-01 09:00)`.

and these composites:

- `customer`: `key: [id]`; members `profiles` on `id`, `acquisition` on `customer_id`, `delivery` on `customer_id`;
  fields `plan` = `profiles.plan`, `channel` = `acquisition.channel`, `zone` = `delivery.zone`.
- `sales`: `shared` = `date` (time) and `customer` (to `customers`); members `orders` (`date: order_date`,
  `customer: customer_id`), `returns` (`date: processed_at`, `customer: customer_id`), `events` (`date: event_date`).
- `order_desk`: `base: orders`; members `customers` (on `customer_id` = `id`, `inner`) and `regions` (from
  `customers`, on `region_id` = `id`).

## Requirements

### Requirement: A dataset has exactly one of three source modes

A dataset SHALL carry exactly one of `source`, `source_queries` and `composite`. A dataset carrying none, or more than
one, SHALL be refused at construction with a typed error naming the modes given. A `composite` SHALL carry `members`
and exactly one of `key`, `shared`, `base` and `relation`; any other combination, and any key the composite does not
read, SHALL be refused naming it. A composite dataset SHALL belong to one datasource and share that datasource's one
dataset namespace.

#### Scenario: A composite beside a table source
- **WHEN** a dataset is constructed with both `source: public.orders` and a `composite`
- **THEN** construction fails with a typed error naming `source` and `composite`

#### Scenario: Two row definitions
- **WHEN** a `composite` carries both `key` and `base`
- **THEN** construction fails naming `key` and `base`

#### Scenario: An unknown key
- **WHEN** a `composite` carries `rows: stacked`
- **THEN** construction fails naming `rows`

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

### Requirement: A composite by shared relationships

A `shared` composite SHALL list one or more shared relationships and members that bind them (`on`). A shared
relationship with `to` SHALL target a dataset of the datasource, a composite included; a member SHALL bind it to
expressions giving the target's primary key, in order, or to the name of one of its own stored relationships to that
target. A shared relationship without `to` SHALL be a value. A binding SHALL be a row-level Mode B expression over
the member's fields and to-one paths. A member MAY leave a shared relationship unbound. At most one shared
relationship SHALL be marked `time`; it SHALL be a value, each member binding it SHALL bind a field that is an axis
candidate (`queries/time-spine`), and it SHALL be the composite's `default_time_dimension`. Each shared relationship
SHALL be a name of the composite.

#### Scenario: The sales surface
- **WHEN** `sales` is saved
- **THEN** it saves, `inspect` shows `date` as its time field bound to `orders.order_date`, `returns.processed_at` and
  `events.event_date`, and `customer` bound by `orders` and `returns` and unbound by `events`

#### Scenario: A binding by relationship name
- **WHEN** a member of a `shared` composite binds `customer` as `{relationship: customers}` and its dataset declares
  that relationship to `customers`
- **THEN** it saves and reads the same rows as binding `customer_id`

#### Scenario: One dataset under two aliases
- **WHEN** a `shared` composite lists `returns` twice, as `returned` binding `date: return_date` and as `processed`
  binding `date: processed_at`
- **THEN** it saves with two members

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

### Requirement: A composite by joined relation

A `relation` composite SHALL carry the joined-relation object a query's `population` accepts
(`queries/joined-relations`), read and refused by the same rules. Its members SHALL be that relation's aliases; a
`members` entry SHALL name an alias and only set what it exposes.

#### Scenario: A range join
- **WHEN** a composite over the scott model declares `relation` as `emp e` `inner`-joined to `salgrade s` on
  `e.sal BETWEEN s.losal AND s.hisal`
- **THEN** it saves with members `e` and `s`

#### Scenario: A malformed join
- **WHEN** its join carries neither `on`, `using` nor `natural`
- **THEN** construction fails with the typed error a query's joined population gets

### Requirement: Members expose fields and metrics by reference

A member SHALL be a dataset of the composite's datasource, a composite included, under an `alias` that defaults to
the dataset's name and is unique in the composite. A member SHALL expose the fields and metrics its `fields` and
`metrics` lists select: a name, `'*'` for all, `'!name'` to leave one out; each list SHALL default to `['*']`. An
exposed field or metric SHALL be the member's own: its definition, type, label, description, format and `hidden` flag
SHALL be read from the member each time, never copied. `flatten: true` SHALL also give each exposed field and metric
a name on the composite; `flatten: {prefix: <text>}` SHALL prefix those names. A composite's own field SHALL be a
row-level Mode B expression over its members' fields, its shared relationships and its key parts; a composite's own
metric SHALL read like a dataset metric (`models/column-definitions`), a bare name naming a field or metric of the
composite. A definition for a database's own dialect SHALL be refused in a composite's fields, metrics, bindings and
filters. A composite's own fields, metrics and filters MAY hold `{var}` placeholders, bound as in any Mode B expression
from the query's variables, then the composite's `query_variables`; a placeholder with no value SHALL fail as an
undefined variable does.

#### Scenario: A star minus one
- **WHEN** a composite lists member `customers` with `fields: ['*', '!tier']`
- **THEN** `inspect` lists `id`, `name` and `region_id` under `customers` and not `tier`

#### Scenario: Flattened with a prefix
- **WHEN** `sales` lists `orders` with `metrics: [revenue]` and `flatten: {prefix: orders_}`
- **THEN** `sales` has the metric `orders_revenue`

#### Scenario: A member edit is seen
- **WHEN** the description of `orders.revenue` is edited and `sales` is inspected without being saved again
- **THEN** `inspect` of `sales` shows the new description

#### Scenario: A dialect definition
- **WHEN** a composite field carries an expression entry for one database's dialect
- **THEN** the save is refused naming the field

#### Scenario: A member named like its composite
- **WHEN** composite `orders` over base `orders_view` aliases it `orders` and a query selects `sum(orders.orders.amount)`
- **THEN** it returns 225

#### Scenario: A filter with a variable
- **WHEN** `order_desk` carries the filter `customers.tier = '{tier}'` and `count(order_desk.*)` is queried with
  variables `{"tier": "gold"}`
- **THEN** it returns 2, and without the variable the query fails naming `tier`

### Requirement: A composite's keys come from its rows

A `key` composite's primary key SHALL be its key parts. Any other composite MAY declare `primary_key` and
`unique_keys` over its own names; a save SHALL refuse a key its rows do not determine, naming the key.

#### Scenario: A base composite's key
- **WHEN** `order_desk` exposes `orders.id` as its own field `id` and declares `primary_key: [id]`
- **THEN** it saves

#### Scenario: A key the rows do not determine
- **WHEN** `sales` declares `primary_key: [date]`
- **THEN** the save is refused naming `date`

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

### Requirement: Stored composites stay valid

An explicit change that would make a stored composite fail the save rules SHALL be refused, naming the composite and
each problem: deleting a member dataset, removing or renaming a field or metric it binds, joins on or exposes by name,
adding one whose name then collides in it, and any other save of a member that does so. A save of several datasets
together — a semantic-model document, an import — SHALL be judged on the state it leaves, whatever order its parts are
written in. A change that follows the database (ingest, applying schema drift) SHALL apply and warn; the composite
SHALL then be listed and inspected as unresolved, with its problems, until it is saved again, and every read through
it SHALL fail with a typed error naming it and its problems. Deleting a composite SHALL be allowed whatever it
reads; while another stored composite reads it, the delete SHALL be refused as a member's is.

#### Scenario: Deleting a member
- **WHEN** `delivery` is deleted while `customer` is stored
- **THEN** the delete is refused naming `customer`

#### Scenario: Removing a bound field
- **WHEN** `returns` is edited to drop `processed_at`
- **THEN** the edit is refused naming `sales` and `processed_at`

#### Scenario: A new field that collides
- **WHEN** a composite flattens `orders` and `returns` with `fields: ['*']`, their names being distinct, and `returns`
  is edited to add a field named like one of `orders`'
- **THEN** the edit is refused naming the composite and the name

#### Scenario: A document holding both
- **WHEN** a semantic-model document declaring `profiles`, `acquisition`, `delivery` and `customer` is saved, with
  `customer` written before its members
- **THEN** it saves

#### Scenario: Drift removes a column
- **WHEN** schema drift drops `returns.processed_at` and is applied
- **THEN** it applies with a warning naming `sales`, `inspect` of `sales` shows it unresolved with that problem, and a
  query through `sales` fails with the typed error naming `sales` and `processed_at`

### Requirement: A composite is hidden with anything it reads

Through an access-filtered store a caller SHALL see a composite only when they see the composite itself and every
dataset it reads: its members, its shared relationships' targets, and what those read in turn. Otherwise it SHALL read
as deleted, and no listing, error, warning, plan or SQL SHALL name the hidden dataset. A composite's own `access_tags`
and `hidden` SHALL work as on any dataset. The members' dataset filters and the session's row-level policies SHALL
apply to every read of them through a composite.

#### Scenario: A hidden member
- **WHEN** `delivery` carries an access tag the caller lacks
- **THEN** `customer` is absent from the caller's listings, and a query naming it fails as for an unknown dataset

#### Scenario: A hidden member of a nested composite
- **WHEN** `sales` targets `customer` with its `customer` shared relationship and the caller cannot see `delivery`
- **THEN** `sales` is absent from the caller's listings

#### Scenario: A row policy on a member
- **WHEN** a session policy admits only `orders` rows of customer 1 and `count(sales.orders.*)` is queried
- **THEN** it returns 2

### Requirement: A composite is stored as written

A standalone composite SHALL be stored with its `composite` definition as saved, and SHALL load to an equal dataset. In
a semantic-model document its definition SHALL be held in the dataset's `SLAYER` entry, its core `source` being its
name, as a query-backed dataset's is, and its core fields its own names; on load the entry SHALL define the dataset while the core content is unchanged,
and a hand-edited core SHALL win with the load warning other `SLAYER` entries give (`models/semantic-model-documents`).
A document holding a composite SHALL stay Ossie-valid. A dataset stored before this change SHALL load unchanged, with
no migration.

#### Scenario: Round trip as a file
- **WHEN** `sales` is saved, the store is reopened and `sales` is loaded
- **THEN** the loaded dataset equals the saved one

#### Scenario: Round trip in a document
- **WHEN** a semantic-model document holding `customer` and its members is saved and loaded
- **THEN** `customer` loads as a `key` composite with the same members, and the document validates against the Ossie
  schema

#### Scenario: A hand-edited core
- **WHEN** the core `source` of `customer` in the stored document is edited by hand
- **THEN** `customer` loads from the core as an SQL-backed dataset, with a load warning naming it

### Requirement: Every dataset interface takes and shows a composite

MCP `create_dataset` and `edit_dataset`, REST, the CLI and the Python client SHALL accept a `composite` and return the
save's refusals and warnings. `inspect` SHALL show a composite's row definition, each member with its binding or join
and what it exposes, its resolved fields and metrics with their types, and its problems when unresolved.
`datasets_summary` SHALL mark a composite. Search SHALL index a composite's own names and its members' exposed names.
The SQL catalog, the BI facade and GraphQL SHALL list a composite as a table whose columns are its own fields.
`recommend_population` SHALL treat a composite as a dataset. No listing, search result or suggestion SHALL offer a
path through a composite that the composite does not reach.

#### Scenario: Created over MCP
- **WHEN** `create_dataset` is called with the `customer` definition
- **THEN** it is stored, and `inspect` returns its key, members and fields

#### Scenario: Created over REST and the CLI
- **WHEN** the same definition is posted to the REST dataset route, and saved with the CLI's dataset create command
- **THEN** each stores the same dataset, and each refuses the unbound-key-part definition with the same problems

#### Scenario: Listed as a table
- **WHEN** the SQL catalog is listed
- **THEN** `customer` appears with columns `id`, `plan`, `channel` and `zone`

#### Scenario: No suggestion past the boundary
- **WHEN** `recommend_population` is asked for `order_desk.customers.name` and `regions.name` with `regions` removed
  from `order_desk`
- **THEN** no returned path reads `regions` through `order_desk`

### Requirement: A complete member is checked against the data

`validate_datasets` SHALL report, for each `key` composite with a `complete` member, the number of key tuples another
member holds that the complete member lacks, with up to five samples, as a finding of its own kind. The finding SHALL
report only: it SHALL change no model, and `--force-clean` SHALL not act on it.

A completeness query that fails SHALL be reported as that composite's finding with the error, and SHALL not drop the
datasource's other findings.

#### Scenario: A member holds a key the complete member lacks
- **WHEN** `customer` marks `profiles` complete and `validate_datasets` runs
- **THEN** it reports 2 missing keys for `customer`, with samples `4` and `5`

#### Scenario: A complete member that is complete
- **WHEN** `acquisition` and `delivery` hold only customers 1 to 3
- **THEN** no such finding is reported

#### Scenario: A completeness check that fails
- **WHEN** `customer` marks `profiles` complete, the `delivery` table is dropped and `validate_datasets` runs
- **THEN** it reports `customer` as a broken dependent of `delivery`, and its completeness check as not checked, with
  the database's error

### Requirement: Drift reports a composite as a dependent

A composite SHALL have no live object of its own to compare. When schema drift removes a dataset or field a composite
reads, the drift report SHALL list the composite as a broken dependent of it.

#### Scenario: A dropped member table
- **WHEN** the `delivery` table is dropped and drift is checked
- **THEN** the report lists `customer` as a broken dependent of `delivery`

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
