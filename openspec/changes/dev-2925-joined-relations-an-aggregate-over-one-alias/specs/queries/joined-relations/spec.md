## MODIFIED Requirements

### Requirement: A field of an alias is determined by that alias
A dimension, filter or order key reading fields of one alias SHALL be determined by that alias: a metric or
aggregation through the same alias SHALL be attributed to it with no `associated` warning, its result rows adding up
to the ungrouped value, and SHALL run under `to_many_handling: "error"`.

A set of aliases SHALL **pin** an alias `b` when the joined relation provably holds at most one row of `b` per
combination of their rows: when a join condition equates, as a top-level conjunct, every field of a primary key,
unique key or key unique by construction of `b` with a value of those aliases; when `b` is a stage of at most one
row by construction; or when one of them is an unnest operand of a list of `b`. Pinning SHALL be transitive: aliases
pin what the aliases they pin, together with them, pin. A condition under `or`, a comparison other than equality and
an equality that leaves a field of the key unequated SHALL pin nothing. A condition SHALL NOT pin `b` through an alias
that an outer join may null-pad on a row where it keeps `b`, unless that join null-pads every alias the aggregation
reads on that row. A pin SHALL be **trusted** when every key it rests on is unique by construction or enforced by the
database, a stage of at most one row and an unnest operand's parent counting as such. This SHALL be the proof by which the
`repeated_rows` warning decides that a join repeats no row of an alias (An aggregation over rows a join may have
repeated is warned).

A dimension, filter or order key reading fields of an alias that the aliases an aggregation reads pin SHALL be
determined by those aliases' rows: the aggregation SHALL carry no `associated` warning for it, SHALL run under
`to_many_handling: "error"`, and SHALL be typed, wherever its home's determination of a key is asked (its grain, its
default ranking key, a partition key, a nested aggregation's grain), as the same aggregation is over a field reached
by a declared to-one relationship. Its rows SHALL be those association returns: each of its home rows counted once in
each result row it is associated with, whatever other alias repeats them. One reading fields of an alias they do not
pin SHALL keep associating, with its warning, and SHALL be refused under `"error"`.

#### Scenario: A metric by its own alias's field
- **WHEN** the `inner` self-join selects `m.sum_sal`, `m.emp_count` and `sum(m.sal)` by `m.job`, ordered by `m.job`, under the default mode and under `to_many_handling: "error"`
- **THEN** each returns `(ANALYST, 6000.00, 2, 6000.00)`, `(MANAGER, 8275.00, 3, 8275.00)`, `(PRESIDENT, 5000.00, 1, 5000.00)` with no warning

#### Scenario: A metric by another alias's field
- **WHEN** the `inner` self-join selects `m.sum_sal` by `e.job`
- **THEN** under the default mode it returns its rows with an `associated` warning naming `e.job`, and under `to_many_handling: "error"` it fails with the typed error naming `e.job`: `e.mgr = m.empno` equates no key of `e`, so `m` does not pin `e`

#### Scenario: A stage keyed by the join key
- **WHEN** the shop statement `WITH f AS (SELECT customer_id, MIN(created_at) AS fd FROM orders WHERE customer_id IS NOT NULL GROUP BY customer_id) SELECT DATE_TRUNC('quarter', f.fd) AS q, AGG(SUM(o.amount)) AS revenue FROM orders o JOIN f ON o.customer_id = f.customer_id GROUP BY 1` runs, and the same statement with `SUM(o.amount)`
- **THEN** each returns `(2024-01-01, 315.50)`, `(2024-04-01, 210.00)` with no warning, and the first runs under `to_many_handling: "error"`

#### Scenario: A dataset pinned by its primary key
- **WHEN** `orders o` is `left`-joined to `customers c` on `o.customer_id = c.id`, selecting `AGG(SUM(o.amount))` and `AGG(o.revenue)` by `c.region`, ordered by `c.region`, under the default mode and under `to_many_handling: "error"`, as a SLayer SQL statement and as a query object
- **THEN** each returns `(APAC, 210.00, 210.00)`, `(EU, 247.50, 247.50)`, `(US, 68.00, 68.00)`, `(NULL, 33.00, 33.00)` with no warning: the rows `orders` grouped by `customers.region` returns

#### Scenario: Right and full joins
- **WHEN** the join of `A dataset pinned by its primary key` is written `right` and `full`, selecting `AGG(SUM(o.amount))` by `c.region`
- **THEN** each returns its rows with no `associated` warning

#### Scenario: An unmatched home row
- **WHEN** `orders o` is `left`-joined to the stage `f` of `A stage keyed by the join key`, selecting `AGG(SUM(o.amount))` by `f.fd`
- **THEN** it returns one row per customer's first order date and `(NULL, 33.00)` for the order with no customer, with no warning

#### Scenario: Another alias repeats the home's rows
- **WHEN** `orders o` is joined to `f` as in `A stage keyed by the join key` and to `orders o2` on `o2.customer_id = o.customer_id`, selecting `AGG(SUM(o.amount))` by `f.fd`, and separately `SUM(o.amount)` by `f.fd`
- **THEN** the first returns `115.50`, `132.00`, `68.00` and `210.00` in date order with no `associated` warning, each order counted once, and the second carries a `repeated_rows` warning naming alias `o`

#### Scenario: Pinned through another alias
- **WHEN** `emp e` is `inner`-joined to `emp m` on `e.mgr = m.empno` and to `dept d` on `m.deptno = d.deptno`, selecting `AGG(SUM(e.sal))` by `d.dname`
- **THEN** its rows add up to `24025.00` with no warning: `e` pins `m`, and `m` pins `d`

#### Scenario: Joint rows pin an alias
- **WHEN** the join of `Pinned through another alias` selects `AGG(SUM(e.sal + 0 * m.sal))` by `d.dname`
- **THEN** its rows add up to `24025.00` with no warning

#### Scenario: A further condition beside the key equality
- **WHEN** `orders o` is `left`-joined to `customers c` on `o.customer_id = c.id AND c.tier = 'gold'`, selecting `AGG(SUM(o.amount))` by `c.region`
- **THEN** it returns its rows, adding up to `558.50`, with no warning

#### Scenario: A filter on the joined relation
- **WHEN** the statement of `A dataset pinned by its primary key` adds `WHERE c.region = 'EU'`, under `to_many_handling: "error"`
- **THEN** it returns `(EU, 247.50, 247.50)` with no warning

#### Scenario: Conditions that pin nothing
- **WHEN** `orders o` is joined to `customers c` on `o.customer_id = c.id OR c.tier = 'gold'`, and separately to `orders o2` on `o2.customer_id = o.customer_id`, each selecting `AGG(SUM(o.amount))` by a field of the other alias
- **THEN** each returns its rows with an `associated` warning naming that field, and fails under `to_many_handling: "error"`

#### Scenario: A one-row stage and an unnested list
- **WHEN** a stage of one row by construction is `cross`-joined to `orders o` and `AGG(SUM(o.amount))` is grouped by the stage's column; and a list field of a dataset alias `d` is unnested as `u` and an aggregation over `u.value` is grouped by a field of `d`
- **THEN** each returns its rows with no `associated` warning

#### Scenario: Ranked, nested and partitioned aggregations
- **WHEN** the join of `A dataset pinned by its primary key` selects, by `c.region`, each of `AGG(LAST(o.amount))`, `AGG(LAST(o.amount, o.created_at))` and `AGG(AVG(SUM(o.amount) PER (o.status)))`, by `o.status` `AGG(SUM(SUM(o.amount) PER (c.region)))`, and by `o.status` and `c.region` `AGG(SUM(o.amount, partition_by=c.region))`, under the default mode and under `to_many_handling: "error"`
- **THEN** each returns the rows and warnings of the same aggregation over `orders` reading `customers.region` through the declared relationship: `(APAC, 210.00)`, `(EU, 120.00)`, `(US, 8.00)`, `(NULL, 33.00)` for each `LAST`, and `(APAC, 210.00)`, `(EU, 123.75)`, `(US, 34.00)`, `(NULL, 33.00)` for the nested average, with no `associated` warning

#### Scenario: A pin through an alias an outer join pads
- **WHEN** `orders o` is `cross`-joined to `customers c` and `left`-joined to `orders o2` on `o2.id = o.id AND c.id = o2.customer_id`, selecting `AGG(SUM(o.amount))` by `c.region`, and separately `SUM(o.amount)` by `c.region`; and the same with the last join `inner`
- **THEN** with the `left` join the first returns `(APAC, 558.50)`, `(EU, 558.50)`, `(US, 558.50)` with an `associated` warning naming `c.region` and fails under `to_many_handling: "error"`, and the second carries a `repeated_rows` warning naming alias `o`: the join keeps every customer beside every order where `o2` is padded, so `o` does not pin `c`; with the `inner` join the first returns `(APAC, 210.00)`, `(EU, 247.50)`, `(US, 68.00)` with no warning

## ADDED Requirements

### Requirement: An aggregation whose aliases' trusted pins reach every alias is computed over the joined rows
An aggregation homed on one alias, or on the joint rows of several, whose aliases reach every alias of the joined
relation through trusted pins (A field of an alias is determined by that alias), transitively, SHALL be computed over
the joined relation's rows on which its aliases are present: one alias not null-padded, several not all null-padded.
Its rows, its warnings and its outcome under each `to_many_handling` mode SHALL be those of the same query whose pins
are not trusted: a null-padded row of its aliases counts for nothing, a result row with none of their rows takes the
aggregation's empty value, field filters restrict it jointly, and adding or removing it changes no row. This SHALL
hold for every aggregation: plain, distinct, ranked, windowed, partitioned, custom, a dataset metric, and the inner
aggregation of a nested one. A field of its alias SHALL be read as the joined relation's column, and a path past its
alias as a dimension reads that path. Each aggregation SHALL be judged alone. A source measure, an aggregation whose
aliases' trusted pins do not reach every alias, one homed past an alias and one through an alias a stage carries
SHALL be computed as before.

A statement SHALL read only the relations its result needs: the distinct rows of an alias SHALL be read only when
some aggregation, dimension or filter of the statement is computed through them, and an alias's row identity SHALL be
computed only when something the statement reads needs it, a raw-row stage needing every identity it carries. A
statement all of whose aggregations are computed over the joined rows, reading only their aliases' own fields, SHALL
read the joined relation once, with no alias's distinct rows and no row identity.

In the scenarios, a key is **enforced** when its dataset records it in `enforced_keys`; the shop's `customers.id` is
enforced in the trusted catalog and only declared in the untrusted one.

#### Scenario: A stage keyed by the join key
- **WHEN** the statement of `A stage keyed by the join key` (A field of an alias is determined by that alias) runs with `AGG(SUM(o.amount))`
- **THEN** it returns `(2024-01-01, 315.50)`, `(2024-04-01, 210.00)` with no warning, and its SQL reads the joined relation once, with no alias's distinct rows and no row identity

#### Scenario: An enforced key and a declared one return the same rows
- **WHEN** `orders o` is `left`-joined to `customers c` on `o.customer_id = c.id`, selecting `AGG(SUM(o.amount))` and `AGG(o.revenue)` by `c.region`, on the trusted catalog and on the untrusted one, under the default mode and under `to_many_handling: "error"`
- **THEN** each returns `(APAC, 210.00, 210.00)`, `(EU, 247.50, 247.50)`, `(US, 68.00, 68.00)`, `(NULL, 33.00, 33.00)` with no warning; only the trusted catalog's SQL reads no alias's distinct rows

#### Scenario: Every aggregation kind
- **WHEN** the join of `An enforced key and a declared one return the same rows` selects, by `c.region`, each of `AGG(COUNT(o.id))`, `AGG(AVG(o.amount))`, `AGG(MIN(o.amount))`, `AGG(MAX(o.amount))`, `AGG(COUNT(DISTINCT o.status))`, `AGG(LAST(o.amount))`, `AGG(LAST(o.amount, o.created_at))`, `AGG(o.order_count)`, a windowed sum of `o.amount`, a custom aggregation of `o.amount`, `AGG(AVG(SUM(o.amount) PER (o.status)))`, and by `o.status` and `c.region` `AGG(SUM(o.amount, partition_by=c.region))`, on both catalogs
- **THEN** each returns on the trusted catalog the rows and warnings it returns on the untrusted one

#### Scenario: Each source of trust
- **WHEN** an aggregation over `o` is grouped by a field of an alias pinned by: an enforced key; a grouped stage's grain; a stage of one row by construction; a raw-row stage's key derived from an enforced key; and, for an aggregation over an unnested list's elements, by a field of the list's dataset
- **THEN** each is computed over the joined rows and returns the rows the same query returns with an untrusted pin, or, where no untrusted twin exists, the rows `A field of an alias is determined by that alias` states

#### Scenario: Each join type
- **WHEN** the join of `An enforced key and a declared one return the same rows` is written `inner`, `left`, `right` and `full`, selecting `AGG(SUM(o.amount))` and `AGG(o.order_count)` by `c.region`, on both catalogs
- **THEN** each returns on the trusted catalog the rows it returns on the untrusted one; the `right` join returns `(APAC, 210.00, 1)`, `(EU, 247.50, 4)`, `(US, 68.00, 2)`: a customer's row with no order counts no order

#### Scenario: A result row with none of the alias's rows
- **WHEN** `customers c` is `left`-joined to `orders o` on `o.customer_id = c.id AND o.status = 'void'`, selecting `AGG(o.order_count)` and `AGG(SUM(o.amount))` by `c.region`, on both catalogs
- **THEN** a region with no such order returns `0` and `NULL`, on both

#### Scenario: Joint rows and a transitive pin
- **WHEN** `emp e` is `inner`-joined to `emp m` on `e.mgr = m.empno` and to `dept d` on `m.deptno = d.deptno`, with `emp.empno` and `dept.deptno` enforced, selecting `AGG(SUM(e.sal))` and `AGG(SUM(e.sal + 0 * m.sal))` by `d.dname`
- **THEN** each column adds up to `24025.00` with no warning, as with the keys only declared, and the SQL reads no alias's distinct rows and no joint rows

#### Scenario: A filter on another alias
- **WHEN** the join of `An enforced key and a declared one return the same rows` adds `WHERE c.region = 'EU'`, on both catalogs
- **THEN** each returns `(EU, 247.50, 247.50)`

#### Scenario: A path past the alias
- **WHEN** the shop's `orders` declares a many-to-one relationship to `customers`, and the same join selects `AGG(MAX(o.customers.region))` and a custom aggregation whose parameter reads `o.customers.tier`, by `c.region`, on both catalogs
- **THEN** each returns on the trusted catalog the rows it returns on the untrusted one

#### Scenario: A dimension past another alias across a fanning hop
- **WHEN** `customers` declares a one-to-many relationship to `orders`, and the same join selects `AGG(SUM(o.amount))` by `c.orders.status`, on both catalogs
- **THEN** each returns the same rows with an `associated` warning naming `c.orders.status`

#### Scenario: One aggregation lowers and one does not
- **WHEN** `orders o` is `inner`-joined to `customers c` on `o.customer_id = c.id`, with `customers.id` enforced, selecting `AGG(SUM(o.amount))` and `AGG(c.customer_count)` by `o.status`
- **THEN** it returns the rows the untrusted catalog returns, `c.customer_count` carrying its `associated` warning; the SQL reads the distinct rows of `c` and not those of `o`

#### Scenario: Pins that are not trusted, or do not reach every alias
- **WHEN** the join of `An enforced key and a declared one return the same rows` runs on the untrusted catalog; and `orders o` is joined to the stage `f` of `A stage keyed by the join key` and to `orders o2` on `o2.customer_id = o.customer_id`, selecting `AGG(SUM(o.amount))` by `f.fd`
- **THEN** each returns the rows it returns today, and its SQL reads the distinct rows of `o`

#### Scenario: A source measure
- **WHEN** a dataset whose source defines a measure is joined as alias `a` to an alias its enforced key pins, and the query selects that measure through `a`
- **THEN** it returns the rows it returns today and is not computed over the joined rows

#### Scenario: A raw-row stage carrying an alias
- **WHEN** a raw-row stage lists columns of `orders o` joined to `customers c` on `o.customer_id = c.id`, and the next query selects a metric of `o` through the stage
- **THEN** it returns the rows it returns today: the stage's SQL computes the identity of `o`

#### Scenario: An operand with no primary key
- **WHEN** a dataset with no `primary_key` is joined as the only alias an aggregation reads to a stage of one row by construction, and the query selects its `count(*)` metric through that alias
- **THEN** it returns the count of its rows, equal rows each counted once, and its SQL computes no row identity

#### Scenario: One joined relation read by two aggregations
- **WHEN** a statement selects two aggregations over `o` of the same joined relation, one computed over the joined rows and one through the distinct rows of `o`
- **THEN** the joined relation appears once in its SQL, with the identity of `o`
