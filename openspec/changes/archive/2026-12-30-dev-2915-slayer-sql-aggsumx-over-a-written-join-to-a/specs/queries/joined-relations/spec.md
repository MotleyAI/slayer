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
an equality that leaves a field of the key unequated SHALL pin nothing. This SHALL be the proof by which the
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
