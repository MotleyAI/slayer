## MODIFIED Requirements

### Requirement: A relation's columns are its fields and its measures
A dataset relation SHALL have one column per field and one measure column per dataset metric, of type `T
measure` where `T` is the metric's type; a query-backed dataset is such a relation, the view of Layer 2 §7.7, its
fields the columns of its final stage and its measure columns the metrics it declares
(`queries/query-backed-inline`). A model-scoped metric SHALL NOT be a column of any relation. A
subquery or CTE SHALL have one column per select item, named as `lang/result-names` names it; a select item
that carries or defines a measure SHALL be a measure column, and every other item a field. Under `slayer`, a column
of a CTE SHALL also be read by the name a later stage of a JSON query reads it by (`queries/references`), where the
CTE has no column of that name. Under `slayer`, unaliased select items of a CTE that share a column name SHALL each
be named as a later stage of a JSON query reads it (`queries/references`), so no two share a name. Otherwise, two
columns of one subquery with the same name SHALL make a reference to that name fail as ambiguous.

#### Scenario: A metric is a measure column
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno` runs
- **THEN** `deptno` resolves to the field and `sum_sal` to the measure column, and the rows are `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: An unknown column
- **WHEN** `SELECT nosuch FROM scott_model.emp` runs
- **THEN** it fails with a typed error naming `nosuch` and listing the relation's columns

#### Scenario: A view's measure column
- **WHEN** a query-backed dataset `clerks` holds the raw rows `empno`, `deptno`, `sal` of `emp` where `job = 'CLERK'` and declares the metric `clerk_sal` as `SUM(sal)`, and `SELECT deptno, AGG(clerk_sal) AS s FROM clerks GROUP BY deptno ORDER BY deptno` runs under each conformance
- **THEN** it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`

#### Scenario: A native-named CTE column
- **WHEN** `WITH s AS (SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp GROUP BY 1) SELECT s.deptno, s.sal_sum FROM s ORDER BY 1` runs under `slayer`, with no setting
- **THEN** it returns `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: Unaliased CTE items sharing a column name
- **WHEN** `orders` relates many-to-one to `customers`, and `WITH s AS (SELECT orders.id, customers.id FROM orders GROUP BY 1, 2) SELECT s.id, s.customers__id FROM s ORDER BY 1` runs under `slayer`
- **THEN** it returns the rows of the JSON stage list whose stage `s` has dimensions `orders.id` and `customers.id` and whose final query reads `s.id` and `s.customers__id`

### Requirement: Names in an expression resolve by one order
`FROM` SHALL *capture* a name: a dotted name whose head is, first match winning, a `FROM` alias, the name of a
relation of `FROM` that has no alias, or `<model>.<dataset>` naming a relation of `FROM`; and a bare name that is
the one column of `FROM`'s relations that has it. A captured name SHALL be read by SQL scope: a bare name as that
column; a dotted name from the relation its head names, what follows the head as a column of that relation when it
has one of that name, and otherwise, where `lang/conformance` allows, as a JSON query reads it from that relation
(`queries/references`). Every other name SHALL, where `lang/conformance` allows, be read as a JSON query reads it in
the position the expression converts to: a name the statement's query declares (a select alias, the JSON name of an
unaliased select item), a model-scoped metric, a dataset reached from the relation and a path from it, a
`<dataset>.*` row, a stage and its columns. In a `FROM` holding joins, a name headed by a reached dataset SHALL
return, be refused and be worded as Requirement: A path headed by a reached dataset is read from the one relation
that reaches it requires. The statement SHALL add no reading of its own to these and SHALL
refuse none of them. A name the JSON query refuses SHALL fail with the typed column error of this capability,
before any database is read. In a subquery, a name its own `FROM` does not capture SHALL be tried against each
enclosing query's `FROM`, nearest first, before it is read as a JSON query reads it.

A bare name that two columns of `FROM` have SHALL fail with a typed error naming the relations; a `USING` or
`NATURAL` key SHALL be one column, and the two columns it merges SHALL be read only qualified. An alias SHALL hide
its relation's own name in its own query: a dotted name headed by a hidden name is captured; it SHALL resolve to the
relation of that name in an enclosing query when one has it, and SHALL fail with the typed column error naming it
otherwise, under every conformance; it SHALL NOT be read as a JSON query reads it. In `ORDER BY`, a bare name SHALL resolve to a select alias first, then to a column; in
`GROUP BY`, to a column first, then to a select alias. A whole-number literal in `GROUP BY` or `ORDER BY` SHALL name
the select item at that 1-based position; one outside the select list SHALL fail with a typed error. No setting
SHALL change how a name is read.

#### Scenario: Alias, relation name and model-qualified name
- **WHEN** `SELECT e.deptno FROM scott_model.emp e`, `SELECT emp.deptno FROM scott_model.emp` and `SELECT scott_model.emp.deptno FROM scott_model.emp` run
- **THEN** each returns the fourteen `deptno` values

#### Scenario: An alias hides the relation name
- **WHEN** `SELECT emp.deptno FROM scott_model.emp e` runs under `ossie`
- **THEN** it fails with a typed error naming `emp`

#### Scenario: A hidden name read from the enclosing query
- **WHEN** `SELECT name FROM customers WHERE EXISTS (SELECT 1 FROM customers c2 WHERE c2.id = customers.id AND c2.tier = 'gold') ORDER BY name` runs over the list model
- **THEN** `customers.id` reads the enclosing query's row, and it returns `Ann`, `Cy`

#### Scenario: A hidden name no enclosing query has
- **WHEN** `SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM customers c2 WHERE customers.id = orders.customer_id)` runs
- **THEN** it fails with the typed error naming `customers`

#### Scenario: A hidden relation name is refused, never passed on
- **WHEN** `orders` relates many-to-one to `customers`, and `SELECT customers.name FROM orders o JOIN customers c ON c.id = o.customer_id`, `SELECT orders.amount FROM orders o JOIN customers c ON c.id = o.customer_id` and `SELECT orders.amount FROM orders o` run under `slayer`, with the database sealed
- **THEN** each fails with the typed column error saying `customers`, or `orders`, is named by its alias here, although the JSON query over the same joined population reads `customers.name` as the path from `o`; and `SELECT c.name FROM` the first join runs

#### Scenario: A column two relations have
- **WHEN** `SELECT deptno FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno` runs
- **THEN** it fails with the typed error naming `deptno`, `e` and `d`

#### Scenario: A column one relation has
- **WHEN** `SELECT dname, AGG(emp_count) AS n FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY dname ORDER BY dname` runs
- **THEN** `dname` resolves to `d.dname` and `emp_count` to `e`'s measure, and the rows are `(ACCOUNTING, 3)`, `(RESEARCH, 5)`, `(SALES, 6)`

#### Scenario: Ordinals and aliases as keys
- **WHEN** `SELECT EXTRACT(YEAR FROM hiredate) AS hire_year, AGG(emp_count) AS emp_count FROM scott_model.emp GROUP BY 1 ORDER BY hire_year` runs
- **THEN** it returns `(1980, 1)`, `(1981, 10)`, `(1982, 1)`, `(1987, 2)` in that order

#### Scenario: An ordinal outside the select list
- **WHEN** `SELECT deptno FROM scott_model.emp ORDER BY 3` runs
- **THEN** it fails with the typed error naming the ordinal

#### Scenario: A select alias equal to a field name
- **WHEN** `SELECT sal * 2 AS sal FROM scott_model.emp WHERE sal > 2900 ORDER BY sal` runs
- **THEN** `WHERE` reads the field `sal` and `ORDER BY` the alias, and the rows are `5950.00`, `6000.00`, `6000.00`, `10000.00`

#### Scenario: A select alias in HAVING and WHERE
- **WHEN** `SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 HAVING total > 9000 ORDER BY 1` and the same with `WHERE total > 9000` in place of the `HAVING` run under `slayer`
- **THEN** each returns `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: A row count and a reached dataset
- **WHEN** `SELECT dept.dname, count(emp.*) AS n FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns `(ACCOUNTING, 3)`, `(RESEARCH, 5)`, `(SALES, 6)`

#### Scenario: Every reference a JSON query reads
- **WHEN** for each kind of reference `queries/references` lets a JSON query read (a path over a relationship declared on either side, a route that returns to a dataset, a head quoted in another case, a name the query declares written with its dataset, a stage column by an earlier spelling of its name, a model-scoped metric inside an aggregate), a statement whose `FROM` is that query's population holds the same text in the same position
- **THEN** it converts to the JSON query holding that text unchanged, and returns its rows

#### Scenario: An alias captures only the head
- **WHEN** `SELECT o.status, sum(o.amount) FROM orders o WHERE o.amount_sum > 100 GROUP BY 1` runs under `slayer`, `amount_sum` being no column of `orders`
- **THEN** it returns the rows of the JSON query with population `orders` aliased `o`, that dimension and metric, and the filter `o.amount_sum > 100`

#### Scenario: A column wins over a name the query declares
- **WHEN** `orders` has the field `amount` and `SELECT status, sum(discount) AS amount FROM orders WHERE amount > 3 GROUP BY 1` runs under each conformance that accepts it
- **THEN** `WHERE` reads the field `orders.amount`, as SQL does

#### Scenario: A name nothing reads
- **WHEN** `SELECT status, nosuch.thing FROM orders` and `SELECT status FROM orders WHERE nope > 1` run, and the database is sealed
- **THEN** each fails with the typed column error naming the name as written, and nothing reaches the database

#### Scenario: A correlated name is tried before it is passed through
- **WHEN** `SELECT d.deptno, (SELECT COUNT(*) FROM scott_model.emp x WHERE x.deptno = d.deptno) AS n FROM scott_model.dept d ORDER BY 1` runs
- **THEN** `d.deptno` in the subquery reads the enclosing relation, and the rows are `(10, 3)`, `(20, 5)`, `(30, 6)`, `(40, 0)`

#### Scenario: ossie reads captured names only
- **WHEN** each statement of this requirement's scenarios that reads a name `FROM` does not capture runs under `ossie`
- **THEN** each fails with the typed error of `lang/conformance` › ossie accepts Layer 2 queries only, and every statement the Ossie Layer 2 suites accept returns what it returned before this change

### Requirement: A list field's value member reads its elements
Under the `slayer` conformance, `<list>.value` in a statement, where `<list>` resolves to a list field of a relation in
scope as an unqualified column reference would and names no alias, relation or column first, SHALL read the list's
elements with the meaning the dataset-qualified `<relation>.<list>.value` has: the native element path, which never
repeats a row of its relation. It SHALL be read in every clause where the qualified form is read, in a CTE and in a
subquery, and SHALL return what the qualified form returns. A statement the native path refuses SHALL be refused as the
qualified form is, its fix naming `CROSS JOIN UNNEST(<list>) AS <element>` where the refusal is for repeating rows.
In the argument of a plain aggregate it is a path, and SHALL be refused as one (`lang/measures` › A plain
aggregate over a path is refused).
Under `ossie` it SHALL be refused as every path into a field is. Every SQL door SHALL read it alike.

#### Scenario: Grouped by the element
- **WHEN** `customers` holds `tags` as `[a, b]`, `[b]`, `[c, c]`, `[]` and NULL, and `SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns `(a, 1)`, `(b, 2)`, `(c, 1)`, as `SELECT customers.tags.value AS tag, …` does, each count a count of customers

#### Scenario: The UNNEST form counts elements
- **WHEN** over the same rows `SELECT e AS tag, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns `(a, 1)`, `(b, 2)`, `(c, 2)`, as before this change

#### Scenario: In WHERE and in an aggregate
- **WHEN** over the same rows `SELECT name FROM customers WHERE tags.value = 'b' ORDER BY 1`, `SELECT COUNT(tags.value) AS n FROM customers` and `SELECT AGG(COUNT(tags.value)) AS n FROM customers` run
- **THEN** the first returns the two customers holding `b`; the second fails as its qualified form does, its fix naming `AGG(COUNT(tags.value))` and `CROSS JOIN UNNEST(tags)`; and the third returns `5`

#### Scenario: A row-level read is refused with the UNNEST fix
- **WHEN** `SELECT name, tags.value AS tag FROM customers` runs
- **THEN** it fails as `SELECT name, customers.tags.value AS tag FROM customers` does, its fix naming `CROSS JOIN UNNEST(tags)`, and names no query object's key and no minted name

#### Scenario: Beside a written UNNEST of the same list
- **WHEN** `SELECT tags.value AS tag, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1` runs
- **THEN** it returns what the same statement with `customers.tags.value` returns

#### Scenario: A name that resolves first
- **WHEN** a statement reads `tags.value` where `tags` is a relation alias, a CTE or a select alias in scope
- **THEN** it resolves as before this change

#### Scenario: In a CTE and a subquery
- **WHEN** `WITH t AS (SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1) SELECT tag FROM t` and a statement whose `FROM` subquery groups by `tags.value` run
- **THEN** each returns what its form with `customers.tags.value` returns

#### Scenario: Refused under ossie
- **WHEN** `SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs under `ossie`
- **THEN** it fails with the typed conformance refusal the qualified form gets

## ADDED Requirements

### Requirement: A select alias is read anywhere in its SELECT
Under `slayer`, a bare name that no column of `FROM` has and that a select item of the same `SELECT` gives as its
alias SHALL read that item in every clause: another select item (one written before or after it), `WHERE`,
`GROUP BY`, `HAVING`, `QUALIFY`, `ORDER BY`, and a window's `PARTITION BY`, `PARTITION BY EXCLUDING` and `ORDER BY`.
An item SHALL NOT read its own alias. Items whose aliases read one another in a cycle SHALL fail before any
database is read, as a JSON query's do.

#### Scenario: An alias in another select item
- **WHEN** `SELECT sum(sal) AS total, total / 2 AS half FROM scott_model.emp` and `SELECT total / 2 AS half, sum(sal) AS total FROM scott_model.emp` run under `slayer`
- **THEN** each returns `total = 29025.00` and `half = 14512.50`

#### Scenario: An alias in a transform and a dimension
- **WHEN** a statement selects `date_trunc('month', orders.created_at)`, `sum(orders.amount) AS total` and `cumsum(total) AS running`, and another selects `upper(orders.status) AS us` and `us || '-x' AS usx`
- **THEN** each returns the rows of the JSON query whose entries hold those texts and aliases

#### Scenario: An alias in a window's partition
- **WHEN** over the list fixtures' `customers`, `SELECT length(name) AS size, COUNT(*) AS n, SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING size) AS t FROM customers GROUP BY 1 ORDER BY 1` and the same statement with `PARTITION BY EXCLUDING length(name)` run under `slayer`
- **THEN** both return the same rows

#### Scenario: Aliases in a cycle
- **WHEN** `SELECT b + 1 AS a, a * 2 AS b FROM scott_model.emp` runs under `slayer`
- **THEN** it fails before any database is read, naming the chain

### Requirement: A CTE is a dataset of its statement
Under `slayer`, a CTE SHALL be read, for the rest of its statement, as the stage a JSON query list holds under that
name (`queries/multi-stage`): a path SHALL follow the relationships that stage inherits, from the CTE as a
relation of `FROM` (`s.customers.region`), from a dataset it reaches (`customers.region` with `FROM s`), and to a
CTE that is not in `FROM` from a relation that reaches it (`per_customer.revenue` with `FROM customers`). A
relationship a stage does not inherit SHALL be refused as the JSON query refuses it.

#### Scenario: A path from a CTE
- **WHEN** `orders` relates many-to-one to `customers`, and `WITH s AS (SELECT customer_id, SUM(amount) AS revenue FROM orders GROUP BY 1) SELECT customers.region, SUM(s.revenue) AS r FROM s GROUP BY 1 ORDER BY 1` and the same statement reading `s.customers.region` run under `slayer`
- **THEN** each returns the rows of the JSON stage list with stage `s` (population `orders`, dimension `orders.customer_id`, metric `sum(orders.amount)` aliased `revenue`) and a final query over `s` with dimension `customers.region` and metric `sum(s.revenue)`

#### Scenario: A CTE reached from FROM
- **WHEN** the same CTE is named `per_customer` and `SELECT region, AGG(MAX(per_customer.revenue)) AS top FROM customers GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns the rows of the JSON stage list whose final query has population `customers`, dimension `customers.region` and metric `max(per_customer.revenue)`

#### Scenario: ossie keeps a CTE a relation of columns
- **WHEN** the first statement runs under `ossie`
- **THEN** it fails with the typed error naming `customers.region`
