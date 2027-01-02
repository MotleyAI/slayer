# lang/relations Specification

## Purpose
How a SLayer SQL statement names a relation, which columns a relation has, and how a name in an expression
resolves to a column, a relation or a relationship path.

## Requirements

### Requirement: A relation is a dataset named through its semantic model
In `FROM`, a relation name SHALL be `<model>.<dataset>`, `<datasource>.<dataset>` or the bare `<dataset>`, each part
an identifier or a double-quoted identifier. `<model>` SHALL be the name of the semantic model holding the dataset, the
datasource model included, and SHALL never be read as a relationship path. The datasource model, named as the
datasource, SHALL hold every dataset of the datasource that no semantic model declares; where a semantic model has
that name, those datasets SHALL be named through it beside the datasets it declares, and its model-scoped metrics
SHALL apply to them as to its own. `<datasource>` SHALL name every dataset of that datasource, the built-in time spine
included, as the ids `search` and `inspect` show do; it SHALL qualify the relation's columns as written
(`query.emp.sum_sal` over `FROM query.emp`), and a dataset read through it SHALL be the same relation, with the same
model-scoped metrics, as through its model. Where a semantic model has the name a datasource has, the model SHALL be
read first: a dataset the model holds SHALL be read through the model, and only a dataset it does not hold SHALL be
read through the datasource; a datasource name covering datasets of several datasources SHALL be narrowed as a
native query's `population` is. The datasource names SHALL NOT be listed as schemas by any discovery surface
(`facade/discovery`). A bare name SHALL resolve as a native query's `population` does. A name matching no dataset, a
`<model>` or `<datasource>` that does not hold the dataset, and a bare name matching datasets of several models with
no rule choosing one SHALL each fail with a typed error naming the name and the candidates. A semantic model's own
name SHALL NOT be a relation. A CTE name SHALL shadow a dataset of the same bare name for the rest of the statement.
These names SHALL resolve alike through every SQL door: MCP, REST, the CLI, the Python client, the Postgres wire and
Flight SQL.

#### Scenario: Two-part and bare names
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp` and `SELECT AGG(emp_count) AS n FROM emp` run on the scott model
- **THEN** both return the one row `n = 14`

#### Scenario: Quoted parts
- **WHEN** `SELECT AGG(emp_count) AS n FROM "scott_model"."emp"` runs
- **THEN** it returns `n = 14`

#### Scenario: Unknown relation and wrong model
- **WHEN** `SELECT 1 AS x FROM scott_model.nosuch` and `SELECT 1 AS x FROM other_model.emp` run
- **THEN** each fails with the typed error naming the name; the first lists the model's datasets

#### Scenario: A semantic model is not a relation
- **WHEN** `SELECT AGG(sum_sal) AS sum_sal FROM scott_model` runs
- **THEN** it fails with the typed error naming `scott_model`, before any database is read

#### Scenario: A CTE shadows a dataset
- **WHEN** `WITH emp AS (SELECT deptno FROM scott_model.dept) SELECT deptno FROM emp` runs
- **THEN** it returns the four department numbers, read from the CTE

#### Scenario: A standalone dataset beside a model named like its datasource
- **WHEN** datasource `sales` holds a semantic model `sales` declaring `orders`, a dataset `returns` is then saved with no semantic model, and `SELECT COUNT(*) AS n FROM sales.returns`, `SELECT COUNT(*) AS n FROM returns` and `SELECT COUNT(*) AS n FROM sales.orders` run
- **THEN** each returns its dataset's count; `returns` is a member of `sales` (its datasource model), so a model-scoped metric of `sales` applies to it as to `orders`

#### Scenario: The datasource names a model's dataset
- **WHEN** the scott model's datasource is `query` and `SELECT AGG(query.emp.sum_sal) AS s FROM query.emp`, `SELECT AGG(emp_count) AS n FROM "query"."emp"` and `DESCRIBE query.emp` run through MCP, REST, the CLI, the Python client, the Postgres wire and Flight SQL
- **THEN** on every door the first returns `s = 29025`, the second `n = 14`, and the third the fields, measures and relationships `DESCRIBE scott_model.emp` lists

#### Scenario: The time spine through its datasource
- **WHEN** `SELECT date_trunc('year', timestamp) AS y FROM query.time_spine WHERE timestamp >= DATE '1981-01-01' AND timestamp < DATE '1983-01-01' GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns the years 1981 and 1982, as the same statement over `time_spine` does

#### Scenario: A model named like another datasource
- **WHEN** datasource `query` holds the scott datasets, datasource `other` holds a semantic model named `query` declaring a dataset `orders`, and `SELECT AGG(emp_count) AS n FROM query.emp` and `SELECT COUNT(*) AS n FROM query.orders` run, each with no `data_source` and with `data_source="query"`
- **THEN** with no `data_source` the first returns `n = 14` through datasource `query` and the second counts `other`'s `orders` through the model; with `data_source="query"` the first returns `n = 14` and the second fails with the typed error naming `query.orders`

#### Scenario: Datasource names are not listed
- **WHEN** a Postgres-wire client reads `information_schema.schemata` and a Flight SQL client lists the schemas of the scott store
- **THEN** each lists `scott_model` and neither lists `query`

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

### Requirement: FROM joins relations
A `FROM` holding joins SHALL be the joined relation of `queries/joined-relations` › A population may be a joined
relation, each operand a dataset relation, a CTE or a subquery under its alias, with SQL's rows
(`queries/joined-relations` › A joined relation's rows are SQL's rows). A relation without an alias SHALL be named by
its dataset or CTE name; two relations of one `FROM` with the same name SHALL fail with a typed error naming it. `ON`
SHALL read the relations to its left and its own. `USING (k, …)` SHALL join on the equality of each `k` of the two
sides, and `NATURAL` on every column name both sides share; each such `k` SHALL then be one column of the joined
relation, read unqualified, holding the left side's value for `INNER` and `LEFT`, the right side's for `RIGHT`, and the
first non-NULL of the two for `FULL`, while each side's own `k` stays readable qualified. A relation's columns SHALL be
readable through `<alias>.*` and, with `*`, every relation's columns in `FROM` order, each `USING` or `NATURAL` key once.

#### Scenario: A join of two datasets
- **WHEN** `SELECT d.dname, AGG(e.sum_sal) AS sum_sal, AGG(e.emp_count) AS emp_count FROM scott_model.emp AS e JOIN scott_model.dept AS d ON e.deptno = d.deptno GROUP BY d.dname ORDER BY d.dname` runs
- **THEN** it returns `(ACCOUNTING, 8750.00, 3)`, `(RESEARCH, 10875.00, 5)`, `(SALES, 9400.00, 6)`

#### Scenario: USING merges its key
- **WHEN** `SELECT deptno, AGG(e.emp_count) AS n FROM scott_model.dept d LEFT JOIN scott_model.emp e USING (deptno) GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 3)`, `(20, 5)`, `(30, 6)`, `(40, 0)`

#### Scenario: NATURAL with no shared field
- **WHEN** `SELECT b.sal FROM (SELECT sum_sal FROM scott_model.emp) t NATURAL JOIN (SELECT 2 AS sal) b LIMIT 1` runs
- **THEN** it returns the one row `2`: `t`'s only column is a measure, which is no join key, so the join is a product

#### Scenario: Two relations with one name
- **WHEN** `SELECT 1 AS x FROM scott_model.emp JOIN scott_model.emp ON emp.mgr = emp.empno` runs
- **THEN** it fails with the typed error naming `emp`

### Requirement: UNNEST reads a list's elements or a relationship's rows as a joined operand
`UNNEST(<path>) [AS] alias [(column)]` SHALL be read as a join operand of `CROSS JOIN`, `[INNER] JOIN … ON` and
`LEFT [OUTER] JOIN … ON`, and as the `FROM` of a subquery, `<path>` reading a row of a relation to its left or of an
enclosing query, resolved as any column reference is: a column of a relation in scope, a path from an alias or a
relation name, or a path headed by a reached dataset (Requirement: A path headed by a reached dataset is read from the
one relation that reaches it). Each hop of the path SHALL be spelled by its relationship's name or by the name of the
dataset it reaches, as in an expression; a hop two relationships of its dataset match SHALL fail as ambiguous, listing
each. Its rows SHALL be, for each such row:
- for a relationship path, of any cardinality, the rows of the dataset the path reaches (`queries/joined-relations` ›
  An unnest operand reads a path's rows per row of an earlier alias);
- for a list field, its list child's rows (`queries/list-children`): one per non-NULL element, repeats kept.

The statement's rows SHALL be SQL's rows: `CROSS JOIN` and `JOIN … ON` drop a row with no operand rows, `LEFT JOIN …
ON TRUE` keeps it null-padded; `COUNT(*)` SHALL count the joined rows, and `AGG` of a relation's measure SHALL count
each of that relation's rows once per group (`lang/measures` › AGG over a join counts each source row of its relation
once). A list operand SHALL have one column, the element, named by `column`, else by `alias`; a relationship
operand's columns SHALL be its dataset's fields and measures. Each of these SHALL fail with a typed error naming the
construct or the path, before any database is read: `UNNEST` of a field that is no list; a path that no relation to its
left or enclosing query begins or reaches; a path whose hop or last segment names nothing, the last segment guessed
among the columns of the dataset the path reaches before it and no guess made from the path as a whole; a column list
on a relationship operand, or of more than one column; `RIGHT` or `FULL JOIN
UNNEST`; and, as not supported yet, `UNNEST` with several arguments, `WITH ORDINALITY`, and `UNNEST` of a literal.
Under `ossie`, `UNNEST` SHALL be refused as an extension.

#### Scenario: A list's elements
- **WHEN** a dataset `customers` (primary key `id`, metric `customer_count = COUNT(*)`) holds the list field `tags` with `[a, b]` for customer 1, `[b, b, NULL]` for 2, `[]` for 3 and `NULL` for 4, and `SELECT tag, COUNT(*) AS n, AGG(c.customer_count) AS k FROM customers c CROSS JOIN UNNEST(c.tags) AS u(tag) GROUP BY tag ORDER BY tag` runs, on every Tier-1 database that runs lists
- **THEN** it returns `(a, 1, 1)`, `(b, 3, 2)`

#### Scenario: LEFT JOIN keeps a row with no elements
- **WHEN** the same statement joins `LEFT JOIN UNNEST(c.tags) AS u(tag) ON TRUE` and orders `NULLS LAST`
- **THEN** it returns `(a, 1, 1)`, `(b, 3, 2)`, `(NULL, 2, 2)`

#### Scenario: A bare list name and no column alias
- **WHEN** `SELECT COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS u WHERE u = 'b'` runs
- **THEN** it returns `3`

#### Scenario: A relationship's rows
- **WHEN** the shop model declares a one-to-many relationship `orders` from `customers` to `orders` on `id = customer_id`, and `SELECT c.region, COUNT(*) AS n, AGG(o.revenue) AS rev, AGG(c.customer_count) AS k FROM customers c CROSS JOIN UNNEST(c.orders) AS o GROUP BY c.region ORDER BY c.region` runs, on every Tier-1 database
- **THEN** it returns `(APAC, 1, 210.0, 1)`, `(EU, 4, 247.5, 2)`, `(US, 2, 68.0, 1)`

#### Scenario: In a correlated subquery
- **WHEN** `SELECT c.id FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.orders) AS o WHERE o.status = 'open') ORDER BY c.id` runs
- **THEN** it returns `3`, `4`

#### Scenario: A condition on the operand
- **WHEN** `SELECT c.id, COUNT(*) AS n FROM customers c JOIN UNNEST(c.orders) AS o ON o.status = 'paid' GROUP BY c.id ORDER BY c.id` runs
- **THEN** it returns `(1, 2)`, `(2, 1)`, `(3, 1)`

#### Scenario: Refused forms
- **WHEN** statements read `UNNEST(c.region)`, `UNNEST(x.tags)` with no relation `x`, `UNNEST(c.orders) AS o(a)`, `UNNEST(c.tags) AS u(a, b)`, `RIGHT JOIN UNNEST(c.tags) AS u ON TRUE`, `UNNEST(c.tags, c.tags)`, `UNNEST(c.tags) WITH ORDINALITY AS u(t, n)` and `UNNEST(['a', 'b']) AS u`
- **THEN** each fails with the typed error naming the construct, before any database is read

#### Scenario: A list of a reached dataset
- **WHEN** `SELECT e AS tag, COUNT(*) AS n, SUM(amount) AS s FROM orders CROSS JOIN UNNEST(customers.tags) AS e GROUP BY 1 ORDER BY 1` runs over the list model of Requirement: A path headed by a reached dataset is read from the one relation that reaches it
- **THEN** it returns `(a, 1, 10.0)`, `(b, 2, 30.0)`, as `UNNEST(orders.customers.tags)` does

#### Scenario: A reached list under LEFT JOIN and under a condition
- **WHEN** the same statement joins `LEFT JOIN UNNEST(customers.tags) AS e ON TRUE` ordered `NULLS LAST`, and `JOIN UNNEST(customers.tags) AS e ON e = 'b'`
- **THEN** the first returns `(a, 1, 10.0)`, `(b, 2, 30.0)`, `(NULL, 1, 5.0)` and the second `(b, 2, 30.0)`

#### Scenario: A reached dataset's rows
- **WHEN** `SELECT c2.name, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(customers) AS c2 GROUP BY 1 ORDER BY 1` runs over the list model
- **THEN** it returns `(Ann, 1)`, `(Bob, 1)`, `(Cy, 1)`

#### Scenario: A hop spelled by the dataset it reaches
- **WHEN** `orders`' relationship to `customers` is named `buyer`, and `SELECT e AS tag, COUNT(*) AS n FROM orders o CROSS JOIN UNNEST(o.customers.tags) AS e GROUP BY 1 ORDER BY 1` and the same with `UNNEST(o.buyer.tags)` run
- **THEN** each returns `(a, 1)`, `(b, 2)`

#### Scenario: A reached list in a subquery, without aliases
- **WHEN** `SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM UNNEST(customers.tags) AS e WHERE e = 'a') ORDER BY id` and `SELECT id FROM customers WHERE EXISTS (SELECT 1 FROM UNNEST(tags) AS e WHERE e = 'b') ORDER BY id` run over the list model, and the second also with `UNNEST(customers.tags)`
- **THEN** the first returns `1` and the others `1`, `2`

#### Scenario: A path that names nothing
- **WHEN** `UNNEST(customers.tagz)`, `UNNEST(o.customers.tagz)`, `UNNEST(o.custmers.tags)`, `UNNEST(custmers.tags)` and `UNNEST(customers.name)` are joined to `orders o` (or to `orders` for the paths without `o`) in the list model
- **THEN** the first two fail with the typed column error listing `customers`' columns and suggesting `Did you mean 'tags'?`; the next two fail with the typed column error naming the path; the last fails with the typed relation error saying `customers.name` is no list field or relationship path; and none suggests a column of `orders`

### Requirement: A name that names nothing suggests the closest visible name
A relation name or a column name that names nothing SHALL fail with its typed error carrying a guess: the one
candidate closest to the written name, compared ignoring letter case and whatever its quoting, at one similarity
cutoff, shown as `Did you mean '<candidate>'?` with the candidate in its declared spelling, written as a statement
writes it (double-quoted when it is not a regular identifier). A name with no candidate at or above the cutoff SHALL get
no guess. A dotted column name whose leading part names a field, and a `FROM` name ending in a list field, SHALL instead
fail as Requirement: A dotted name headed by a field names the field's fix and Requirement: A list field read as a
relation names the UNNEST form require. An `UNNEST` path, like a dotted name in an expression, SHALL never be guessed
as a whole: only its last segment SHALL be compared, with the columns of the relation or dataset the segments before
it reach when they reach one. The candidates SHALL be the names the written position could resolve to for this caller: for a relation,
names of its shape — a bare name among the datasets in scope, the statement's CTE names and the time spine; a
`<model>.<dataset>` name among the `<model>.<dataset>` names; for a column, the columns of `FROM` (of the qualifying
relation, when qualified; every column no `USING` or `NATURAL` key consumed, in a join), plus the select aliases and
model-scoped metrics where `lang/conformance` lets the clause resolve them. A dataset of a model invisible to the caller
(`models/model-access`) and a dataset outside the statement's `data_source` SHALL never be a candidate. A hidden
dataset, field or measure MAY be the guess, and SHALL NOT be one of the names the error lists. An unknown
`<model>.<dataset>` SHALL list that model's datasets; an unknown bare relation name SHALL list the datasets in scope
when they are at most 20, and none otherwise; an unknown column SHALL list its relation's columns. Every SQL door
SHALL report the same error.

#### Scenario: A misspelled bare relation
- **WHEN** a store holds a few datasets, among them `orders` with fields `order_total` and `ordered_at`, and `SELECT SUM(order_total) FROM ordrs` runs
- **THEN** it fails with the typed relation error naming `ordrs`, suggesting `Did you mean 'orders'?` and listing the datasets

#### Scenario: A misspelled model
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_modl.emp` runs
- **THEN** it fails with the typed relation error naming `scott_modl.emp` and suggesting `Did you mean 'scott_model.emp'?`

#### Scenario: A misspelled column
- **WHEN** `SELECT SUM(order_totl) FROM orders` runs
- **THEN** it fails with the typed column error naming `order_totl`, listing the relation's columns and suggesting `Did you mean 'order_total'?`

#### Scenario: No close match, no guess
- **WHEN** `SELECT 1 AS x FROM zzzz` and `SELECT qqqq FROM orders` run
- **THEN** each fails with its typed error and no `Did you mean`

#### Scenario: A quoted name of another case
- **WHEN** only `orders` is stored and `SELECT COUNT(*) AS n FROM "ORDERS"` runs
- **THEN** it fails with the typed relation error suggesting `Did you mean 'orders'?`

#### Scenario: A CTE and the time spine are guessed
- **WHEN** `WITH totals AS (SELECT 1 AS x) SELECT x FROM totls` and `SELECT timestamp FROM time_spin` run
- **THEN** the first suggests `Did you mean 'totals'?` and the second `Did you mean 'time_spine'?`

#### Scenario: A qualified and a joined column miss
- **WHEN** `SELECT o.order_totl FROM orders o` and `SELECT dnam FROM scott_model.emp e JOIN scott_model.dept d USING (deptno)` run
- **THEN** the first suggests `Did you mean 'order_total'?` and the second `Did you mean 'dname'?`

#### Scenario: A select alias is guessed where the clause reads aliases
- **WHEN** `SELECT deptno, AGG(emp_count) AS headcount FROM scott_model.emp GROUP BY deptno ORDER BY headcont` runs
- **THEN** it fails with the typed column error suggesting `Did you mean 'headcount'?`

#### Scenario: A hidden name is guessed, never listed
- **WHEN** `orders` is hidden and holds the hidden field `cost` and the hidden measure `internal_margin`, and `SELECT 1 AS x FROM ordrs`, `SELECT SUM(cots) FROM orders` and `SELECT AGG(internal_margn) FROM orders` run
- **THEN** each suggests the hidden name, and no error lists `orders`, `cost` or `internal_margin`

#### Scenario: A name the caller cannot see is never suggested
- **WHEN** a caller with tags `{fin}` runs `SELECT 1 AS x FROM hrr` in a store holding `hr` tagged `{hr}`
- **THEN** the error neither suggests nor lists `hr`, exactly as for a store without `hr`, while a bypass caller is suggested `hr`

#### Scenario: A dataset of another datasource is never suggested
- **WHEN** `orders` exists only in datasource `other` and `SELECT 1 AS x FROM ordrs` runs with `data_source` naming another datasource
- **THEN** the error neither suggests nor lists `orders`

#### Scenario: Many datasets are not listed
- **WHEN** the datasets in scope are more than 20, among them `orders`, and `SELECT 1 AS x FROM ordrs` runs
- **THEN** the error suggests `Did you mean 'orders'?` and lists no dataset

#### Scenario: Every door reports the guess
- **WHEN** `SELECT SUM(order_total) FROM ordrs` runs through MCP, REST, the CLI, the Python client, the Postgres wire and Flight SQL
- **THEN** each reports the typed relation error with `Did you mean 'orders'?`

#### Scenario: A dotted path is never guessed as a whole
- **WHEN** the dataset `orders` holds the field `customer_id` and `SELECT e FROM orders CROSS JOIN UNNEST(customer.tags) AS e` runs, where no dataset or relationship is named `customer`
- **THEN** it fails with the typed column error naming `customer.tags` and no `Did you mean 'customer_id'?`

### Requirement: A dotted name headed by a field names the field's fix
A dotted column name in a statement that names no column, and whose leading part resolves to a field of a relation in
scope as an unqualified or qualified column reference would, SHALL fail with the typed column error saying that the
field has no member of the trailing name, with a fix by the field's type and no guess over the whole name:
- a list field and a member other than `value`: read its elements with `CROSS JOIN UNNEST(<field>) AS <element>` in
  `FROM`;
- a timestamp field whose member is one of `year`, `quarter`, `month`, `week`, `day`, `hour`, `minute`, `second`, or a
  date field whose member is one of `year`, `quarter`, `month`, `week`, `day`: group by `date_trunc('<member>',
  <field>)`;
- a date or timestamp field whose member is another date part `date_part` reads for that type: `date_part('<member>',
  <field>)`;
- any other field or member: no fix and no guess.
The field SHALL be spelled as the statement writes it. A list field's member `value` SHALL be read as Requirement: A
list field's value member reads its elements requires. A dotted name that resolves today SHALL resolve as before, and
one whose leading part names no field SHALL fail as Requirement: A name that names nothing suggests the closest
visible name requires. Every SQL door SHALL report the same error.

#### Scenario: A list field's element spelling
- **WHEN** a dataset `customers` holds the list field `tags` and `SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** it returns rows, read as Requirement: A list field's value member reads its elements requires, and raises no column error

#### Scenario: A list field's other member
- **WHEN** a dataset `customers` holds the list field `tags` and `SELECT tags.item AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** it fails with the typed column error naming `tags.item`, saying `tags` is a list, its fix naming `CROSS JOIN UNNEST(tags)`

#### Scenario: A timestamp field's month
- **WHEN** a dataset `orders` holds the timestamp field `order_date` and the field `amount`, and `SELECT order_date.month AS m, SUM(amount) AS s FROM orders GROUP BY 1` runs
- **THEN** it fails with the typed column error naming `order_date.month`, its fix naming `date_trunc('month', order_date)`, and no `Did you mean 'amount'?`

#### Scenario: A qualified field's date part
- **WHEN** `SELECT o.order_date.dow AS d, COUNT(*) AS n FROM orders o GROUP BY 1` runs
- **THEN** its fix names `date_part('dow', o.order_date)`

#### Scenario: A date field's hour
- **WHEN** a dataset holds the date field `shipped_on` and a statement reads `shipped_on.hour`
- **THEN** it fails with the typed column error naming `shipped_on.hour`, with no `date_trunc` fix and no guess

#### Scenario: Another field's member
- **WHEN** `SELECT amount.total AS t FROM orders` runs
- **THEN** it fails with the typed column error naming `amount.total`, with no fix and no `Did you mean`

#### Scenario: A relation alias that is also a field name
- **WHEN** a dataset `orders` holds a field `c` and a related dataset joined as `c` holds `name`, and `SELECT c.name FROM orders JOIN customers c ON c.id = orders.customer_id` runs
- **THEN** it reads the joined relation's `name`, as before this change

#### Scenario: A CTE column as the head
- **WHEN** `WITH t AS (SELECT order_date AS d FROM orders) SELECT d.month FROM t` runs
- **THEN** its fix names `date_trunc('month', d)`

### Requirement: A list field read as a relation names the UNNEST form
A `FROM` relation name `<relation>.<field>` that names no relation, where `<relation>` names a relation and `<field>`
one of its list fields, SHALL fail with the typed relation error saying the name is a list field of that relation, not
a relation, with the fix `FROM <relation> CROSS JOIN UNNEST(<relation>.<field>) AS <element>`, spelled as the statement
writes it.

#### Scenario: FROM a list field
- **WHEN** `SELECT tier, COUNT(*) AS n FROM customers.tags GROUP BY 1` runs over the dataset `customers` holding the list field `tags`
- **THEN** it fails with the typed relation error naming `customers.tags` as a list field of `customers`, its fix naming `CROSS JOIN UNNEST(customers.tags)`

### Requirement: A statement follows a relationship from either end
Wherever a statement reads a relationship path — a dotted name headed by a relation of `FROM` or by a dataset that
relation reaches, a path beyond an alias of a joined `FROM`, and the path of `UNNEST`, as a join operand and as a
subquery's `FROM` — each relationship SHALL be followed from either of its ends, whichever dataset declares it, as the
native query follows it (`queries/joined-relations` › References into a joined relation). What `DESCRIBE` and every
discovery surface list of a relation (`facade/discovery`) SHALL NOT change: a relation lists the relationships
declared on its dataset.

#### Scenario: A measure of the related rows beside a list's elements
- **WHEN** customers 1, 2 and 3 hold `tags` `[a, b]`, `[b]` and none, orders are `(1, customer 1, 10.0)`, `(2, customer 2, 20.0)` and `(3, customer 1, 5.0)`, the only relationship is declared on `orders` (to `customers`, many-to-one on `customer_id = id`), and `SELECT e AS tag, AGG(SUM(customers.orders.amount)) AS s FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` runs; and the same runs with the only relationship declared on `customers` (to `orders`, one-to-many)
- **THEN** each returns `(a, 15.0)`, `(b, 35.0)`: no order is counted once per element

#### Scenario: The path written from the relation it starts at
- **WHEN** the same statement reads `AGG(SUM(orders.amount))`, under each declaration
- **THEN** it returns `(a, 15.0)`, `(b, 35.0)`

#### Scenario: A qualified path in a single-relation FROM
- **WHEN** the only relationship is declared on `customers`, and `SELECT orders.customers.name AS name, COUNT(*) AS n FROM orders GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns `(Ann, 2)`, `(Bob, 1)`

#### Scenario: UNNEST of a relationship declared on the other dataset
- **WHEN** the only relationship is declared on `orders`, and `SELECT c.tier, AGG(SUM(o.amount)) AS s, COUNT(*) AS n FROM customers c CROSS JOIN UNNEST(c.orders) AS o GROUP BY 1 ORDER BY 1` runs, customers 1, 2 and 3 of tiers `gold`, `silver` and `gold`
- **THEN** it returns `(gold, 15.0, 2)`, `(silver, 20.0, 1)`

#### Scenario: UNNEST in a correlated subquery
- **WHEN** the only relationship is declared on `orders`, and `SELECT c.id FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.orders) AS o WHERE o.amount > 6) ORDER BY 1` runs
- **THEN** it returns `1`, `2`

#### Scenario: DESCRIBE lists declared relationships only
- **WHEN** `DESCRIBE customers` and `DESCRIBE orders` run under each declaration
- **THEN** each lists the relationship only on the relation whose dataset declares it

### Requirement: A path headed by a reached dataset is read from the one relation that reaches it
In a `FROM` holding joins, and in every `UNNEST` path, a dotted name `h.…` that no earlier step of Requirement: Names
in an expression resolve by one order resolves, and whose head `h` names no field of a relation in scope
(Requirement: A dotted name headed by a field names the field's fix), SHALL resolve by its head against the relations
in scope: `FROM`'s relations for an expression, the relations to its left for an `UNNEST` in `FROM`, the enclosing
query's relations for an `UNNEST` that is a subquery's `FROM`. An `UNNEST` path of one segment SHALL be read the same
way. For each relation in scope that is a dataset, `h` reaches it when `h` names a dataset and a relationship is
declared between the two, on either of them.
- One relation reaches `h`, by one relationship: the name SHALL be read as the same path from that relation's alias
  (`customers.tags` as `orders.customers.tags`), and SHALL then return, warn or fail exactly as that spelling does.
- Several relations reach `h`, or one does by several relationships: it SHALL fail with the typed column error marked
  ambiguous, listing each reading as a path from its relation's alias, a relationship with a name spelled by that name.
- `h` names no dataset and is the name of a relationship of a relation in scope: it SHALL fail with the typed column
  error whose fix is the path from that relation's alias.
- `h` names a dataset in scope that no relation in scope reaches, or the time spine: it SHALL fail with the typed
  column error saying that no relation of `FROM` has a relationship to it.
- Otherwise it SHALL fail as Requirement: A name that names nothing suggests the closest visible name requires.

A relation name that an alias hides SHALL NOT be read this way. Such a reading SHALL be a relationship path read only
where `lang/conformance` allows one. A `FROM` of one relation with no `UNNEST` SHALL resolve as before. Every SQL door
SHALL report the same error.

The scenarios read the **list model**: `customers` (primary key `id`) holds `(1, Ann, gold)` with the list field `tags`
`[a, b]`, `(2, Bob, silver)` with `[b]` and `(3, Cy, gold)` with `NULL`; `orders` (primary key `id`) holds `(1,
customer 1, amount 10.0)`, `(2, customer 2, 20.0)` and `(3, customer 3, 5.0)` and declares an unnamed many-to-one
relationship to `customers` on `customer_id = id`; `products` holds three rows with a `category` and has no
relationship.

#### Scenario: A reached dataset beside an UNNEST
- **WHEN** `SELECT customers.name, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(customers.tags) AS e GROUP BY 1 ORDER BY 1` runs over the list model
- **THEN** it returns `(Ann, 2)`, `(Bob, 1)`

#### Scenario: A reached dataset beside a join
- **WHEN** `SELECT customers.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns `(Ann, 3)`, `(Bob, 3)`, `(Cy, 3)`, as `o.customers.name` does

#### Scenario: Two relations reach the head
- **WHEN** `SELECT customers.name FROM orders a JOIN orders b ON a.id = b.id` runs
- **THEN** it fails with the typed column error marked ambiguous, listing `a.customers.name` and `b.customers.name`

#### Scenario: Two relationships reach the head
- **WHEN** `orders` declares two relationships to `customers`, `buyer` and `payer`, and `SELECT customers.name FROM orders o CROSS JOIN products p` and `SELECT e FROM orders CROSS JOIN UNNEST(customers.tags) AS e` run
- **THEN** the first fails with the typed column error marked ambiguous listing `o.buyer.name` and `o.payer.name`, and the second listing `orders.buyer.tags` and `orders.payer.tags`

#### Scenario: A relationship name as the head
- **WHEN** `orders`' relationship to `customers` is named `buyer`, and `SELECT buyer.name FROM orders o CROSS JOIN products p` and `SELECT e FROM orders CROSS JOIN UNNEST(buyer.tags) AS e` run
- **THEN** each fails with the typed column error, the first with the fix `o.buyer.name` and the second `orders.buyer.tags`, while `SELECT buyer.name FROM orders` runs with its `deprecated_input` warning as before

#### Scenario: A dataset no relation reaches
- **WHEN** `SELECT products.category FROM orders o CROSS JOIN UNNEST(o.customers.tags) AS e` runs
- **THEN** it fails with the typed column error naming `products.category`, saying no relation of `FROM` has a relationship to `products`, with no `Did you mean`

#### Scenario: A relation name its alias hides
- **WHEN** `SELECT e FROM orders o JOIN customers c ON c.id = o.customer_id CROSS JOIN UNNEST(customers.tags) AS e` runs
- **THEN** it fails with the typed column error saying `customers` is named by its alias here, as before

#### Scenario: A relationship declared on the other dataset
- **WHEN** `SELECT e, SUM(orders.amount) AS s FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1` runs
- **THEN** it returns or fails exactly as the same statement reading `customers.orders.amount` does, and never with a column error naming `orders.amount`

#### Scenario: Under the ossie conformance
- **WHEN** `SELECT customers.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1` runs under `ossie`
- **THEN** it fails as `SELECT o.customers.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1` does there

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

### Requirement: A member read off an UNNEST alias names the alias
A dotted name whose leading part is the alias of an `UNNEST` of a list in scope, or that alias's column alias, and
which names no column, SHALL fail with the typed column error whose fix says the alias is the element and names it to
read, spelled as the statement writes it. The fix SHALL NOT name the refused dotted name. A bare read of the alias
SHALL resolve as before.

#### Scenario: The element spelling off an alias
- **WHEN** `SELECT e.value FROM customers CROSS JOIN UNNEST(tags) AS e` runs
- **THEN** it fails with the typed column error naming `e.value`, its fix naming `e` as the element and not `e.value`

#### Scenario: A column alias
- **WHEN** `SELECT u.value FROM customers CROSS JOIN UNNEST(tags) AS u(tag)` runs
- **THEN** it fails with the typed column error naming `u.value`, its fix naming `tag`

#### Scenario: A quoted alias
- **WHEN** `SELECT "El".value FROM customers CROSS JOIN UNNEST(tags) AS "El"` runs
- **THEN** its fix names `"El"`

#### Scenario: The alias itself
- **WHEN** `SELECT e, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1` runs
- **THEN** it returns rows, as before this change

### Requirement: Arguments after a relation name the variables setting
A parenthesis directly after a relation name in `FROM` SHALL fail with the typed syntax error saying a relation takes
no arguments, its fix naming the trailing setting `WITH (variables = (<name> = <value>, …))`. When the parenthesis
holds only `<name> = <literal>` pairs, the fix SHALL carry them as written. Every statement that is read today SHALL be
read as before: a function call in an expression, `UNNEST(…)` and a parenthesised subquery in `FROM` included. Every
SQL door SHALL report the same error.

#### Scenario: A saved query called with its variable
- **WHEN** `SELECT * FROM bench.tier_revenue(tier = 'gold')` runs
- **THEN** it fails with the typed syntax error at the parenthesis, its fix naming `WITH (variables = (tier = 'gold'))`

#### Scenario: Arguments that are not name and literal pairs
- **WHEN** `SELECT * FROM bench.tier_revenue('gold')` runs
- **THEN** it fails with the typed syntax error, its fix naming `WITH (variables = (` and no value

#### Scenario: Shapes read as before
- **WHEN** `SELECT LEFT(name, 1) FROM customers`, `SELECT e FROM customers CROSS JOIN UNNEST(tags) AS e` and `SELECT n FROM (SELECT COUNT(*) AS n FROM customers) AS t` run
- **THEN** each returns rows, as before this change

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

### Requirement: A quoted star is a name
A reference whose last segment is `*` written in double quotes SHALL name the field called `*`, wherever a statement
reads it: off the relation, off a joined relation's alias, and past a relationship path. Only an unquoted `*` SHALL
be the row wildcard.

#### Scenario: An aggregate of the field named star
- **WHEN** `SELECT min(stars."*") AS m FROM stars` runs over a dataset `stars` with a field named `*`, on SQLite and on DuckDB
- **THEN** it returns the least value of that field, as the native metric `min(stars."*")` does, while `SELECT count(stars.*) FROM stars` counts the rows

#### Scenario: Past a relationship and over a join
- **WHEN** `SELECT AGG(min(orders.stars."*")) AS m FROM orders`, `orders` reaching `stars` by a relationship, and `SELECT min(s."*") AS m FROM orders o JOIN stars s ON o.star_id = s.id` run
- **THEN** each returns the least value of the field named `*` among the rows it reads, and `SELECT min(orders.stars."*") AS m FROM orders` fails as a plain aggregate over a path (`lang/measures` › A plain aggregate over a path is refused), naming `orders.stars."*"`
