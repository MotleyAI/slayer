## ADDED Requirements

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
  ambiguous, listing each reading as a path from its relation's alias, a relationship with a name spelled by that name;
  a relationship declared on `h`'s dataset is listed as `h.<relationship>`.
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

## MODIFIED Requirements

### Requirement: Names in an expression resolve by one order
A bare name in an expression SHALL resolve to the one column of `FROM`'s relations that has it, else (where
`lang/conformance` allows) as a native query resolves a bare name in the position the expression converts to: a select
alias of the statement in any clause, then a model-scoped metric. A bare name that two columns of `FROM` have SHALL
fail with a typed error naming the relations; a `USING` or `NATURAL` key SHALL be one column, and the two columns it
merges SHALL be read only qualified. A dotted name `a.b…` SHALL resolve, first match winning: `a` as a `FROM` alias;
`a` as the name of a relation of `FROM` that has no alias; `a.b` as `<model>.<dataset>` naming a relation of `FROM`;
else, where `lang/conformance` allows, as a native query resolves it: a relationship path from the relation, a dataset
reached from it, `<dataset>.*` as that dataset's row, or a column of a stage by its native name; in a `FROM` holding
joins, a path headed by a dataset SHALL instead resolve as Requirement: A path headed by a reached dataset is read from
the one relation that reaches it requires. An alias SHALL hide
its relation's own name in its own query: a dotted name headed by a hidden name SHALL resolve to the relation of that
name in an enclosing query when one has it, and SHALL fail with a typed error naming it otherwise. In `ORDER BY`, a
bare name SHALL resolve to a select alias first, then to a column; in
`GROUP BY`, to a column first, then to a select alias. A whole-number literal in `GROUP BY` or `ORDER BY` SHALL name
the select item at that 1-based position; one outside the select list SHALL fail with a typed error. Under
`native_names = TRUE` every name SHALL instead resolve as a native query resolves it (`lang/extensions`).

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
