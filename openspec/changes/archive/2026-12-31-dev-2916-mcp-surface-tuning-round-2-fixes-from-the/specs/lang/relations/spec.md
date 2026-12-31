## MODIFIED Requirements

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

## ADDED Requirements

### Requirement: A list field's value member reads its elements
Under the `slayer` conformance, `<list>.value` in a statement, where `<list>` resolves to a list field of a relation in
scope as an unqualified column reference would and names no alias, relation or column first, SHALL read the list's
elements with the meaning the dataset-qualified `<relation>.<list>.value` has: the native element path, which never
repeats a row of its relation. It SHALL be read in every clause where the qualified form is read, in a CTE and in a
subquery, and SHALL return what the qualified form returns. A statement the native path refuses SHALL be refused as the
qualified form is, its fix naming `CROSS JOIN UNNEST(<list>) AS <element>` where the refusal is for repeating rows.
Under `ossie` it SHALL be refused as every path into a field is. Every SQL door SHALL read it alike.

#### Scenario: Grouped by the element
- **WHEN** `customers` holds `tags` as `[a, b]`, `[b]`, `[c, c]`, `[]` and NULL, and `SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns `(a, 1)`, `(b, 2)`, `(c, 1)`, as `SELECT customers.tags.value AS tag, …` does, each count a count of customers

#### Scenario: The UNNEST form counts elements
- **WHEN** over the same rows `SELECT e AS tag, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns `(a, 1)`, `(b, 2)`, `(c, 2)`, as before this change

#### Scenario: In WHERE and in an aggregate
- **WHEN** over the same rows `SELECT name FROM customers WHERE tags.value = 'b' ORDER BY 1` and `SELECT COUNT(tags.value) AS n FROM customers` run
- **THEN** the first returns the two customers holding `b` and the second returns `5`, each as its qualified form does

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
