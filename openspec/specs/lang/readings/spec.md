# lang/readings Specification

## Purpose
The readings of a refused SLayer SQL statement: a written fragment that can mean only one thing, what it is read as,
which refusals carry one, and when a run applies it instead of refusing.

## Requirements

### Requirement: A refusal with one reading states it as its fix
A refusal of a statement MAY carry one reading: `written`, the fragment as the statement writes it, and `read_as`, what
it is read as — the spelling that replaces it, and the `FROM` item added for that spelling when it needs one. A refusal
SHALL carry a reading only where this capability names one for it: a fragment that is no valid SQL and has one valid
SLayer SQL reading. Valid SQL SHALL keep its SQL meaning and SHALL never be read as something else. Through every SQL
door a refusal that carries a reading SHALL be the typed error it is without one, its fix stating the reading first and
in full. The statement with the reading made — `written` replaced, the `FROM` item added — SHALL NOT be refused by that
refusal again.

The scenarios of this capability read the **list model**: `customers` (primary key `id`) holds `(1, Ann, gold)` with
the list field `tags` `[a, b]`, `(2, Bob, silver)` with `[b]` and `(3, Cy, gold)` with `NULL`; `orders` (primary key
`id`) holds `(1, customer 1, amount 10.0)` and `(2, customer 2, 20.0)` and declares a many-to-one relationship named
`buyer` to `customers` on `customer_id = id`; `products` holds three rows with a `category` and the list field
`ratings`, and has no relationship.

#### Scenario: Every strict door refuses with the reading as its fix
- **WHEN** `SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e` runs through REST, the CLI, the Python client (local and remote) and Flight SQL
- **THEN** each fails with the typed column error whose fix names `e`

#### Scenario: The reading made by hand is not refused again
- **WHEN** each refusal of Requirement: A plain aggregate over a path is read as AGG, Requirement: UNNEST written as a call is read as a joined UNNEST, Requirement: A value member read off a list element is read as the element and Requirement: A path headed by a relationship name is read from its relation is raised, and its statement runs again with the reading made
- **THEN** none fails with that refusal

#### Scenario: Valid SQL is not read
- **WHEN** `SELECT tier, SUM(x.amount) AS s FROM customers JOIN (SELECT customer_id, amount FROM orders) x ON x.customer_id = customers.id GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(gold, 10.0)`, `(silver, 20.0)` and carries no `read_as` warning

### Requirement: A forgiving run reads the statement
`execute_slayer_sql` run with `forgiving` (`lang/entry-point`) under the `slayer` conformance SHALL, wherever a refusal
that carries a reading would be raised, make the reading and go on, in one pass over the statement. A statement that
then runs SHALL return, warn and fail exactly as the statement with each reading made does, run, dry-run or explained,
and its response SHALL also carry one `read_as` warning (Requirement: A reading is reported as a read_as warning) for
each distinct pair of `written` and `read_as`. A statement that is still refused after a reading — by a refusal
without a reading or by any later check of the statement, in its conversion, in a guard or in the engine's checks —
SHALL fail with the refusal the statement as written raises without `forgiving`, its text unchanged; a database's own
error SHALL be raised as it is. Under `ossie`, and without `forgiving`, no reading SHALL be made. A reading SHALL
never be made where a statement is stored (`lang/stored-statements`).

This is the one exception to the requirements that every SQL door reports the same error (`lang/relations` ›
A name that names nothing suggests the closest visible name; A dotted name headed by a field names the field's fix;
A path headed by a reached dataset is read from the one relation that reaches it; A member read off an UNNEST alias
names the alias): a statement a forgiving run reads is not refused by that run, and every refusal is still reported
alike.

#### Scenario: A statement runs as read
- **WHEN** `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` runs with `forgiving`, and the same statement reading `e` runs without
- **THEN** both return the columns `t` and `n` and the rows `(a, 1)`, `(b, 2)`, and the first carries one `read_as` warning with `written` `e.value` and `read_as` `e`

#### Scenario: Two readings in one statement
- **WHEN** `SELECT e.value AS t, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(buyer.tags) AS e GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries two `read_as` warnings, one reading `buyer.tags` as `orders.buyer.tags` and one reading `e.value` as `e`

#### Scenario: A reading written twice warns once
- **WHEN** `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e WHERE e.value <> 'z' GROUP BY e.value ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries one `read_as` warning

#### Scenario: A dry run and an explain
- **WHEN** the first statement of Scenario: A statement runs as read runs with `forgiving` and `dry_run=True`, and with `explain=True`
- **THEN** each answers as the statement reading `e` does, with the `read_as` warning

#### Scenario: A statement still refused reports its first refusal
- **WHEN** `SELECT e.value AS t, no_such FROM customers CROSS JOIN UNNEST(tags) AS e`, `SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e WHERE id = $1` with two `parameters`, `SELECT e.value AS t, cumsum(COUNT(*)) AS c FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1`, `SELECT name FROM customers WHERE id IN (SELECT e.value FROM orders CROSS JOIN UNNEST(buyer.tagz) AS e)` and `SELECT tier, SUM(orders.amount) AS s, no_such FROM customers GROUP BY 1` each run with `forgiving`, and without
- **THEN** each pair fails with the same error text, the one the statement as written raises, and no query reaches the database

#### Scenario: The strict conformance reads nothing
- **WHEN** `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1` runs with `forgiving` and `conformance="ossie"`
- **THEN** it fails with the typed column error whose fix names `o.buyer.name`

### Requirement: A reading is reported as a read_as warning
A reading made SHALL be reported as a warning of kind `read_as` carrying `written` and `read_as` and nothing else, on
the response's warnings and as a Python warning, and SHALL be accepted wherever a response's warnings are read back
(the REST response, the remote Python client). `written` SHALL be the fragment as its author spelled it: their
names, case and quoting, with whitespace collapsed, and `read_as` the text it is read as: the readings inside the
fragment are made first, and the fragment's own reading is written around their result. A reading that adds a `FROM`
item SHALL name the item in `read_as`, after the spelling. Its sentence SHALL name both spellings and say that a saved statement needs the
second.

#### Scenario: The payload
- **WHEN** `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1` runs with `forgiving`
- **THEN** the response's warnings hold `{"kind": "read_as", "written": "e.value", "read_as": "e"}`, a Python warning carrying that payload is emitted, and the response serialized and read back holds the same warning

#### Scenario: A reading that adds a FROM item
- **WHEN** `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1` runs with `forgiving`
- **THEN** its `read_as` warning has `written` `UNNEST(tags)`, and its `read_as` names `e` and then `CROSS JOIN UNNEST(tags) AS e`

#### Scenario: A reading inside a reading
- **WHEN** `SELECT MAX(buyer.id) AS m FROM orders o CROSS JOIN products p` runs with `forgiving`
- **THEN** it returns `2` and carries two `read_as` warnings: `buyer.id` read as `o.buyer.id`, and `MAX(buyer.id)` read as `AGG(MAX(o.buyer.id))`

### Requirement: A plain aggregate over a path is read as AGG
The refusal of an ordinary aggregate whose argument reads a relationship path (`lang/measures` › A plain aggregate over
a path is refused) SHALL carry the reading `AGG(<aggregate>)`, `<aggregate>` as written with its `FILTER` clause: for
a to-one path, a to-many path, a path past a join's alias and a list's elements alike, in a select item, in `HAVING`,
in `ORDER BY`, inside an expression and as the argument of a window over aggregates. The refusal's fix SHALL state
`AGG(<aggregate>)` first; the `CROSS JOIN UNNEST(<path>)` it also names for a to-many path is no reading. An ordinary
aggregate over the fields of `FROM`'s relations or over a subquery's column SHALL carry no reading.

#### Scenario: A to-many path
- **WHEN** `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 ORDER BY 1` runs with `forgiving`, and the same statement reading `AGG(SUM(orders.amount))` runs without
- **THEN** both return `(gold, 10.0)`, `(silver, 20.0)`, and the first carries the `read_as` warning with `written` `SUM(orders.amount)` and `read_as` `AGG(SUM(orders.amount))`

#### Scenario: A list's elements
- **WHEN** `SELECT COUNT(tags.value) AS n FROM customers` runs with `forgiving`
- **THEN** it returns `3` and carries the `read_as` warning with `read_as` `AGG(COUNT(tags.value))`

#### Scenario: A to-one path past a join's alias
- **WHEN** `SELECT MAX(o.buyer.id) AS m FROM orders o CROSS JOIN products p` runs with `forgiving`
- **THEN** it returns `2` and carries the `read_as` warning with `read_as` `AGG(MAX(o.buyer.id))`

#### Scenario: Two aggregates, and one written twice
- **WHEN** `SELECT tier, SUM(orders.amount) AS s, MAX(orders.amount) AS m FROM customers GROUP BY 1 ORDER BY 1` and `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 HAVING SUM(orders.amount) > 15 ORDER BY 1` run with `forgiving`
- **THEN** the first returns `(gold, 10.0, 10.0)`, `(silver, 20.0, 20.0)` with two `read_as` warnings, and the second `(silver, 20.0)` with one

#### Scenario: With a FILTER, in an expression and under a window
- **WHEN** `SELECT tier, SUM(orders.amount) FILTER (WHERE orders.amount > 5) AS s FROM customers GROUP BY 1 ORDER BY 1`, `SELECT tier, SUM(orders.amount) / COUNT(*) AS r FROM customers GROUP BY 1 ORDER BY 1` and `SELECT tier, SUM(SUM(orders.amount)) OVER () AS s FROM customers GROUP BY 1 ORDER BY 1` run with `forgiving`
- **THEN** the first returns `(gold, 10.0)`, `(silver, 20.0)` with one `read_as` warning, `written` `SUM(orders.amount) FILTER (WHERE orders.amount > 5)` and `read_as` `AGG(SUM(orders.amount) FILTER (WHERE orders.amount > 5))`; the second returns `(gold, 5.0)`, `(silver, 20.0)` and the third `(gold, 30.0)`, `(silver, 30.0)`, each with one `read_as` warning, `written` `SUM(orders.amount)` and `read_as` `AGG(SUM(orders.amount))`

#### Scenario: Beside a call
- **WHEN** `SELECT COUNT(tags.value) AS n, COUNT(UNNEST(tags)) AS m FROM customers` runs with `forgiving`
- **THEN** it returns `(3, 3)` and carries two `read_as` warnings, one for the aggregate and one for the call

### Requirement: UNNEST written as a call is read as a joined UNNEST
`UNNEST(<x>)` written as a call in an expression SHALL be refused as a `FROM` item written as a function
(`lang/statements` › An unknown function is refused at its call), its fix naming `CROSS JOIN UNNEST(<x>) AS <alias>`
in `FROM` and `<alias>` to read, as today. It SHALL carry that reading — the call read as `<alias>`, and
`CROSS JOIN UNNEST(<x>) AS <alias>` added after the last item of the `FROM` of the query that holds the call — when
`<x>` is a list field as an `UNNEST` operand in that `FROM` reads it and every `UNNEST` call of that query has the same
argument. The query that holds a call is the innermost one: a CTE, a subquery and a set operation's input are each a
query of their own, and a query without `FROM` carries no reading. The call MAY stand in any clause of its query and
inside an aggregate; in a join condition it keeps the refusal it has there and carries no reading. A callable a
dataset declares under the name `unnest` SHALL be called as before. `<x>` SHALL be spelled as written, and `<alias>`
SHALL be the alias the fix names: `e`, else the first of `e2`, `e3`, … that no word of the statement spells. The same
call written several times in one query SHALL add one `FROM` item. The added item SHALL be read as one the statement
wrote: a refusal of it that carries a reading is read too. A query calling `UNNEST` over two different arguments, and a
call whose argument is no list field, SHALL carry no reading.

In a select list, inside a scalar call and in `ORDER BY` the reading has the meaning Postgres and DuckDB give the call:
one row per element, and no row for a `NULL` or an empty list. In `WHERE` and inside an aggregate, where both refuse
the call, it is the rewrite the fix names.

#### Scenario: A call in the select list
- **WHEN** `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs with `forgiving`, and `SELECT e AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` runs without
- **THEN** both return `(a, 1)`, `(b, 2)`, and the first carries the `read_as` warning with `written` `UNNEST(tags)`

#### Scenario: Beside other columns, in a CTE and in a filter
- **WHEN** `SELECT name, UNNEST(tags) AS tag FROM customers ORDER BY 1, 2`, `WITH t AS (SELECT c.name, UNNEST(c.tags) AS tag FROM customers c) SELECT tag, COUNT(*) AS n FROM t GROUP BY 1 ORDER BY 1` and `SELECT name FROM customers WHERE UNNEST(tags) = 'a' ORDER BY 1` run with `forgiving`
- **THEN** the first returns `(Ann, a)`, `(Ann, b)`, `(Bob, b)`, the second `(a, 1)`, `(b, 2)` with a `read_as` naming `CROSS JOIN UNNEST(c.tags) AS e`, and the third `Ann`, each with its `read_as` warning

#### Scenario: The same call twice, inside another call and inside an aggregate
- **WHEN** `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY UNNEST(tags) ORDER BY 1`, `SELECT upper(UNNEST(tags)) AS u FROM customers ORDER BY 1` and `SELECT COUNT(UNNEST(tags)) AS n FROM customers` run with `forgiving`
- **THEN** the first returns `(a, 1)`, `(b, 2)`, the second `A`, `B`, `B` and the third `3`, each with one `read_as` warning

#### Scenario: A call in the select list and in the filter
- **WHEN** `SELECT name, UNNEST(tags) AS t FROM customers WHERE UNNEST(tags) <> 'a' ORDER BY 1, 2` runs with `forgiving`
- **THEN** it returns `(Ann, b)`, `(Bob, b)`, one `FROM` item added, with one `read_as` warning

#### Scenario: The alias is taken
- **WHEN** `SELECT UNNEST(tags) AS e, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns the columns `e` and `n` and the rows `(a, 1)`, `(b, 2)`, and its `read_as` names `e2`

#### Scenario: Beside a join
- **WHEN** `SELECT UNNEST(c.tags) AS t, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)`, as the statement with `CROSS JOIN UNNEST(c.tags) AS e` added and `e` read does, and its `read_as` names `CROSS JOIN UNNEST(c.tags) AS e`

#### Scenario: A call over a path headed by a relationship name
- **WHEN** `SELECT UNNEST(buyer.tags) AS t, COUNT(*) AS n FROM orders GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries two `read_as` warnings, one for the call and one reading `buyer.tags` as `orders.buyer.tags`

#### Scenario: In a set operation's input
- **WHEN** `SELECT name FROM customers UNION ALL SELECT UNNEST(tags) FROM customers` runs with `forgiving`
- **THEN** it returns `Ann`, `Bob`, `Cy`, `a`, `b`, `b` in any order, the join added to the second input alone

#### Scenario: Two lists, no list, a join condition and no FROM
- **WHEN** `SELECT UNNEST(tags) AS t, UNNEST(ratings) AS r FROM customers CROSS JOIN products`, `SELECT UNNEST(name) AS t FROM customers`, `SELECT o.id FROM orders o JOIN customers c ON UNNEST(c.tags) = 'a'` and `SELECT UNNEST(tags) AS t` run with `forgiving`
- **THEN** each fails as it does without `forgiving`

#### Scenario: A declared unnest
- **WHEN** `orders` declares a custom aggregation named `unnest` and `SELECT unnest(amount) AS t FROM orders` runs with `forgiving`
- **THEN** it returns `30.0` and carries no `read_as` warning

### Requirement: A value member read off a list element is read as the element
`<alias>.value`, where `<alias>` names an `UNNEST` operand over a list field in scope, SHALL be refused with the typed
column error saying the alias is the element itself (`lang/relations` › A member read off an UNNEST alias names the
alias), and SHALL carry the reading of the element as that operand names it, spelled as the statement writes it:
`<alias>` when the operand has no column list, `<alias>.<column>` when it has one. Another member of the alias, and a
member read off the operand's column alias, SHALL carry no reading. An operand over a relationship SHALL be read as
before: `.value` there names its dataset's field or is an unknown column.

#### Scenario: An element alias
- **WHEN** `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries the `read_as` warning with `written` `e.value` and `read_as` `e`

#### Scenario: An operand with a column list
- **WHEN** `SELECT u.value AS t FROM customers CROSS JOIN UNNEST(tags) AS u(tag) ORDER BY 1` runs with `forgiving`
- **THEN** it returns `a`, `b`, `b` and carries the `read_as` warning with `read_as` `u.tag`

#### Scenario: A quoted alias
- **WHEN** `SELECT "El".value AS t FROM customers CROSS JOIN UNNEST(tags) AS "El" ORDER BY 1` runs with `forgiving`
- **THEN** it returns `a`, `b`, `b` and carries the `read_as` warning with `read_as` `"El"`

#### Scenario: In a correlated subquery
- **WHEN** `SELECT c.name FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.tags) AS e WHERE e.value = 'a')` runs with `forgiving`
- **THEN** it returns `Ann` and carries the `read_as` warning for `e.value`

#### Scenario: Another member, and a member off the column alias
- **WHEN** `SELECT e.item AS t FROM customers CROSS JOIN UNNEST(tags) AS e` and `SELECT tag.value AS t FROM customers CROSS JOIN UNNEST(tags) AS u(tag)` run with `forgiving`
- **THEN** each fails as it does without `forgiving`

#### Scenario: A relationship operand
- **WHEN** `SELECT b.value FROM orders o CROSS JOIN UNNEST(o.buyer) AS b` runs with `forgiving`
- **THEN** it fails with the typed column error for an unknown column, as without `forgiving`

### Requirement: A path headed by a relationship name is read from its relation
The refusal of a dotted name headed by a relationship's name in a `FROM` holding joins or in an `UNNEST` path
(`lang/relations` › A path headed by a reached dataset is read from the one relation that reaches it) SHALL carry the
reading its fix names: the same path from the alias of the one relation that has the relationship. A refusal whose fix
names more than one path SHALL carry no reading.

#### Scenario: Beside a join
- **WHEN** `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(Ann, 3)`, `(Bob, 3)`, as `o.buyer.name` does, and carries the `read_as` warning with `written` `buyer.name` and `read_as` `o.buyer.name`

#### Scenario: In an UNNEST path
- **WHEN** `SELECT e AS tag, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(buyer.tags) AS e GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries the `read_as` warning with `read_as` `orders.buyer.tags`

#### Scenario: Two relations have the relationship
- **WHEN** `SELECT buyer.name FROM orders a JOIN orders b ON a.id = b.id` runs with `forgiving`
- **THEN** it fails with the typed column error whose fix names `a.buyer.name` and `b.buyer.name`, as without `forgiving`
