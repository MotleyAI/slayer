## Purpose

The readings of a refused SLayer SQL statement: a written fragment that can mean only one thing, the spelling it is
read as, which refusals carry one, and when a run applies it instead of refusing.

## ADDED Requirements

### Requirement: A refusal with one reading names it as its fix
A refusal of a statement MAY carry one reading: `written`, the fragment as the statement writes it, and `read_as`, the
one spelling it can mean. A refusal SHALL carry a reading only when its fix is that single rewrite of that fragment,
with no alternative and no part left to the author, and the statement with the rewrite made is a statement every SQL
door reads. Through every SQL door a refusal that carries a reading SHALL be the typed error it is without one, its fix
naming `read_as`. The statement with `written` replaced by `read_as` SHALL NOT be refused by that refusal again.

The scenarios of this capability read the **list model**: `customers` (primary key `id`) holds `(1, Ann, gold)` with
the list field `tags` `[a, b]`, `(2, Bob, silver)` with `[b]` and `(3, Cy, gold)` with `NULL`; `orders` (primary key
`id`) holds `(1, customer 1, amount 10.0)` and `(2, customer 2, 20.0)` and declares a many-to-one relationship named
`buyer` to `customers` on `customer_id = id`; `products` holds three rows with a `category` and has no relationship.

#### Scenario: Every door refuses with the reading as its fix
- **WHEN** `SELECT tier AS limit, COUNT(*) AS n FROM customers GROUP BY 1` runs through REST, the CLI, the Python client, the Postgres wire and Flight SQL
- **THEN** each fails with the typed syntax error whose fix names `"limit"`

#### Scenario: The reading made by hand is not refused again
- **WHEN** each refusal of Requirement: A reserved word after AS is read as that name quoted, Requirement: UNNEST written as a call is read as the list's elements, Requirement: A member read off a list element is read as the element and Requirement: A path headed by a relationship name is read from its relation is raised, and its statement runs again with `written` replaced by `read_as`
- **THEN** none fails with that refusal

### Requirement: A forgiving run reads the statement
`execute_slayer_sql` run with `forgiving` (`lang/entry-point`) under the `slayer` conformance SHALL, wherever a refusal
that carries a reading would be raised, read `read_as` in place of `written` and go on, in one pass over the statement.
A statement that then runs SHALL return, warn and fail exactly as the statement written with each `read_as` does, run,
dry-run or explained, and its response SHALL also carry one `read_as` warning (Requirement: A reading is reported as a
read_as warning) for each distinct pair of `written` and `read_as`. A statement that is still refused before any
database is read, by a refusal without a reading or by any later check, SHALL fail with the refusal the statement as
written raises without `forgiving`, its text unchanged. Under `ossie`, and without `forgiving`, no reading SHALL be
made. A reading SHALL never be made where a statement is stored (`lang/stored-statements`).

This is the one exception to the requirements that every SQL door reports the same error (`lang/relations` ›
A name that names nothing suggests the closest visible name; A dotted name headed by a field names the field's fix):
a statement a forgiving run reads is not refused by that run, and every refusal is still reported alike.

#### Scenario: A statement runs as read
- **WHEN** `SELECT tier AS limit, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs with `forgiving`, and `SELECT tier AS "limit", COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs without
- **THEN** both return the columns `limit` and `n` and the rows `(gold, 2)`, `(silver, 1)`, and the first carries one `read_as` warning with `written` `limit` and `read_as` `"limit"`

#### Scenario: Two readings in one statement
- **WHEN** `SELECT e.value AS limit, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries two `read_as` warnings, one for `e.value` and one for `limit`

#### Scenario: A reading written twice warns once
- **WHEN** `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e WHERE e.value <> 'z' GROUP BY e.value ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries one `read_as` warning

#### Scenario: A dry run and an explain
- **WHEN** the first statement of Scenario: A statement runs as read runs with `forgiving` and `dry_run=True`, and with `explain=True`
- **THEN** each answers as the quoted statement does, with the `read_as` warning

#### Scenario: A statement still refused reports its first refusal
- **WHEN** `SELECT tier AS limit, no_such FROM customers`, `SELECT tier AS limit FROM customers WHERE id = $1` with two `parameters`, `SELECT tier AS limit, AGG(id) FROM customers` and `SELECT name FROM customers WHERE id IN (SELECT e.value FROM orders CROSS JOIN UNNEST(buyer.tagz) AS e)` each run with `forgiving`, and without
- **THEN** each pair fails with the same error text, the one the statement as written raises, and no query reaches the database

#### Scenario: The strict conformance reads nothing
- **WHEN** `SELECT tier AS limit, COUNT(*) AS n FROM customers GROUP BY 1` runs with `forgiving` and `conformance="ossie"`
- **THEN** it fails with the typed syntax error whose fix names `"limit"`

### Requirement: A reading is reported as a read_as warning
A reading made SHALL be reported as a warning of kind `read_as` carrying `written` and `read_as` and nothing else, on
the response's warnings and as a Python warning, and SHALL be accepted wherever a response's warnings are read back
(the REST response, the remote Python client). Its sentence SHALL name both spellings and say that a saved statement
needs the second.

#### Scenario: The payload
- **WHEN** `SELECT tier AS limit, COUNT(*) AS n FROM customers GROUP BY 1` runs with `forgiving`
- **THEN** the response's warnings hold `{"kind": "read_as", "written": "limit", "read_as": "\"limit\""}`, a Python warning carrying that payload is emitted, and the response serialized and read back holds the same warning

### Requirement: A reserved word after AS is read as that name quoted
A reserved word written where the grammar reads an alias after an explicit `AS` — a select item's, a relation's, a
subquery's, or an `UNNEST` operand's — SHALL be refused with the typed syntax error saying the word is reserved, and
SHALL carry the reading of the word double-quoted, its letter case as written. A reserved word written as an alias
without `AS`, as a name in an alias's column list, or as a CTE's name SHALL carry no reading.

#### Scenario: A select alias, a relation alias and an UNNEST alias
- **WHEN** `SELECT tier AS Limit, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1`, `SELECT COUNT(*) AS n FROM customers AS limit`, `SELECT COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS order` and `WITH t AS (SELECT tier AS group FROM customers) SELECT COUNT(*) AS n FROM t` run with `forgiving`
- **THEN** the first returns the columns `Limit` and `n`, the others return `3`, `3` and `3`, and each carries the `read_as` warning for its word

#### Scenario: Positions that carry no reading
- **WHEN** `SELECT tier limit, COUNT(*) AS n FROM customers GROUP BY 1` and `SELECT COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS u(limit)` run with `forgiving`
- **THEN** each fails as it does without `forgiving`

#### Scenario: The alias read again unquoted
- **WHEN** `SELECT tier AS limit, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY limit` runs with `forgiving`
- **THEN** it fails with the typed syntax error naming the alias `limit`, as without `forgiving`

### Requirement: UNNEST written as a call is read as the list's elements
`UNNEST(<x>)` written as a call in an expression SHALL be refused as a `FROM` item written as a function, and SHALL
carry the reading `<x>.value`, `<x>` spelled as written, when `<x>` is one list field of a relation in scope and every
`UNNEST` call of that query has the same argument. A query calling `UNNEST` over two different arguments, and a call
whose argument is no list field, SHALL carry no reading.

#### Scenario: A call in the select list
- **WHEN** `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs with `forgiving`, and the same statement reading `tags.value` runs without
- **THEN** both return the same rows, and the first carries the `read_as` warning with `written` `UNNEST(tags)` and `read_as` `tags.value`

#### Scenario: A qualified list, in a CTE and in a filter
- **WHEN** `WITH t AS (SELECT c.name, UNNEST(c.tags) AS tag FROM customers c) SELECT tag, COUNT(*) AS n FROM t GROUP BY 1 ORDER BY 1` and `SELECT name FROM customers WHERE UNNEST(tags) = 'a' ORDER BY 1` run with `forgiving`
- **THEN** each answers as the same statement reading `c.tags.value` or `tags.value` does, with its `read_as` warning

#### Scenario: The same call twice
- **WHEN** `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY UNNEST(tags) ORDER BY 1` runs with `forgiving`
- **THEN** it answers as the statement reading `tags.value` twice does, with one `read_as` warning

#### Scenario: Two lists, and no list
- **WHEN** `SELECT UNNEST(tags) AS t, UNNEST(ratings) AS r FROM customers CROSS JOIN products` and `SELECT UNNEST(name) AS t FROM customers` run with `forgiving`
- **THEN** each fails as it does without `forgiving`

### Requirement: A member read off a list element is read as the element
`<alias>.value`, where `<alias>` names an `UNNEST` operand over a list field in scope, SHALL be refused with the typed
column error saying the alias is the element itself, and SHALL carry the reading of the element as that operand names
it: `<alias>` when the operand has no column list, `<alias>.<column>` when it has one. An operand over a relationship
SHALL be read as before: `.value` there names its dataset's field or is an unknown column.

#### Scenario: An element alias
- **WHEN** `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries the `read_as` warning with `written` `e.value` and `read_as` `e`

#### Scenario: An operand with a column list
- **WHEN** `SELECT u.value AS t FROM customers CROSS JOIN UNNEST(tags) AS u(tag) ORDER BY 1` runs with `forgiving`
- **THEN** it returns `a`, `b`, `b` and carries the `read_as` warning with `read_as` `u.tag`

#### Scenario: In a correlated subquery
- **WHEN** `SELECT c.name FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.tags) AS e WHERE e.value = 'a')` runs with `forgiving`
- **THEN** it returns `Ann` and carries the `read_as` warning for `e.value`

#### Scenario: A relationship operand
- **WHEN** `SELECT b.value FROM orders o CROSS JOIN UNNEST(o.buyer) AS b` runs with `forgiving`
- **THEN** it fails with the typed column error for an unknown column of `customers`, as without `forgiving`

### Requirement: A path headed by a relationship name is read from its relation
The refusal of a dotted name headed by a relationship's name in a `FROM` holding joins or in an `UNNEST` path
(`lang/relations` › A path headed by a reached dataset is read from the one relation that reaches it) SHALL carry the
reading its fix names: the same path from the alias of the one relation that has the relationship. The refusal marked
ambiguous SHALL carry no reading.

#### Scenario: Beside a join
- **WHEN** `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(Ann, 3)`, `(Bob, 3)`, as `o.buyer.name` does, and carries the `read_as` warning with `written` `buyer.name` and `read_as` `o.buyer.name`

#### Scenario: In an UNNEST path
- **WHEN** `SELECT e AS tag, COUNT(*) AS n FROM orders CROSS JOIN UNNEST(buyer.tags) AS e GROUP BY 1 ORDER BY 1` runs with `forgiving`
- **THEN** it returns `(a, 1)`, `(b, 2)` and carries the `read_as` warning with `read_as` `orders.buyer.tags`

#### Scenario: Two relations have the relationship
- **WHEN** `SELECT buyer.name FROM orders a JOIN orders b ON a.id = b.id` runs with `forgiving`
- **THEN** it fails with the typed column error marked ambiguous, as without `forgiving`
