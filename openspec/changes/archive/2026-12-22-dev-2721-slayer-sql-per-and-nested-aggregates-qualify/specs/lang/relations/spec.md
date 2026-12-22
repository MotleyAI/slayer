## ADDED Requirements

### Requirement: UNNEST reads a list's elements or a relationship's rows as a joined operand
`UNNEST(<path>) [AS] alias [(column)]` SHALL be read as a join operand of `CROSS JOIN`, `[INNER] JOIN … ON` and
`LEFT [OUTER] JOIN … ON`, and as the `FROM` of a subquery, `<path>` reading a row of a relation to its left or of an
enclosing query, resolved as any column reference is. Its rows SHALL be, for each such row:
- for a relationship path, of any cardinality, the rows of the dataset the path reaches (`queries/joined-relations` ›
  An unnest operand reads a path's rows per row of an earlier alias);
- for a list field, its list child's rows (`queries/list-children`): one per non-NULL element, repeats kept.

The statement's rows SHALL be SQL's rows: `CROSS JOIN` and `JOIN … ON` drop a row with no operand rows, `LEFT JOIN …
ON TRUE` keeps it null-padded; `COUNT(*)` SHALL count the joined rows, and `AGG` of a relation's measure SHALL count
each of that relation's rows once per group (`lang/measures` › AGG over a join counts each source row of its relation
once). A list operand SHALL have one column, the element, named by `column`, else by `alias`; a relationship
operand's columns SHALL be its dataset's fields and measures. Each of these SHALL fail with a typed error naming the
construct, before any database is read: `UNNEST` of a field that is no list; a path that no relation to its left or
enclosing query begins; a column list on a relationship operand, or of more than one column; `RIGHT` or `FULL JOIN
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
