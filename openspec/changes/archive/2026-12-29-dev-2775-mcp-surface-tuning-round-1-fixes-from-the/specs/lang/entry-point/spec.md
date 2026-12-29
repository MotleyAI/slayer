## ADDED Requirements

### Requirement: A statement's list refusal or warning reads the elements with UNNEST
When the native query a statement converts to is refused for reading a list field as a scalar — an aggregation other
than `count` or `count_distinct` over it, a comparison with a scalar or by `<`, `<=`, `>`, `>=` or `BETWEEN`, `IN` a
list of scalars, a scalar function's argument, or an `ORDER BY` key — the refusal's fix SHALL read the field's elements
with `CROSS JOIN UNNEST(<field>) AS <element>` in `FROM` and apply the refused operation to the element, the field
spelled as the statement writes it in the query, CTE or subquery that reads it. When the refused operand is no field
(an expression or a call returning a list), the fix SHALL say to read the list's elements, naming no spelling. A
statement grouping by a list field or counting its distinct element sets SHALL carry the element alternative of its
warning in the same form. The refusal's place SHALL name the list field as written, never its element spelling. Neither
the fix, the place nor the warning SHALL name `<field>.value`, a query object's key or a name SLayer minted. A native
query's refusal and warning SHALL keep the element spelling `<field>.value`.

#### Scenario: An aggregate over a list
- **WHEN** a dataset `products` holds the list field `ratings` of `DOUBLE` elements and `SELECT category, AVG(ratings) AS r FROM products GROUP BY 1` runs, on a database with native lists
- **THEN** it fails with the list type error, its fix naming `CROSS JOIN UNNEST(ratings)` and an `AVG` over the element, and not naming `ratings.value`

#### Scenario: A qualified field in a CTE
- **WHEN** `WITH t AS (SELECT p.category, MAX(p.ratings) AS m FROM products p GROUP BY 1) SELECT * FROM t` runs
- **THEN** its fix names `CROSS JOIN UNNEST(p.ratings)`

#### Scenario: An ORDER BY key that is a list
- **WHEN** a dataset `customers` holds the list field `tags` and `SELECT tags AS tag, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs
- **THEN** it fails with the list type error naming `tags` as the order key, never `tags.value`, its fix naming `CROSS JOIN UNNEST(tags)`

#### Scenario: A comparison, IN and a function over a list
- **WHEN** `SELECT id FROM customers WHERE tags > 'a'`, `SELECT id FROM customers WHERE tags IN ('a', 'b')` and `SELECT upper(tags) AS u FROM customers` run
- **THEN** each fails with the list type error whose fix names `CROSS JOIN UNNEST(tags)` and not `tags.value`

#### Scenario: An operand that is no field
- **WHEN** a statement aggregates `MAX` over an expression returning a list
- **THEN** it fails with the list type error whose fix says to read the list's elements and names neither `UNNEST(` nor `.value`

#### Scenario: Grouping by a list warns in SQL terms
- **WHEN** `SELECT tags AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** it returns rows and its warning names `CROSS JOIN UNNEST(tags)` and not `tags.value`

#### Scenario: A native query keeps the element spelling
- **WHEN** `{"population": "products", "dimensions": ["products.category"], "metrics": ["avg(products.ratings)"]}` runs
- **THEN** it fails with the list type error whose fix names the element spelling `ratings.value`, as today
