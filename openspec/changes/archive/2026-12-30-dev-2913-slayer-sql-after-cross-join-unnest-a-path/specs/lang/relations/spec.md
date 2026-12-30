## ADDED Requirements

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
