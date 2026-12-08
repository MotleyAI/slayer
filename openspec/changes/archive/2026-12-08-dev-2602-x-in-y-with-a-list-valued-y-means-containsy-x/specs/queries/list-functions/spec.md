## ADDED Requirements

### Requirement: List-membership spellings take only lists

`x IN y`, `x NOT IN y` and `x = ANY(y)` SHALL be list membership only. When SLayer types `y` as a list, each SHALL equal `contains(y, x)` (negated for `NOT IN`) in value, typing, element coercion, NULLs and the databases that run it. When `y` is not typed as a list — `TEXT`, a number, any other scalar, or a value whose type SLayer cannot decide — the query SHALL fail at plan time with a typed list error naming the spelling as written and suggesting `contains(y, x)` for a substring test and `x IN ('a', 'b')` for a value list; `contains(y, x)` itself SHALL keep its substring meaning over `TEXT`. A saved definition using such a spelling over a non-list SHALL fail as every list typing error of a saved definition does.

#### Scenario: Membership spelled with in
- **WHEN** a dimension is `'go' IN skills` and another `'go' = ANY(skills)`
- **THEN** each is TRUE for Ann and Eve, FALSE for Bob and Cid, and NULL for Dee

#### Scenario: Absence spelled with not in
- **WHEN** a query measures `count(*)` with the filter `'go' NOT IN skills`
- **THEN** it returns 2 (Bob and Cid)

#### Scenario: TEXT on the right is refused
- **WHEN** a filter is `'A' IN team`, and another `'A' = ANY(team)`, on the `TEXT` column `team`
- **THEN** each fails at plan time with a typed list error naming its spelling and suggesting `contains(team, 'A')`

#### Scenario: A number on the right is refused
- **WHEN** a filter is `1 IN id`
- **THEN** it fails at plan time with a typed list error naming `IN`

#### Scenario: A database without lists
- **WHEN** a filter is `'go' IN skills` on SQLite
- **THEN** it fails with the typed list error `contains(skills, 'go')` fails with there

#### Scenario: Membership in a collected list
- **WHEN** a query on the Jaffle Shop demo with population `customers` filters `'cancelled' NOT IN collect(orders.status, partition_by=customers.id)`
- **THEN** it keeps the customers `NOT contains(collect(orders.status, partition_by=customers.id), 'cancelled')` keeps, which are the customers with no cancelled order, those with no orders included
