## MODIFIED Requirements

### Requirement: Colliding derived keys fail loudly

Two *different* unnamed formulas in one query node whose derived keys coincide
SHALL raise a clear error naming both formulas and the remedy (set `alias`);
identical formulas SHALL merge into one result column. A saved-metric reference
listed more than once without an alias SHALL merge the same way. Entries merging
into one result column SHALL agree on their resolved label, description and
coerced type (`queries/column-metadata`); otherwise the query SHALL fail with an
error suggesting an alias.

#### Scenario: Different formulas, same derived key

- **WHEN** unnamed measures `sum(a) / sum(b)` and `sum(a) * sum(b)` appear in one query
- **THEN** the query fails with an error naming both formulas and suggesting an alias

#### Scenario: Identical formulas merge

- **WHEN** the same unnamed formula appears twice in one query
- **THEN** the result contains that column once and no error is raised

#### Scenario: A repeated saved metric merges

- **WHEN** a query selects `orders.order_count` twice, or `orders.order_count` beside `{"metric": "orders.order_count", "label": "Orders"}` where "Orders" is the saved metric's label
- **THEN** the result contains `orders.order_count` once, labelled "Orders", and no error is raised

#### Scenario: Identical formulas with conflicting metadata

- **WHEN** the same unnamed formula or saved-metric reference appears twice with a different resolved `label`, `description` or coerced `datatype`
- **THEN** the query fails with an error suggesting an alias (set `alias`)
