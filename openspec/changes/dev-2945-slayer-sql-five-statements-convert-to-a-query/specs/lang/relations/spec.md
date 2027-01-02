## ADDED Requirements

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
