## MODIFIED Requirements

### Requirement: The translator never reads a member by an alias
Every `order` key of a root field's query, a client's `orderBy` entry and a tie-breaker alike, SHALL be the qualified text of the member it orders by, as the query language's writer writes it; a column alias SHALL be only a result key, and every query variable the translator adds SHALL start with `__slayer_` and SHALL differ from every query variable of the datasets the schema is built from and from every variable the client passes. A dataset member of any name SHALL therefore be selected, filtered and ordered as `POST /query` selects, filters and orders it, whatever other members are selected beside it. With the content capture, `slayer.graphql.root_field.query` SHALL carry these keys and aliases.

#### Scenario: A field named like an old alias
- **WHEN** dataset `t` has the fields `id` and `_d1` with the rows (1, 30), (2, 20) and (3, 10), and a client selects `ds { t(orderBy: [{id: DESC}]) { _d1 id } }`, then the same with `id: ASC`
- **THEN** the ids come back as 3, 2, 1 and then as 1, 2, 3, and `extensions` holds no warning

#### Scenario: A field named like an old metric alias
- **WHEN** dataset `t` has the field `_m0` and the saved metric `total` (`sum(_m0)`), and a client selects `ds { t(orderBy: [{total: DESC}]) { id total } }`, then filters `where: {_m0: {gt: 5}}`
- **THEN** each answer equals the answer of `POST /query` for the same question

#### Scenario: A tie-breaker named like a field
- **WHEN** dataset `t` has the fields `id` and `_d1` with the rows (3, 10), (2, 10) and (1, 30), and a client selects `ds { t(orderBy: [{_d1: ASC}]) { _d1 id } }`
- **THEN** the ids come back as 2, 3, 1, and `extensions` holds no warning

#### Scenario: A dataset variable named like a translator variable
- **WHEN** dataset `orders` has the filter `status <> '{__slayer_w0}'` with the default `cancelled` for `__slayer_w0`, and a client selects `ds { orders(where: {amount: {gt: 5}}) { id } }`
- **THEN** the answer equals the answer of `POST /query` for the filter `amount > 5` with no variables passed, and the query's variables hold `5` under a name other than `__slayer_w0`
