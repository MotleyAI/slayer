## ADDED Requirements

### Requirement: A composite assigns its members' axes

A member read through a `shared` composite that marks a shared relationship `time` SHALL take, as its axis, the field
the composite binds to that relationship for it, in place of its stored default; a member that leaves it unbound SHALL
have no axis there. The assignment SHALL hold for references through the composite and for nothing else: the same
dataset read directly, in the same query object or any other, SHALL keep its own axis, and two composites MAY bind
one dataset differently. The composite itself SHALL reach the spine through its time shared relationship. No query
input SHALL set a dataset's axis. Scenarios use the composite shop and `sales` of `models/composite-datasets`.

#### Scenario: A member placed by its bound field
- **WHEN** a query groups by `time_spine.timestamp` month over 2025-01-01 to 2025-05-31 and selects
  `sum(sales.returns.amount)`
- **THEN** it returns 30 in February and 10 in April, and NULL in the other three months

#### Scenario: The same dataset read directly beside it
- **WHEN** the same query also selects `sum(returns.amount)`
- **THEN** that column is 30 in January and 10 in April, and the first column is unchanged

#### Scenario: Gaps are filled through the composite
- **WHEN** a query with population `sales` groups by `time_spine.timestamp` month over 2025-01-01 to 2025-06-30 and
  selects `count(sales.*)`
- **THEN** it returns six rows, with 0 for June

#### Scenario: Two composites, two axes
- **WHEN** a second `shared` composite binds `returns` on `return_date`, and one query selects the returns sum through
  each composite by spine month
- **THEN** it runs, the first column placing return 20 in February and the second in January

#### Scenario: An axis from outside is refused
- **WHEN** a query's `extensions` entry for `returns` carries a time-axis setting
- **THEN** construction fails naming the key
