## MODIFIED Requirements

### Requirement: Identifiers and quoted identifiers

A bare identifier or dotted path SHALL name a column, measure, alias or join path as before. A double-quoted name (`"order total"`, `customers."Region"`) SHALL be an identifier in every identifier position, with `""` standing for one `"` inside it. A name beginning `__slayer_` SHALL be an identifier like any other, quoted or not. A double-quoted name that resolves to nothing SHALL fail with the unresolved-reference error plus a hint that strings use single quotes.

#### Scenario: Quoted column name

- **WHEN** model `orders` has a column named `order total` and a query has measure `sum("order total")`
- **THEN** it sums that column

#### Scenario: Quoted segment in a dotted path

- **WHEN** a query on `orders` has dimension `customers."Region"` and `customers` has a column named `Region`
- **THEN** it groups by that column

#### Scenario: Double-quoted string hint

- **WHEN** a query on `orders` filters `status = "paid"` and no column or alias is named `paid`
- **THEN** it fails with the unresolved-reference error naming `paid` and stating that strings use single quotes

#### Scenario: An identifier starting with the internal prefix

- **WHEN** model `orders` has a column named `__slayer_x` and a query has the measures `sum(__slayer_x)` and `sum("__slayer_x")`
- **THEN** both parse and sum that column
