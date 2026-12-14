## ADDED Requirements

### Requirement: A dataset is validated in its loaded form
A dataset read from a stored document SHALL be validated once, in the form it loads as: its Ossie core with every `SLAYER` entry of the dataset and its members applied. No check SHALL read a form without some of those entries. A dataset whose loaded form is valid SHALL load; one whose loaded form is invalid SHALL fail to load with the validation error, following `models/document-isolation`.

#### Scenario: A field allows an aggregation its dataset declares
- **WHEN** a stored `orders` declares the aggregation `geomean` in its `SLAYER` entry, and its field `capped` allows `sum` and `geomean`
- **THEN** `orders` loads, `capped` offers exactly `sum` and `geomean`, and `geomean(orders.capped)` runs

#### Scenario: An invalid loaded form fails to load
- **WHEN** a stored `orders`'s field `capped` allows `geomean`, and neither Ossie core nor any `SLAYER` entry of `orders` declares `geomean`
- **THEN** `orders` fails to load with an error naming `capped` and `geomean`, and the other datasets of its datasource load
