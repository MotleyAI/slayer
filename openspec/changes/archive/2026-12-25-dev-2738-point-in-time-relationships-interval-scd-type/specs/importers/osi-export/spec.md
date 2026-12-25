## ADDED Requirements

### Requirement: Conditioned relationships and range keys export only in the SLAYER extension

A relationship with a condition SHALL NOT export as an Ossie relationship; it SHALL travel in the `SLAYER` extension
and be reported, naming the relationship and the condition. A dataset's range keys SHALL travel in the dataset's
`SLAYER` entry and SHALL NOT be reported. With extensions disabled, both SHALL be omitted, and each conditioned
relationship and each range key SHALL be reported.

#### Scenario: Export with extensions

- **WHEN** a datasource holding `orders.tier_at_sale` (a condition) and `tier_history` (a range key) is exported
- **THEN** the document has no relationship from `orders` to `tier_history`, the `SLAYER` entries hold the
  relationship and the range key, the report names `tier_at_sale`, and importing the export into an empty datasource
  restores both

#### Scenario: Export without extensions

- **WHEN** the same datasource is exported with `--no-extensions`
- **THEN** the document holds neither, and the report names the relationship and the range key
