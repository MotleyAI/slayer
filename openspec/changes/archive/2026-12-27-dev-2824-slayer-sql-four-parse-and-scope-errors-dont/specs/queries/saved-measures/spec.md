## MODIFIED Requirements

### Requirement: Unresolvable dotted names name both namespaces
A dotted reference whose terminal segment matches neither a column nor a saved measure on the terminal model SHALL fail with an error that names the terminal model, lists or suggests close matches from both its columns and its saved measures, compared ignoring letter case, and never suggests an aggregation suffix for a name that is not a column.

#### Scenario: Neither column nor measure
- WHEN a query references `customers.typo` and `typo` matches nothing on `customers`
- THEN the error names `customers`, mentions both namespaces, and offers close-match suggestions where available

#### Scenario: A close match of another case
- **WHEN** a query references `customers.REGON` and `customers` has the field `region`
- **THEN** the error suggests `region`
