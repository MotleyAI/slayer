## ADDED Requirements

### Requirement: WITH EXTEND extends a composite dataset as the statement reads it
An `EXTEND` entry naming a composite dataset SHALL extend the dataset the statement reads under that name: a
relationship's keys SHALL name the fields the composite exposes, and the statement SHALL return what the native query
with the same `extensions` entry returns. An entry the native query refuses SHALL fail with the native error.

#### Scenario: A relationship keyed on a composite's field
- **WHEN** `WITH EXTEND pc (RELATIONSHIP TO customers ON (customer_id) = (id)) SELECT pc.customer_id FROM pc` runs, `pc` a composite dataset exposing `customer_id`, defined in turn by a key, by a shared field, and over a base member
- **THEN** each returns the rows of the native query with that extension

#### Scenario: A key the composite does not expose
- **WHEN** the same statement keys the relationship on `(no_such_field)`
- **THEN** it fails with the error the native query with that extension fails with
