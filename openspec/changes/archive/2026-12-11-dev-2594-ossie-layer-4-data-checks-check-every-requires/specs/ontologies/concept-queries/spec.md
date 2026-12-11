## ADDED Requirements

### Requirement: Conditions are two-valued
Every condition of a rule, `derived_by` and `requires` alike, SHALL be read as Ossie reads a formula: an atom — a comparison, `IN`, a fact or an existence test — SHALL be true or false, never unknown. An atom SHALL be false when a path it reads reaches no link, or when an operand has no value (a function or arithmetic over present values that yields none, a division by zero the database does not refuse). `NOT`, `AND` and `OR` SHALL combine atoms as two-valued logic does.

#### Scenario: NOT over a missing link
- **WHEN** `Person.modest` is derived by `NOT (Person.monthly_income > 500)` and a person has no `monthly_income` link
- **THEN** that person is `modest`

#### Scenario: OR over a missing link
- **WHEN** `Person.flagged` is derived by `Person.monthly_income > 500 OR Person.files_single` and a single filer has no `monthly_income` link
- **THEN** that person is `flagged`

#### Scenario: An operand without a value
- **WHEN** `Person.odd` is derived by `NOT (NULLIF(Person.earns, 4000) > 0)` and a person earns `4000`
- **THEN** that person is `odd`

## MODIFIED Requirements

### Requirement: Row rules derive a relationship
A `derived_by` entry of a relationship SHALL be evaluated as a row rule when it is a condition on the first role in which every other role is bound: by `Role == <expression>`, by `path(Role)`, or, for the last role, as the value of the entry itself. Roles SHALL be named by their effective names. A condition SHALL combine comparisons of expressions, paths and facts read as existence tests, `EXISTS`, `AND`, `OR` and `NOT`; a variable bound by `variable == <expression>` SHALL stand for that expression, and a path from a bound role's variable SHALL continue from the path that role is bound to. Two paths reaching an entity SHALL compare, with `==`, `=`, `!=` or `<>`, as their objects do: equal when every identifying value is equal. A fact whose argument reaches an entity SHALL hold when its path reaches that object. Every path SHALL start from the first role or from a bound role, and every hop of it SHALL be declared `ManyToOne` or `OneToOne` in the direction walked, save the last hop of a path read only as an existence test. The rule SHALL derive one link per object of the first role for which the condition holds and every bound role is not NULL.

#### Scenario: A rate from conditions
- **WHEN** `Person.taxed_at` is derived by `Person.files_single AND Person.earns <= 11925 AND TaxRate == 10.0` and a concept query has dimensions `Person.nr` and `Person.taxed_at`
- **THEN** each single filer earning at most 11925 holds `10.0`, and every other person NULL

#### Scenario: A value from arithmetic and a local variable
- **WHEN** `Person.annual_income` is derived by `monthly == Person.monthly_income AND annual_income == monthly * 12`
- **THEN** `Person.annual_income` reads twelve times the monthly income, and NULL for a person with none

#### Scenario: The last role as the entry's value
- **WHEN** `Person.annual_income` is derived by `Person.monthly_income * 12`
- **THEN** it reads as in the scenario above

#### Scenario: An entity comparison
- **WHEN** unary `Person.own_parent` is derived by `Person.child_of == Person`, and unary `Person.own_child` by `Person.child_of(Person)`
- **THEN** each links exactly the persons recorded as their own parent

#### Scenario: A path from a bound role
- **WHEN** `Person.rich_parent`, with role `Person` named `rich_parent` and declared `ManyToOne`, is derived by `rich_parent == Person.child_of AND rich_parent.earns > 10000`
- **THEN** each person is linked to their parent exactly when that parent earns more than 10000

## REMOVED Requirements

### Requirement: Reading requires through the formula reader changes no check
**Reason**: `ontologies/ontology-use` now checks every `requires` entry the formula compiler reads, so the checks and the not-checked list change by design.
**Migration**: None for stored ontologies; read the new `rule` findings and the typed `not_checked` reasons (`ontologies/ontology-use` › Rules are checked against the data, › Every rule not checked is listed with its reason).
