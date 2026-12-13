## MODIFIED Requirements

### Requirement: Naming and metadata of dotted references
An unaliased saved-metric reference SHALL surface under the key `<anchor>.<route>.<metric>`, its route canonically spelled and every name in its declared spelling, whatever case it is written in (`customers.aov` for `CUSTOMERS.AOV`), never prefixed by the population. An alias SHALL win and key as itself. The saved metric's declared `datatype` SHALL be inherited with the same precedence as before (query-level type, then saved type, then inference); its `label` and `description` SHALL be inherited with the same precedence (the query entry's, then the saved metric's, then `queries/column-metadata` inheritance). Format derives from the bound result exactly as for the hand-expanded form.

#### Scenario: Implicit name is the dotted path
- WHEN a query with `population: "orders"` selects `customers.aov` without an alias
- THEN the result column key is `customers.aov`, and an alias `x` makes it `x`

#### Scenario: Implicit name takes the declared spelling
- **WHEN** a query with `population: "orders"` selects `orders.CUSTOMERS.AOV` without an alias, and a stage on `orders` selects it too
- **THEN** the result column key is `orders.customers.aov`, and the stage names its column `customers__aov`

#### Scenario: Saved type is inherited
- WHEN the target saved metric declares an explicit `datatype`
- THEN the reference's result column carries that type unless the query entry overrides it

#### Scenario: Saved label and description are inherited
- **WHEN** a query with `population: "orders"` selects `customers.aov`, saved with the label "AOV" and the description "Average order value", once bare and once as `{"metric": "customers.aov", "alias": "x", "label": "Mean order"}`
- **THEN** `customers.aov` is labelled "AOV", `x` is labelled "Mean order", and both carry the description "Average order value"
