## MODIFIED Requirements

### Requirement: Every listed column is selectable under each conformance
Every field a wire catalog lists SHALL be selectable alone with `SELECT <field> FROM <schema>.<table>` under each
conformance, returning its values with the listed type. Every measure it lists SHALL be selectable with
`SELECT AGG(<measure>) FROM <schema>.<table>` under each conformance, and bare under `slayer`, returning its value with
the listed base type.

#### Scenario: Every column of every relation
- **WHEN** each column listed for the scott model is selected as above over the Postgres wire and over Flight SQL, under `slayer` and under `ossie`
- **THEN** every selection succeeds and returns values of the listed type
