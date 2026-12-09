## MODIFIED Requirements

### Requirement: The compliance page states what the gate proves
The compliance page SHALL claim full Ossie Layer 3 under `conformance="ossie-l3"` on every Tier-1 database, stating that expressions inside a query are subject to the listed Layer 1 gaps. For Layer 1 it SHALL report, per database, the counts of pass, refused and gap cells, and list every refused and gap construct. It SHALL claim full Layer 1 if and only if no REQUIRED cell is a gap or a refusal. For Layer 2 it SHALL report, per database, the counts of pass, refused and gap query-case cells; list every planned or refused query case, Appendix A example and generated join family; and list each open claim condition (exact results for aggregates over exact numerics) as planned. It SHALL state that measures are discoverable through standard metadata on the SQL API and Flight SQL (`facade/discovery`, `lang/discovery`), and SHALL NOT list measure discovery as an open claim condition. It SHALL claim Layer 2 under `conformance="ossie-l2"` on a database if and only if every Layer 2 cell on that database passes and no claim condition is open, and SHALL otherwise state that Layer 2 is not claimed. The page SHALL name the corpus revision it was measured against. A check SHALL assert that the page's lists, counts and claims equal the gate's declarations.

#### Scenario: The full Layer 1 claim follows the gaps
- **WHEN** the last REQUIRED gap is declared pass
- **THEN** the page check fails until the page claims full Layer 1

#### Scenario: The Layer 3 claim names every database
- **WHEN** the page check reads the Layer 3 row
- **THEN** it claims conformance on all nine Tier-1 databases

#### Scenario: Layer 2 is not claimed while a case is planned
- **WHEN** a query case is declared gap on any database, or a claim condition is open
- **THEN** the page states that Layer 2 is not claimed and lists the case or condition as planned

#### Scenario: The Layer 2 counts follow the declarations
- **WHEN** a query case's declaration on a database changes from gap to pass
- **THEN** the page check fails until that database's Layer 2 counts and the planned list agree with the declarations

#### Scenario: Measure discovery is no longer open
- **WHEN** the page check reads the open claim conditions
- **THEN** exact numerics is the only one, the page still states that Layer 2 is not claimed, and it describes measure discovery as delivered
