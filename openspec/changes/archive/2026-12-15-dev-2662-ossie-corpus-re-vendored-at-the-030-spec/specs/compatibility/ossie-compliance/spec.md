## MODIFIED Requirements

### Requirement: The compliance page states what the gate proves
The compliance page SHALL claim Ossie Layer 3 under `conformance="ossie-l3"` on a database if and only if every wide-table cell on that database passes, stating that expressions inside a query are subject to the listed Layer 1 gaps, and SHALL otherwise state that Layer 3 is not claimed there and list every planned wide-table case. For Layer 1 it SHALL report, per database, the counts of pass, refused and gap cells, and list every refused and gap construct. It SHALL claim full Layer 1 if and only if no REQUIRED cell is a gap or a refusal. For Layer 2 it SHALL report, per database, the counts of pass, refused and gap query-case cells; list every planned or refused query case, Appendix A example and generated join family; and list each open claim condition (exact results for aggregates over exact numerics) as planned. It SHALL state that measures are discoverable through standard metadata on the SQL API and Flight SQL (`facade/discovery`, `lang/discovery`), and SHALL NOT list measure discovery as an open claim condition. It SHALL claim Layer 2 under `conformance="ossie-l2"` on a database if and only if every Layer 2 cell on that database passes and no claim condition is open, and SHALL otherwise state that Layer 2 is not claimed. The page SHALL name the corpus revision it was measured against. A check SHALL assert that the page's lists, counts and claims equal the gate's declarations.

#### Scenario: The full Layer 1 claim follows the gaps
- **WHEN** the last REQUIRED gap is declared pass
- **THEN** the page check fails until the page claims full Layer 1

#### Scenario: The Layer 3 claim names every database
- **WHEN** the page check reads the Layer 3 row
- **THEN** it names exactly the Tier-1 databases on which every wide-table cell passes, all nine when no wide-table cell is a gap

#### Scenario: Layer 3 is not claimed while a case is planned
- **WHEN** a wide-table case is declared gap on a database
- **THEN** the page states that Layer 3 is not claimed on that database and lists the case as planned

#### Scenario: Layer 2 is not claimed while a case is planned
- **WHEN** a query case is declared gap on any database, or a claim condition is open
- **THEN** the page states that Layer 2 is not claimed and lists the case or condition as planned

#### Scenario: The Layer 2 counts follow the declarations
- **WHEN** a query case's declaration on a database changes from gap to pass
- **THEN** the page check fails until that database's Layer 2 counts and the planned list agree with the declarations

#### Scenario: Measure discovery is no longer open
- **WHEN** the page check reads the open claim conditions
- **THEN** exact numerics is the only one, the page still states that Layer 2 is not claimed, and it describes measure discovery as delivered

## ADDED Requirements

### Requirement: The corpus is vendored at one upstream commit
The corpus provenance SHALL name exactly one apache/ossie commit, and every vendored file SHALL be that commit's blob at its path. Re-vendoring SHALL refresh every managed path at once; no re-vendor of a part of the corpus SHALL exist. The schema copies the package ships SHALL equal the corpus's copies, except a copy held at an earlier revision while the issue that aligns SLayer with it is open; that copy's identity check SHALL be a strict expected failure naming the issue.

#### Scenario: One commit
- **WHEN** the provenance is read
- **THEN** it names one commit and no other revision, and every listed file's blob sha matches its vendored bytes

#### Scenario: A held packaged schema
- **WHEN** the packaged `ontology.json` is held at its pre-freeze bytes while the Layer 4 alignment is open
- **THEN** its identity check with the corpus copy is a strict expected failure naming that issue, which fails the run once the two copies agree

### Requirement: The corpus drift check compares the managed set
The drift check SHALL compare the corpus provenance with the managed set at an upstream revision, `main` unless one is named: every upstream file under a managed path that the corpus lacks, every vendored file upstream no longer has, every vendored file whose upstream content differs and every listed file missing from the corpus SHALL each be reported by path, and any of them SHALL fail the check as drift. A difference in the schema's formatting alone SHALL NOT be drift. The check SHALL fail as a fetch failure, distinct from drift, only when an upstream request fails or returns an incomplete listing.

#### Scenario: A file upstream removed
- **WHEN** a vendored file is absent from upstream's tree at the compared revision
- **THEN** the check reports the file as removed upstream and fails as drift, not as a fetch failure

#### Scenario: A file upstream added
- **WHEN** upstream holds a file under a managed path that the corpus lacks
- **THEN** the check reports the file as added upstream and fails as drift

#### Scenario: A changed file
- **WHEN** a vendored file's upstream content differs
- **THEN** the check prints the file's diff and fails as drift

#### Scenario: A reformatted schema
- **WHEN** upstream's schema differs from the vendored one only in key order or whitespace
- **THEN** the check reports no drift

#### Scenario: A named revision
- **WHEN** the check runs against the commit the provenance names
- **THEN** it compares with that commit's tree and content and reports no drift

#### Scenario: A vendored file missing locally
- **WHEN** a file the provenance lists is missing from the corpus
- **THEN** the check reports it by path and fails as drift

#### Scenario: An upstream request fails
- **WHEN** the tree request fails, or returns a truncated listing
- **THEN** the check fails as a fetch failure

### Requirement: A re-vendor surfaces each new failure as a gap
Every check of the vendored corpus that a re-vendor newly fails, and that SLayer does not meet yet, SHALL be a strict expected failure naming the issue that will make it pass, asserted by error class; such a check that passes SHALL fail the run. No check SHALL fail while the gate's suites are collected. A check that pins the corpus's contents (counts, manifests, declarations) SHALL be updated to the new contents where SLayer's behaviour is the specified one, never marked an expected failure.

#### Scenario: A new failure names its issue
- **WHEN** a corpus document that uses a structured table source fails to load after the re-vendor
- **THEN** each check it fails is a strict expected failure naming the Layer 1 documents issue

#### Scenario: A gap that starts passing
- **WHEN** a check declared an expected failure passes
- **THEN** the run fails until the expected failure is removed

#### Scenario: Collection succeeds
- **WHEN** the gate's suites are collected over the re-vendored corpus
- **THEN** no collection error occurs
