## MODIFIED Requirements

### Requirement: Ontologies are checked when saved
An ontology document SHALL be refused when saved, with every problem listed and each naming its concept, relationship or role, when it fails any of: validation against the vendored upstream `ontology/ontology.json` (with every schema reference resolved locally, never over the network); any check upstream Ossie's validator (`validation/validate.py`, `validate_ontology`) makes; a concept named in `extends` or a role that is neither declared nor one of the built-ins `Any`, `Boolean`, `Date`, `DateTime`, `Decimal`, `Float`, `Integer`, `String`; a concept declared twice; a relationship name repeated within its concept; two roles of one relationship with the same effective name, where the first role's effective name is its concept's name and each further role's is its `name`, else its concept's name; an `extends` cycle; a ValueType extending an EntityType or not reaching a built-in; an EntityType extending a ValueType or a built-in; an `iri` written as a QName whose prefix is not declared in `prefixes`, classified as upstream's validator classifies it; an `identify_by` entry that does not name a binary relationship declared on the concept or a concept it extends; a `verbalizes` pattern that does not name each role of its relationship exactly once, in any order; a relationship declaring `multiplicity: OneToOne` whose arity (its roles plus one) is not two, or declaring `multiplicity: ManyToOne` whose arity is below two, a relationship declaring no `multiplicity` being neither; a `requires` entry of the document, or a `derived_by` or `requires` entry of a concept or relationship, that holds nothing, as upstream's validator decides it (only whitespace, comments or semicolons), one problem per entry naming its owner, its key and its position. A pattern SHALL name a role as `{P}`, where `P` is the concept playing it, or as `{P:n}` when the role has the name `n`; the first role is played by the concept the relationship is declared under and has no name. Whitespace inside the braces SHALL be ignored and the parts compared exactly. One problem SHALL be listed per placeholder naming no role of the relationship, per role named more than once and per role not named, each naming the relationship, the pattern's position and the role. Names SHALL be compared as Ossie compares identifiers, except inside a `verbalizes` pattern. A refused ontology SHALL store nothing.

#### Scenario: Every problem is listed
- **WHEN** an ontology declares concept `Order` extending undeclared `Thing`, and concept `Line` whose `identify_by` names `order`, a ternary relationship
- **THEN** it is refused naming both problems, and nothing is stored

#### Scenario: Inherited identifier
- **WHEN** `sap_business_partner.ontology.yaml`, whose `Customer` extends `BusinessPartner` and declares `identify_by: [ nr ]` with `nr` declared on `BusinessPartner`, is saved
- **THEN** it is accepted

#### Scenario: Ambiguous roles
- **WHEN** a relationship `ships_to` under `Store` has the single role `concept: Store` with no `name`
- **THEN** the ontology is refused naming `Store.ships_to` and the repeated role name `Store`

#### Scenario: Full IRIs and QNames
- **WHEN** an ontology declares prefix `foaf` and carries the iris `foaf:Person`, `http://schema.org/Person`, `urn:isbn:0451450523` and `ex:Thing`
- **THEN** it is refused naming only the undeclared prefix `ex`

#### Scenario: Value type cycle
- **WHEN** `A` extends `B` and `B` extends `A`
- **THEN** the ontology is refused naming the cycle

#### Scenario: Verbalizations in any role order
- **WHEN** relationship `Store.ships_to_in_days`, with roles `concept: Store, name: destination` and `concept: NrDays`, verbalizes `{Store:destination} receives shipments from { Store } in {NrDays}`
- **THEN** the ontology is accepted

#### Scenario: A verbalization that repeats, misses or invents a role
- **WHEN** that relationship instead verbalizes `{Store} ships to {Store} in {NrDays}` and `{_} ships to {Store:destination}`
- **THEN** the ontology is refused naming, for pattern 0, `{Store}` named twice and `{Store:destination}` not named, and for pattern 1, `{_}` as no role of `Store.ships_to_in_days` and `{Store}` and `{NrDays}` not named

#### Scenario: Placeholders compare exactly
- **WHEN** relationship `Person.earns`, with the role `concept: Salary`, verbalizes `{person} earns {Salary}`
- **THEN** the ontology is refused naming `{person}` as no role of `Person.earns` and `{Person}` not named

#### Scenario: A OneToOne relationship that is not binary
- **WHEN** relationship `Order.purchased_on`, with the roles `concept: String` and `concept: Date`, declares `multiplicity: OneToOne`
- **THEN** the ontology is refused naming `Order.purchased_on`, its arity 3 and `OneToOne`, and nothing is stored

#### Scenario: A ManyToOne relationship without roles
- **WHEN** relationship `Order.is_big`, with no roles, declares `multiplicity: ManyToOne`
- **THEN** the ontology is refused naming `Order.is_big`, its arity 1 and `ManyToOne`

#### Scenario: Multiplicities that fit their arity
- **WHEN** a binary relationship declares `OneToOne`, a ternary one declares `ManyToOne` and a unary one declares no `multiplicity`
- **THEN** the ontology is accepted

#### Scenario: An empty rule expression
- **WHEN** an ontology's document `requires` holds `"   "`, concept `Order`'s `requires` holds `-- todo` and `Order.nr > 0`, and relationship `Order.nr`'s `derived_by` holds `;` and `/* c */`
- **THEN** it is refused with one problem each for the document's `requires` entry 0, `Order`'s `requires` entry 0 and `Order.nr`'s `derived_by` entries 0 and 1, and nothing is stored

#### Scenario: A rule with a trailing comment is not empty
- **WHEN** concept `Order`'s `requires` holds `Order.nr > 0 -- positive`
- **THEN** the ontology is accepted

### Requirement: Rule expressions are kept, not interpreted
`requires` and `derived_by` expressions, at document, concept and relationship level, SHALL be stored and exported exactly as written. They SHALL be read when the ontology is saved (`ontologies/concept-queries` › One reader of the formula language), and no reading SHALL refuse the save or change the stored text: an expression that does not read, or that SLayer does not evaluate, SHALL be reported (`ontologies/concept-queries` › Rule readings are reported and never refuse a save). The one exception is an entry that holds nothing, which upstream's validator refuses and the save refuses with it (Ontologies are checked when saved).

#### Scenario: Flights rules are kept
- **WHEN** `flights.ontology.yaml` is saved and exported
- **THEN** it is accepted, and the export carries `Delay == AVG[Flight.departure_delay WHERE Airport == Flight.route.departure GROUP BY Airport]` and `COUNT[Airport] > 0` as written

#### Scenario: A rule that does not read is kept
- **WHEN** an ontology whose relationship carries `derived_by: [ "Person.earns >" ]` is saved and exported
- **THEN** it is accepted, the export carries the entry as written, and the save reports it as not evaluated

#### Scenario: A rule that holds nothing is refused
- **WHEN** an ontology whose concept carries `requires: [ "-- todo" ]` is saved
- **THEN** it is refused naming the concept, `requires` and entry 0, and nothing is stored

### Requirement: Ossie's validator is the floor
Every vendored upstream ontology and mapping example SHALL be accepted, and every ontology or mapping document that upstream Ossie's vendored validator reports an error for (warnings excluded) SHALL be refused, including the ontology and mapping cases harvested from upstream's validation tests. A harvested case SHALL be every document upstream's validation tests validate that upstream's validator reads as an ontology (root `concepts`) or as a mapping (root `concept_mappings`), so the harvest at the vendored pin SHALL hold ontology and mapping cases of the vendored Ossie version and no case of another shape.

#### Scenario: Harvested upstream cases
- **WHEN** each harvested upstream ontology and mapping case is saved
- **THEN** SLayer refuses every case the vendored validator reports an error for

#### Scenario: The harvest holds 0.3.0 ontology and mapping cases
- **WHEN** the stored harvest is listed
- **THEN** it holds ontology cases (root `concepts`) and mapping cases (root `concept_mappings`) declaring version `0.3.0.dev0`, and every case is one of the two
