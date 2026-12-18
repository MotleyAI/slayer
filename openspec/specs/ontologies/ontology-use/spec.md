# ontologies/ontology-use Specification

## Purpose
Uses stored Ossie Layer 4 ontologies and mappings as context for agents (concept annotations in inspect and search) and as report-only checks of the semantic model and its data against what the ontology declares.

## Requirements

### Requirement: Mapped elements are annotated with their concepts
Every mapping of a datasource that resolves SHALL annotate the datasets of the semantic model it resolves against, as the caller sees the mapping (entries reading a dataset hidden from the caller annotate nothing). A field SHALL carry one annotation per mapped position whose expression reads it, naming the ontology, the concept expected at that position and its chain of supertypes up to the built-in, the field's role there — *value* (a value-type position), *identifies* (an identifying position of an object mapping of the dataset's own concept), or *references* (any other entity position) — the relationship the position takes part in, and, when the expression is not a plain field, the expression. A dataset's own concepts SHALL be the entity concepts it produces objects of that no mapped `ManyToOne` or `OneToOne` link of another entity produced in the same dataset reaches (identifying links included); every other entity it produces SHALL be listed as also populated. A dataset relationship SHALL line up with a binary ontology relationship `C.r` whose last role is an entity `E` when, paired in order by `E`'s identifying relationships, its fields on one side are the plain fields the `E` referents under `C`'s object mapping read and its fields on the other side are the plain fields the object mapping of `E` or of a subtype of `E` reads, in either orientation. Relationships SHALL resolve through `extends` and qualified `Concept.name` references; a mapping that does not resolve SHALL annotate nothing.

#### Scenario: A value field
- **WHEN** `flights_mapping` is stored for the flights semantic model
- **THEN** `FLIGHT.dep_delay` is annotated as a value of `Delay` (`Delay → NrMinutes → Decimal`) in `Flight.departure_delay`

#### Scenario: Identifying and referencing fields
- **WHEN** `flights_mapping` is stored
- **THEN** `AIRCRAFT.tail_nr` identifies `Aircraft` through `tailnum` (a `TailNr`), and `FLIGHT.tail_nr` references `Aircraft` through `Flight.aircraft`

#### Scenario: A dataset's own concept
- **WHEN** `flights_mapping` is stored
- **THEN** `AIRCRAFT`'s own concept is `Aircraft` and it also populates `Model`, `Manufacturer` and `Carrier`; `AIRPORT`'s own concept is `Airport` and it also populates `City`, `State` and `Market`

#### Scenario: A relationship lines up
- **WHEN** dataset `FLIGHT` declares a relationship to `AIRCRAFT` joining `tail_nr` to `tail_nr`
- **THEN** that relationship is annotated with `Flight.aircraft`

#### Scenario: A relationship to a subtype's dataset lines up
- **WHEN** the role of `C.r` is entity `E`, a dataset is mapped to `S` extending `E`, and the dataset of `C` declares a relationship to it on the fields the `E` referents under `C`'s object mapping read
- **THEN** that relationship is annotated with `C.r`

#### Scenario: Hidden datasets annotate nothing
- **WHEN** a caller who cannot see `AIRCRAFT` inspects `FLIGHT`
- **THEN** no annotation names `AIRCRAFT`, `Manufacturer`, `Model` or an expression reading `AIRCRAFT`

### Requirement: Verbalizations are filled with mapped names
A relationship's verbalizations SHALL be shown with each placeholder `{Concept}` or `{Concept:role}` filled by the concept name followed by the expression(s) mapping that role, and with the hyphen of a hyphen-bound word removed.

#### Scenario: Departure delay
- **WHEN** `FLIGHT.dep_delay` is inspected
- **THEN** its annotation reads "Flight `FLIGHT.id` has departure Delay `FLIGHT.dep_delay`"

### Requirement: Value-type constraints are shown as domains
A value type's `requires`, its supertypes' included, SHALL be shown on every field annotated with it: each in the plain subset (the value type as the only variable, literals, comparisons, `AND`, `OR`, `NOT`, `IN`) as a domain — a closed range as `low–high`, a one-sided bound as the comparison, an enumeration as `one of …` — each other rule checked against the data (› Value constraints are checked against the data) as written, and each rule not checked as written, marked not checked.

#### Scenario: A range and an enumeration
- **WHEN** `ROUTE.dist_grp` and `FLIGHT.cancel_code` are inspected
- **THEN** the first shows the domain `1–10` and the second `one of A, B, C, D`

#### Scenario: A checked rule that is no domain
- **WHEN** the SAP field mapped to `BusinessPartnerNumber` is inspected
- **THEN** it shows `LENGTH(BusinessPartnerNumber) <= 10` as written, not marked not checked

### Requirement: Inspect shows annotations and the concept graph
`inspect` of a dataset SHALL show its own and also-populated concepts, of a field its annotations with each concept's description, filled verbalization and domain, and the relationships of a dataset SHALL show the ontology relationships they line up with, their filled verbalizations and multiplicity, in markdown and json. `inspect` of an ontology SHALL return its concept graph: for each concept its type, supertypes, description, identifying relationships, `requires`, `derived_by`, and its relationships with their roles, multiplicity, verbalizations, `requires` and `derived_by`, and the fields annotated with it in the caller's visible mappings. Each `derived_by` entry SHALL be shown as evaluated, or with the reason it is not (`ontologies/concept-queries` › A rule that is not evaluated has a typed reason). Each `requires` entry, the document's included, SHALL be shown as checked, or with the reason the ontology alone gives that it is not.

#### Scenario: Inspect a field
- **WHEN** `FLIGHT.dep_delay` is inspected after `flights_mapping` is stored
- **THEN** the output names `Delay`, its supertypes and the filled verbalization of `Flight.departure_delay`

#### Scenario: Inspect the ontology
- **WHEN** ontology `Flights` is inspected
- **THEN** the output lists concept `Delay` extending `NrMinutes`, relationship `Flight.departure_delay` with multiplicity `ManyToOne` and verbalization `{Flight} has departure- {Delay}`, and the fields `FLIGHT.dep_delay` and `FLIGHT.arr_delay` annotated with `Delay`

#### Scenario: Rule readings in the concept graph
- **WHEN** ontology `Flights` and an ontology holding `ancestor_of` are inspected
- **THEN** `Airport.average_departure_delay` shows its rule as evaluated, and `Person.ancestor_of` shows each rule with the reason `recursive`

#### Scenario: Requires readings in the concept graph
- **WHEN** ontology `Flights` is inspected, with `Route` carrying the added rule `COUNT[Flight WHERE Flight.route(Route) GROUP BY Route] > 0`
- **THEN** `COUNT[Airport] > 0` and `NOT Route.departure(Airport)` show as checked, and the added rule shows the reason `outside_subset`

### Requirement: Search reads concepts
The text search indexes for a field or dataset SHALL include its concept names, supertype chains, the descriptions of its concepts and their supertypes, and filled verbalizations, in every retrieval channel. Saving, editing or deleting a mapping or an ontology SHALL refresh the search entries of the datasets whose annotations change. A search's `entities` SHALL accept `concept:<Concept>` and `concept:<Ontology>.<Concept>`, selecting every field and dataset the caller can see that is annotated with that concept or a subtype, each listed once; an unqualified name SHALL match the concept in every ontology the caller's visible mappings use. A search SHALL never return concept text derived from a dataset hidden from the caller.

#### Scenario: Every delay field
- **WHEN** `search` is called with `entities=["concept:Delay"]` in datasource `flights`
- **THEN** the results include `FLIGHT.dep_delay` and `FLIGHT.arr_delay`

#### Scenario: A question finds a concept
- **WHEN** `search` is called in datasource `flights` with the question "unit of measure for time in minutes"
- **THEN** `FLIGHT.dep_delay` and `FLIGHT.arr_delay` are among the results

#### Scenario: Deleting a mapping removes its concepts
- **WHEN** `flights_mapping` is deleted and `search` is called with `entities=["concept:Delay"]`
- **THEN** no result is returned for the concept

### Requirement: Identifiers are checked against dataset keys
For each dataset's own concept whose identifying expressions in that dataset are all plain fields of it, the identifying fields SHALL be unique by the dataset's declared keys: its primary key, its unique keys and its enforced key sets, a key set that is a subset of the identifying fields making them unique. A mismatch SHALL be reported naming the mapping, the concept, the dataset and the fields, with a suggestion: declaring the fields the primary key when the dataset has none; and otherwise declaring the fields a unique key.

#### Scenario: No key declared
- **WHEN** `validate_datasets` runs for `flights`, whose datasets declare no keys
- **THEN** it reports an identifier mismatch for `AIRCRAFT` and `Aircraft` suggesting `tail_nr` as the primary key, and none for `Model` or `Manufacturer`

#### Scenario: A composite key agrees
- **WHEN** `RUNWAY` declares `designator` and `airport_code` its primary key
- **THEN** no identifier mismatch is reported for `Runway`

#### Scenario: A composite unique key agrees
- **WHEN** `RUNWAY` declares `id` its primary key and `[designator, airport_code]` a unique key
- **THEN** no identifier mismatch is reported for `Runway`

### Requirement: Multiplicities are checked against lined-up relationships
For a dataset relationship lined up with a binary ontology relationship `C.r` to an entity: `ManyToOne` SHALL require the relationship to be to-one from `C` to `E`, and `OneToOne` to be to-one in both directions; a declared cardinality contradicting this SHALL be reported naming the mapping, the ontology relationship and the dataset relationship. A lined-up relationship with no declared cardinality SHALL be reported with the suggestion to declare the ontology's cardinality, never to mark it trusted. The ontology's multiplicity SHALL NOT change how any query is evaluated.

#### Scenario: A contradicting cardinality
- **WHEN** `FLIGHT → AIRCRAFT` on `tail_nr` is declared `one_to_many`
- **THEN** a multiplicity mismatch names `Flight.aircraft`, `ManyToOne` and the relationship

#### Scenario: No cardinality
- **WHEN** `FLIGHT → AIRCRAFT` on `tail_nr` declares no cardinality
- **THEN** the report suggests declaring it `many_to_one`, and every query across it evaluates as before

### Requirement: Model checks warn on save and never refuse
Saving or editing a mapping, an ontology, a semantic-model document or a dataset SHALL return, through every surface that reports save warnings, the identifier and multiplicity mismatches of the mappings and datasets the change touches. No ontology check SHALL refuse a save or change a stored model; the refusal of explicit changes that break a stored mapping is unchanged.

#### Scenario: A dataset save warns
- **WHEN** `FLIGHT` is saved with its relationship to `AIRCRAFT` declared `one_to_many`
- **THEN** the save succeeds, stores the dataset as given, and returns the multiplicity mismatch as a warning

### Requirement: Value constraints are checked against the data
`validate_datasets` SHALL check each value-type `requires` that reads as a condition on the value type alone — the value type as its only variable, literals, comparisons, `IN`, arithmetic, Layer 1 functions, `AND`, `OR`, `NOT` and parentheses — its supertypes' included, at every mapped role position whose concept is that value type or a subtype and whose expression reads one dataset, against the database: rows where the mapped value is not NULL, the mapping's predicate holds and the constraint does not hold, read as two-valued (`ontologies/concept-queries` › Conditions are two-valued). It SHALL report the number of such rows and up to five distinct violating values, naming the mapping, the concept, the constraint and the position. A `requires` list SHALL be read as the conjunction of its entries.

#### Scenario: An out-of-range latitude
- **WHEN** one `AIRPORT` row has `latitude` 95 and `validate_datasets` runs for `flights`
- **THEN** it reports one row violating `DegreesLatitude <= 90` at `AIRPORT.latitude`, with sample value 95

#### Scenario: NULL is not a violation
- **WHEN** `FLIGHT.cancel_code` is NULL for every non-canceled flight
- **THEN** none of those rows violates the `CancelationCode` constraint

#### Scenario: A rule over a function
- **WHEN** a SAP business partner's number has eleven characters and `validate_datasets` runs for the SAP example
- **THEN** it reports one row violating `LENGTH(BusinessPartnerNumber) <= 10`, with that number as its sample

### Requirement: Required links are checked against the data
`validate_datasets` SHALL check each concept-level `requires` entry that is a single path `E.r` (resolved through `extends` and qualified names): for every mapped position producing `E` objects, the objects it produces (identifier tuples with no NULL part, under the position's predicate) that no mapped position links through `E.r` with a non-NULL value. It SHALL report, per producing position, the number of such objects and up to five sample identifiers. Entries of the same `requires` list SHALL be checked separately.

#### Scenario: An airport with no latitude
- **WHEN** an `AIRPORT` row has a `code` and a NULL `latitude`
- **THEN** `validate_datasets` reports one `Airport` without `Airport.latitude` at the position mapped from `AIRPORT`

#### Scenario: An airport known only from routes
- **WHEN** `ROUTE.dest_airport_code` holds a code no `AIRPORT` row has, and no stored relationship joins `ROUTE` to `AIRPORT`
- **THEN** `validate_datasets` reports that `Airport` without `Airport.latitude` and without `Airport.longitude` at the position mapped from `ROUTE.dest_airport_code`

### Requirement: Ontology findings are report-only validation entries
Every ontology finding SHALL be a `validate_datasets` entry naming its check (`identifier`, `multiplicity`, `constraint`, `required_link`, `rule`, `not_checked`, `not_evaluated`), its ontology and, where it concerns one, its mapping, returned by the Python API, REST, the CLI and MCP; cleanup (`--force-clean`) SHALL never act on one. A finding over every mapping that targets an ontology SHALL name the first of them.

#### Scenario: Force-clean ignores ontology findings
- **WHEN** `slayer validate-datasets --force-clean` runs for `flights` with ontology findings present
- **THEN** no dataset, mapping or ontology is changed because of them, and they are printed

#### Scenario: A rule finding on every surface
- **WHEN** `validate_datasets` runs for `flights` with flight `F9` violating `Flight.scheduled_departure < Flight.scheduled_arrival` through the Python API, REST, the CLI and MCP
- **THEN** each returns the same `rule` finding naming the ontology, `Flight.scheduled_departure`, the entry, one violation and sample `F9`

### Requirement: Rules are checked against the data
`validate_datasets` SHALL check every `requires` entry at document, entity-type or relationship level that reads in the checked subset below, once per ontology, reading the ontology through every mapping of the datasource that resolves and targets it, as the caller sees each mapping (`ontologies/concept-queries` › An ontology reads as data through its mappings). A check SHALL read objects, links and values exactly as a concept query does, run under the caller's session policies, and report the violations as Ossie's two-valued reading defines them (`ontologies/concept-queries` › Conditions are two-valued): a path over a missing link is false, never unknown.

- **Document level** ("Semantics of the Ossie ontology language" §5.1): a closed formula combining, with `AND`, `OR`, `NOT` and parentheses, comparisons whose operands are literals, arithmetic, Layer 1 functions and aggregates `AGG[ e WHERE F ]` without `GROUP BY` (every path of `e` and `F` starting from one concept variable, the anchor), and `EXISTS ( F )` where every path of `F` starts from one concept variable. A formula with no aggregate and no `EXISTS` reads no concept and SHALL be listed as not checked (`outside_subset`). It SHALL be checked as it stands: one violation when it does not hold, none when it does, with no samples.
- **Entity type** (§5.2): a condition, in the subset a row rule's condition reads (`ontologies/concept-queries` › Row rules derive a relationship), on one variable named after the concept or one of its supertypes. It SHALL hold for every object of the concept, a subtype's objects included. Every object for which it does not hold SHALL be a violation, sampled by its identifier.
- **Relationship** (§5.4, a role constraint): a condition in the same subset, its variables the relationship's roles by effective name. It SHALL hold for every link: the objects of the first role that have a link SHALL be checked, a further role's variable reading the link's role through the relationship. A condition reading a further role SHALL need the relationship binary and declared `ManyToOne` or `OneToOne`. Every first-role object with a link for which it does not hold SHALL be a violation, counted once however many links it has, sampled by its identifier.

Each check SHALL be a `rule` finding naming the ontology, the concept or relationship, the entry, the number of violations and up to five samples. An entry the subset does not read, or that reads a member the caller's mappings leave unreadable, SHALL be listed as not checked with its reason (› Every rule not checked is listed with its reason).

#### Scenario: The flights rules are checked
- **WHEN** `validate_datasets` runs for `flights` over clean data
- **THEN** it reports a `rule` finding with no violation for each of `COUNT[Airport] > 0`, `COUNT[Carrier] > 0`, `Flight.scheduled_departure < Flight.scheduled_arrival`, `Flight.departs_at < Flight.arrives_at`, `Flight.operated_by(Aircraft.carrier)`, `NOT Route.departure(Airport)` and `NOT Route.destination(Airport)`, and lists none of them as not checked

#### Scenario: No airports
- **WHEN** `AIRPORT` holds no row and `validate_datasets` runs for `flights`
- **THEN** `COUNT[Airport] > 0` reports one violation and no sample

#### Scenario: Arrival before departure
- **WHEN** flight `F9` is scheduled to depart after it is scheduled to arrive
- **THEN** `Flight.scheduled_departure < Flight.scheduled_arrival` reports one violation with sample `F9`

#### Scenario: A missing link violates
- **WHEN** flight `F8` has a scheduled departure and no scheduled arrival
- **THEN** `Flight.scheduled_departure < Flight.scheduled_arrival` reports `F8` as a violation

#### Scenario: An aircraft of another carrier
- **WHEN** flight `F7` is operated by carrier `DL` with an aircraft whose carrier is `AA`
- **THEN** `Flight.operated_by(Aircraft.carrier)` reports one violation with sample `F7`

#### Scenario: A route back to its own airport
- **WHEN** route `R9` departs from and connects to `ATL`
- **THEN** `NOT Route.departure(Airport)` and `NOT Route.destination(Airport)` each report one violation with sample `R9`

#### Scenario: Entity inequality between roles
- **WHEN** the People example's `Employee.reports_to`, declared `ManyToOne`, carries `Employee <> manager` and one employee reports to themselves
- **THEN** that employee is the one violation

#### Scenario: A subtype's objects are checked
- **WHEN** an entity rule of `Payment` is violated by an object mapped only as `Card`, which extends `Payment`
- **THEN** that object is a violation

#### Scenario: A subject with several links
- **WHEN** a relationship rule reading only its first role is violated by a person with three links
- **THEN** it reports one violation for that person

#### Scenario: Two mappings, one check
- **WHEN** two mappings of the datasource target the flights ontology and `validate_datasets` runs
- **THEN** each rule is checked once, reading both mappings

#### Scenario: Row-level security applies
- **WHEN** a session policy restricts `FLIGHT` to carrier `DL` and a violating flight belongs to `AA`
- **THEN** the caller's check reports no violation for it

### Requirement: Every rule not checked is listed with its reason
`validate_datasets` SHALL list as `not_checked`, naming the ontology, the concept or relationship where there is one, and the entry: every `requires` entry that is not checked, once per ontology; every position whose expression reads more than one dataset; every check whose query cannot be bound or that the database rejects; and every mapping that does not resolve, with its problems as the caller sees them. Each SHALL carry one `reason` — a reason of a rule that is not evaluated (`unparseable`, `unknown_name`, `type_mismatch`, `dataset_field`, `not_functional`, `outside_subset`, `unevaluated_dependency`), a member the mappings leave unreadable (`not_mapped`, `several_datasets`, `identifier_mismatch`), `query_failed` or `unresolved_mapping` — and a `detail` naming what the reason concerns: the construct, the name, the member, the database's message or the mapping's problems. A `not_checked` finding SHALL never name a dataset, field or expression hidden from the caller. A `derived_by` entry SHALL NOT be listed as not checked; one that is not evaluated SHALL be listed as a `not_evaluated` finding with its reason (`ontologies/concept-queries`).

#### Scenario: Each reason
- **WHEN** `requires` entries read an unknown relationship, a dataset field, a non-functional hop to a further role, an aggregate inside an entity rule, and a relationship the mapping does not map
- **THEN** they are listed not checked for `unknown_name`, `dataset_field`, `not_functional`, `outside_subset` and `not_mapped`, each with its detail

#### Scenario: A rule that is not evaluated is listed
- **WHEN** `validate_datasets` runs for a datasource whose mapping targets an ontology holding `ancestor_of`
- **THEN** it lists one `not_evaluated` finding per `ancestor_of` entry, naming `recursive`

#### Scenario: A check the database rejects
- **WHEN** a check's query fails in the database
- **THEN** the entry is listed not checked for `query_failed`, with the database's message as its detail

#### Scenario: A hidden dataset
- **WHEN** a caller who cannot see `AIRCRAFT` runs `validate_datasets` for `flights`
- **THEN** `Flight.operated_by(Aircraft.carrier)` is listed not checked for `not_mapped`, and no finding names `AIRCRAFT` or a field of it
