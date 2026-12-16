# ontologies/ontology-documents Specification

## Purpose
Reads, checks, stores, edits and exports Ossie Layer 4 ontology documents and the mapping documents that populate an ontology from one semantic model's datasets, keeping every stored document as written and every stored mapping valid against what it references.

## Requirements

### Requirement: Ontology and mapping documents are recognised by Ossie's keys
A document with a root `concepts` key SHALL be an ontology document, each entry of `concepts` declaring its concept's name in `name`; the `concept` key of a role, a concept mapping or an object mapping SHALL keep naming the concept it refers to. A document with root `concept_mappings`, `ontology_ref` and `semantic_model_ref` SHALL be a mapping document. Both SHALL declare `version: 0.3.0.dev0`; any other version SHALL be refused naming the version. Every ontology document SLayer writes, an edit's result included, SHALL use these keys.

#### Scenario: An upstream ontology is recognised
- **WHEN** `flights.ontology.yaml`, whose root `concepts` lists concepts each named in `name`, is saved as an ontology
- **THEN** it is accepted as an ontology document

#### Scenario: A mapping document is recognised
- **WHEN** `flights.mapping.yaml` is saved as a mapping
- **THEN** it is accepted as a mapping document

#### Scenario: Wrong version
- **WHEN** an otherwise valid ontology document declares `version: 0.2.0`
- **THEN** it is refused naming the version

#### Scenario: An edit writes the new keys
- **WHEN** `edit_ontology` adds concept `Country` to `Flights`
- **THEN** the stored ontology lists `Country` under `concepts` with `name: Country`, and the rest of its text is unchanged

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

### Requirement: Mapping references resolve
A mapping SHALL belong to one datasource. Its `ontology_ref.name` SHALL name a stored ontology. Its `semantic_model_ref.name` SHALL name a semantic-model document stored in the mapping's datasource, else the datasource itself, meaning every dataset of the datasource; when a document and the datasource share the name, the document SHALL be meant. A reference's `iri` SHALL be kept and never fetched. A reference that does not resolve SHALL refuse the mapping, naming the reference and, for `semantic_model_ref`, the datasource's semantic-model documents and its own name as the candidates.

#### Scenario: A document is referenced
- **WHEN** datasource `flights` holds semantic-model document `Flights semantic model` and `flights.mapping.yaml` is saved in `flights` after ontology `Flights` is stored
- **THEN** the mapping resolves against that document's datasets

#### Scenario: The datasource is referenced
- **WHEN** datasource `shop` holds standalone datasets `orders` and `customers` and no document, and a mapping in `shop` names `semantic_model_ref: {name: shop}` with expressions over `orders`
- **THEN** the mapping resolves against `shop`'s datasets

#### Scenario: Unknown semantic model
- **WHEN** a mapping in datasource `flights` names `semantic_model_ref: {name: Flights model}`
- **THEN** it is refused naming `Flights model` and the candidates `Flights semantic model` and `flights`

### Requirement: Mapping structure follows the ontology
A mapping SHALL be refused, with every problem listed and each naming its path in the document, when it fails validation against the vendored upstream `ontology/mapping.json` or any check upstream Ossie's validator (`validate_mapping`) makes, or when: a concept it names is not declared; an object mapping's `concept` is neither the concept expected at its position nor a subtype of it; a relationship it names is not declared on the concept at its position or a concept it extends, a qualified `Concept.name` naming that concept or one it extends; an object mapping uses `expression` for an entity type without a simple identifier (exactly one `identify_by` relationship, binary, whose last role reaches a value type); an object mapping's `referent_mappings` do not name each `identify_by` relationship of its concept exactly once; a link-mapping node at depth k names a relationship whose arity is not k. The concept expected at a position SHALL be: the concept mapping's concept for an object mapping and for a link mapping at depth 1; the last role's concept of the relationship a link-mapping node at depth k > 1 names; the last role's concept of the identifying relationship for nested `referent_mappings`.

#### Scenario: Every upstream mapping example resolves
- **WHEN** `flights.mapping.yaml` and `sap_business_partner.mapping.yaml` are saved after their ontologies and semantic models
- **THEN** both are accepted, including `Runway`'s compound identifier, the unary link mappings `Flight.diverted` and `CustomerSalesArea.delivery_blocked`, and the qualified referent `BusinessPartner.nr`

#### Scenario: Wrong link level
- **WHEN** a link mapping names the binary relationship `Flight.route` at depth 1
- **THEN** the mapping is refused naming the path, the relationship, its arity 2 and the depth 1

#### Scenario: Missing identifier part
- **WHEN** an object mapping for `Runway` (identified by `designator` and `airport`) gives only a `designator` referent
- **THEN** the mapping is refused naming `Runway` and the missing `airport`

### Requirement: Mapping expressions are row-level Layer 1 over the referenced semantic model
Every mapping `expression` SHALL be read as `<value>` or `<value> WHERE ( <predicate> )`, where the optional predicate keeps only the rows for which it holds. Value and predicate SHALL each be a Layer 1 expression over the fields of the resolved semantic model's datasets, every field qualified by its dataset, with no aggregate and no window; the predicate SHALL be boolean. An expression that does not parse, names an unknown dataset or field, aggregates, uses a window, or has a non-boolean predicate SHALL refuse the mapping, naming its path. Mapping expressions and `requires` and `derived_by` entries are Ossie text, not SLayer input: reading one, when a mapping or ontology is saved, a concept query is rewritten or a check runs, SHALL emit no deprecated-spelling warning (`queries/expression-grammar` › Legacy spellings keep their meaning).

#### Scenario: Filtered expressions
- **WHEN** the flights mapping's `FLIGHT.id WHERE ( FLIGHT.diverted == TRUE )` and the SAP mapping's `CUSTOMER_SALES_AREA.SALES_ORG WHERE ( CUSTOMER_SALES_AREA.DELIVERY_BLOCK <> '' )` are resolved
- **THEN** both are accepted, each as its value with its row filter

#### Scenario: Unknown field
- **WHEN** a mapping expression reads `FLIGHT.departure_delay`, which `FLIGHT` does not declare
- **THEN** the mapping is refused naming the path and the field

#### Scenario: Aggregate
- **WHEN** a mapping expression reads `AVG(FLIGHT.dep_delay)`
- **THEN** the mapping is refused naming the path

#### Scenario: Ossie's == warns nowhere
- **WHEN** the flights mapping, holding `FLIGHT.diverted == TRUE`, is saved, a concept query with filter `Flight.diverted` runs, and `validate_datasets` runs for `flights`
- **THEN** none of them emits a deprecated-spelling warning

### Requirement: Mapping expression types fit the concept
An expression's type SHALL be compatible with the built-in its expected concept reaches through `extends` (for an entity mapped by `expression`, the built-in of its simple identifier's value type): `Integer`, `Decimal` and `Float` accept any numeric type; `Boolean` a boolean; `String` a string; `Date` a date; `DateTime` a timestamp or a date; `Any` every type. An incompatible known type SHALL refuse the mapping, naming the path, the type and the concept. An expression whose type is unknown SHALL be accepted, and the save SHALL report one informational entry per mapping listing those expressions' paths.

#### Scenario: Incompatible type
- **WHEN** `FLIGHT.dep_delay` is declared a string and a mapping maps it to `Delay`, which reaches `Decimal`
- **THEN** the mapping is refused naming the path, the string type and `Delay`

#### Scenario: Untyped fields
- **WHEN** `flights.mapping.yaml` is saved against `flights.semantic_model.yaml`, whose fields declare no datatypes
- **THEN** it is accepted, and one informational entry lists the expressions whose type is unknown

### Requirement: Ontologies and mappings are stored verbatim
Ontologies SHALL be stored once per store, by name; mappings SHALL be stored per datasource, by name. A document's name SHALL be the `name` it declares, its identity in Ossie (a reference's `name` must equal the referenced document's own `name`); saving it under any other name SHALL be refused, naming both names. Each SHALL be stored as the text it was saved with, and read and exported as that text. Saving a document under a stored name SHALL replace it. Saving an ontology whose name equals a stored ontology's name as Ossie compares identifiers, but not exactly, SHALL be refused naming that ontology, and SHALL store nothing. Deleting a datasource SHALL delete its mappings.

#### Scenario: Byte round trip
- **WHEN** `foaf_owl_import.yaml`, with its comments, `prefixes`, `iri` values and `annotations`, is saved and exported
- **THEN** the export is byte-identical to the file

#### Scenario: Saved under another name
- **WHEN** `flights.ontology.yaml`, which declares `name: Flights`, is saved as ontology `Airlines`, or `flights.mapping.yaml` is saved as mapping `other_mapping`
- **THEN** the save is refused naming the declared and the requested name, and nothing is stored

#### Scenario: Datasource delete
- **WHEN** datasource `flights` holding mapping `flights_mapping` is deleted
- **THEN** the mapping is deleted and ontology `Flights` is kept

#### Scenario: A name another stored ontology answers to
- **WHEN** ontology `PEOPLE` is saved while ontology `People` is stored
- **THEN** the save is refused naming `People`, and nothing is stored

### Requirement: Explicit changes never break a stored mapping
An explicit change SHALL be refused when, after it, a stored mapping would fail the mapping checks of this capability: saving, editing or deleting an ontology, a semantic-model document or a dataset, and deleting a field. The refusal SHALL list every mapping it would break and each problem. When a broken mapping entry is hidden from the caller by access tags, the refusal SHALL be a hidden-content conflict that names no hidden content. Database-driven changes (ingest, live-schema refinement) SHALL apply, warn naming each mapping they break, and leave that mapping unresolved. An unresolved mapping SHALL be listed and inspected with its problems, and SHALL be reported on load as an unloadable document. Saving the mapping again SHALL re-check it. Deleting a mapping SHALL always be allowed.

#### Scenario: Ontology delete is refused
- **WHEN** ontology `Flights` is deleted while datasource `flights` holds `flights_mapping`
- **THEN** the delete is refused naming `flights_mapping`, and both documents are kept

#### Scenario: Dataset edit is refused
- **WHEN** field `dep_delay` is removed from `FLIGHT` while `flights_mapping` maps it
- **THEN** the edit is refused naming `flights_mapping` and the path that reads `FLIGHT.dep_delay`

#### Scenario: Live schema drops a field
- **WHEN** live-schema refinement removes `FLIGHT.dep_delay`, which `flights_mapping` maps
- **THEN** the refinement applies with a warning naming `flights_mapping`, the mapping is listed as unresolved with that problem, and loading reports it as unloadable

### Requirement: Mapping entries hidden by access tags are redacted
A caller SHALL read a mapping without each `concept_mappings` entry whose expressions, at any depth and including predicates, read a dataset hidden from that caller. An edit touching a hidden entry SHALL be refused as a hidden-content conflict naming no hidden content. A save by such a caller SHALL keep the hidden entries in place. Ontologies SHALL be visible to every caller.

#### Scenario: A hidden dataset's entry is redacted
- **WHEN** a caller who cannot see dataset `AIRCRAFT` reads `flights_mapping`
- **THEN** the `Manufacturer`, `Model` and `Aircraft` entries are absent, and every other entry is present

#### Scenario: A redacted save keeps the hidden entries
- **WHEN** that caller changes the mapping's description and saves it
- **THEN** the stored mapping keeps the `Manufacturer`, `Model` and `Aircraft` entries

### Requirement: Ontologies and mappings are reachable from every surface
Ontologies and mappings SHALL be listed, read, created, replaced and deleted through the Python storage API, the Python client (with synchronous variants), REST (`/ontologies`, `/ontologies/{name}`, `/ontology-mappings`, `/ontology-mappings/{data_source}/{name}`), the CLI (`slayer ontologies list|show|create|replace|delete` and `slayer ontology-mappings list|show|create|replace|delete --datasource`) and MCP (`create_ontology`, `edit_ontology`, `delete_ontology`, `create_ontology_mapping`, `edit_ontology_mapping`, `delete_ontology_mapping`). MCP `inspect` SHALL accept the entity types `ontology` and `ontology_mapping`: for an ontology, compact, the description and its concept graph as `ontologies/ontology-use` specifies, and full, that plus the stored text; for a mapping, compact, the description, the concept-mapping names and whether it resolves with its problems, and full, the stored text. `edit_ontology` SHALL edit the description, `ai_context`, `prefixes` and document `requires`, add, replace or remove whole concepts by name, and add, replace or remove relationships by `Concept.name`; `edit_ontology_mapping` SHALL edit the description and the references, and add, replace or remove concept mappings by concept. Every create, replace and edit SHALL run the checks of this capability, and every surface SHALL report a refusal with every problem and return the save's warnings.

#### Scenario: An agent edits one concept
- **WHEN** `edit_ontology` replaces concept `Carrier` of `Flights` with a version adding relationship `country`
- **THEN** the stored ontology differs from before only in that concept, and `flights_mapping` still resolves

#### Scenario: REST create is refused with every problem
- **WHEN** a mapping with two unknown fields is posted to `/ontology-mappings`
- **THEN** the response is a 400 listing both fields, and nothing is stored

#### Scenario: CLI round trip
- **WHEN** `slayer ontologies create flights.ontology.yaml` runs, then `slayer ontologies show Flights`
- **THEN** the output is the file's text

#### Scenario: Compact ontology inspect is the concept graph
- **WHEN** ontology `Flights` is inspected compact
- **THEN** the output carries the concept graph and not the stored text

### Requirement: Ossie's validator is the floor
Every vendored upstream ontology and mapping example SHALL be accepted, and every ontology or mapping document that upstream Ossie's vendored validator reports an error for (warnings excluded) SHALL be refused, including the ontology and mapping cases harvested from upstream's validation tests. A harvested case SHALL be every document upstream's validation tests validate that upstream's validator reads as an ontology (root `concepts`) or as a mapping (root `concept_mappings`), so the harvest at the vendored pin SHALL hold ontology and mapping cases of the vendored Ossie version and no case of another shape.

#### Scenario: Harvested upstream cases
- **WHEN** each harvested upstream ontology and mapping case is saved
- **THEN** SLayer refuses every case the vendored validator reports an error for

#### Scenario: The harvest holds 0.3.0 ontology and mapping cases
- **WHEN** the stored harvest is listed
- **THEN** it holds ontology cases (root `concepts`) and mapping cases (root `concept_mappings`) declaring version `0.3.0.dev0`, and every case is one of the two

### Requirement: The ontology shape before Ossie 0.3.0 is refused as input and upgraded when stored
A document with a root `ontology` key and no root `concepts` key SHALL be read as an ontology document in the shape before Ossie 0.3.0. As input it SHALL be refused on every surface, saves and imports included, with one reason naming both renames: the root `ontology` is `concepts`, and a concept declares its name in `name`, not `concept`. Nothing SHALL be stored. An ontology stored in that shape, as SLayer 2.1 to 2.3 stored it, SHALL load as the ontology whose root `ontology` reads as `concepts` and each of whose concepts' `concept` reads as `name`, with the upgrade warning of `models/stored-upgrade` › A load warns when a document needs upgrading. It SHALL then be listed, inspected, edited, exported and deleted, and checked, like an ontology in the current shape, and every mapping whose `ontology_ref` names it SHALL resolve against it. A load SHALL never rewrite it. `slayer storage upgrade` SHALL store it in the current shape, every other byte of its text kept as written. An edit SHALL store it in the current shape. A stored old-shape ontology whose upgraded form fails the checks of "Ontologies are checked when saved" SHALL be reported as an unloadable document naming each failed check, and every mapping naming it SHALL be unresolved, naming it.

#### Scenario: An old-shape ontology is refused on save
- **WHEN** an ontology whose root `ontology` lists `- concept: Airport` is saved through the Python storage API, the CLI, REST or MCP
- **THEN** each save is refused with the reason naming both renames, and nothing is stored

#### Scenario: An old-shape ontology is refused on import
- **WHEN** a folder holding `flights.semantic_model.yaml` and an old-shape copy of `flights.ontology.yaml` is imported
- **THEN** the ontology is refused with the reason naming both renames, and the semantic model is imported

#### Scenario: A stored old-shape ontology
- **WHEN** a store holds ontology `Flights` in the old shape and mapping `flights_mapping` targeting it
- **THEN** listing ontologies names `Flights`, loading it succeeds with one upgrade warning naming it, inspecting it shows its concepts, `flights_mapping` resolves, ontology use lists both, a mapping saved against it is accepted, no load changes its stored text, editing its description stores it in the current shape, and deleting it succeeds

#### Scenario: A stored old-shape ontology failing the current checks
- **WHEN** a store holds an old-shape ontology whose identifying relationship has three roles, and a mapping targeting it
- **THEN** loading reports the ontology unloadable naming the failed check, and the mapping is unresolved naming the ontology

### Requirement: At most one mapping relates a semantic model and an ontology
Two mappings of one datasource SHALL relate the same semantic model and ontology when their `ontology_ref.name` values and their `semantic_model_ref.name` values are each equal as Ossie compares identifiers. Saving, importing or editing a mapping so that a datasource would hold two mappings of one pair SHALL be refused, naming the stored mapping of that pair; replacing a mapping under its own name SHALL not count as a second. Importing an ontology whose deprecated embedded `ontology_mappings` hold two mappings of one semantic model SHALL be refused whole, naming the pair. Mappings of different datasources SHALL never count as sharing a pair. When a datasource already holds more than one mapping of a pair, each of them SHALL be unresolved, naming the others.

#### Scenario: A second mapping of a pair is refused
- **WHEN** datasource `flights` holds `flights_mapping` and a mapping `delays_mapping` with `ontology_ref: {name: FLIGHTS}` and `semantic_model_ref: {name: Flights semantic model}` is saved in `flights`
- **THEN** it is refused naming `flights_mapping`, and nothing is stored

#### Scenario: Replacing a mapping is not a second one
- **WHEN** `flights_mapping` is saved again in `flights` with another description
- **THEN** it is accepted and replaces the stored mapping

#### Scenario: Another datasource has its own pair
- **WHEN** datasource `flights_copy` holds semantic-model document `Flights semantic model` and a copy of `flights_mapping` is saved there
- **THEN** it is accepted while `flights` keeps `flights_mapping`

#### Scenario: Embedded mappings of one semantic model
- **WHEN** an ontology whose `ontology_mappings` hold two mappings, both of semantic model `orders`, is imported
- **THEN** the import of that document is refused naming the pair, and none of its documents is stored

#### Scenario: Duplicates already stored
- **WHEN** a store already holds `a_mapping` and `b_mapping` in `shop`, both with `ontology_ref: {name: Shop}` and `semantic_model_ref: {name: shop}`
- **THEN** both are listed as unresolved, `a_mapping` naming `b_mapping` and `b_mapping` naming `a_mapping`
