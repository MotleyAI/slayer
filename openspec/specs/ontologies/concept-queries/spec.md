# ontologies/concept-queries Specification

## Purpose
Lets a query be written in an Ossie Layer 4 ontology's concepts and relationships: defines how an ontology and its mappings read as data, which `derived_by` rules are evaluated, how every other rule is reported and refused, and how such a query is rewritten into an ordinary query.

Scenarios use the vendored flights ontology, semantic model and mapping stored in datasource `flights` over small seeded tables, unless they say otherwise.

## Requirements

### Requirement: A query names an ontology
A query object SHALL take the field `ontology`, the name of a stored ontology, compared as Ossie compares identifiers. A query with it set is a concept query. Every surface and store that takes a query object SHALL take the field: the engine, the Python client and its sync twins, REST, the CLI, MCP `query`, each query object of a query list, saved queries and query-backed datasets. A set query SHALL NOT take it. A query without the field SHALL behave as before.

#### Scenario: A concept query on every surface
- **WHEN** `{"ontology": "Flights", "dimensions": ["Carrier.name"], "metrics": [{"metric": "count(Flight.*)", "alias": "n"}]}`, written with the route from `Flight` to `Carrier` its dimension needs, runs in datasource `flights` through the engine, the embedded client, REST, the CLI and MCP
- **THEN** each returns the same rows

#### Scenario: A stage list mixing both kinds
- **WHEN** a list holds stage `per_route` with `ontology: Flights`, dimension `Route.id` as `route` and metric `avg(Flight.departure_delay)` as `d`, and a final query without `ontology` reading `max(per_route.d)`
- **THEN** it returns the largest per-route average, as the same list with `per_route` hand-written over the datasets does

#### Scenario: A set query takes no ontology
- **WHEN** a set query carries `ontology`
- **THEN** it fails with the typed error naming the key

### Requirement: References read concepts and their members
In a concept query the first segment of a reference SHALL be another entry of the query list, else `time_spine`, else a concept of the ontology; datasets SHALL NOT be visible. A concept SHALL read as a dataset whose rows are its objects, and each further segment SHALL name a member of the concept reached so far, resolved through `extends` with the nearest declaration first:

- a binary relationship whose last role is a value type: a field holding that value;
- a binary relationship whose last role is an entity: a relationship to that concept;
- a unary relationship: a boolean field, true for the objects it links and false for the others;
- a relationship of arity three or more: a relationship to its links, whose members are its roles after the first, by effective role name, each a field or a relationship as its concept is a value type or an entity.

Hops SHALL resolve as the hops of an ordinary query do (`queries/references`), the relationships of a concept being those above, in either direction. A reference whose last segment reaches an entity where a value is read SHALL be refused, naming the entity's identifying relationships.

#### Scenario: A path over three relationships
- **WHEN** a concept query has dimension `Flight.route.departure.city.name` and metric `count(Flight.*)`
- **THEN** it returns one row per departure city name with its number of flights

#### Scenario: A unary relationship
- **WHEN** a concept query has dimension `Flight.canceled` and metric `count(Flight.*)`
- **THEN** it returns the counts of canceled and of not canceled flights under `true` and `false`

#### Scenario: A reverse hop
- **WHEN** a concept query has population `Route`, dimension `Route.id` and metric `count(Route.Flight.id)`
- **THEN** it returns each route with the number of flights traversing it, `0` for a route with none

#### Scenario: A ternary relationship
- **WHEN** an ontology declares `Item.sold_in_for` with roles `Store` and `Amount`, mapped from one dataset, and a concept query with population `Item` has dimension `Item.sold_in_for.Store.nr` and metric `sum(Item.sold_in_for.Amount)`
- **THEN** it returns the amount sold per store

#### Scenario: An inherited relationship
- **WHEN** a concept query over the SAP business-partner ontology has dimension `Customer.full_name`, which `BusinessPartner` declares
- **THEN** it returns the full names of the customers

#### Scenario: An entity read as a value
- **WHEN** a concept query has dimension `Flight.route`
- **THEN** it fails with the typed error naming `Route` and its identifying relationship `id`

#### Scenario: A stage shadows a concept
- **WHEN** a list holds a stage named `Carrier` and a later concept query reads `Carrier.n`
- **THEN** `Carrier.n` reads the stage's column

### Requirement: A concept query behaves as a query over datasets named like the concepts
Every clause, aggregation, time dimension, transform, order, limit, variable, `explain` and `dry_run` SHALL behave in a concept query as in a query over a semantic model whose datasets, fields and relationships were the concepts and members above. An item without an alias SHALL get the result key its reference as written would get there. `ManyToOne` and `OneToOne` SHALL be the declared cardinality of the relationship they are on, never a trusted one; a relationship with no multiplicity SHALL read as to-many. No stored dataset relationship SHALL be needed. A value read through a relationship SHALL be NULL exactly where the object has no link.

#### Scenario: Result keys follow the written reference
- **WHEN** a concept query has the unaliased dimension `Airport.city.name` and the unaliased metric `count(Airport.*)`
- **THEN** its result keys are those a query over datasets `Airport` and `City` with those references would have

#### Scenario: No stored relationship is needed
- **WHEN** the flights semantic model declares no relationship and a concept query reads `Flight.route.departure.code`
- **THEN** it answers, joining `FLIGHT`, `ROUTE` and `AIRPORT` on the fields the mapping names

#### Scenario: A missing link reads NULL
- **WHEN** an `AIRPORT` row has no `name` and a concept query has dimensions `Airport.code` and `Airport.name`
- **THEN** that airport's row holds NULL under `Airport.name`

#### Scenario: Aggregates over a value count each object once
- **WHEN** a concept query has dimension `Flight.operated_by.code` and metrics `count(Flight.*)`, `sum(Flight.distance)` and `avg(Flight.departure_delay)`
- **THEN** each equals the hand-written query's value over `FLIGHT` grouped by `carrier_code`

### Requirement: An ontology reads as data through its mappings
A concept query SHALL read the ontology through every mapping of its datasource that resolves and targets that ontology, as the caller sees each mapping. The objects of an entity concept SHALL be the distinct identifier tuples, with no NULL part and under each expression's `WHERE` predicate, that the `object_mappings` of the concept and of its subtypes produce; the objects of a derived concept SHALL be those its rules derive. The links of a relationship SHALL be the distinct role tuples, with no NULL and under the predicates, of every link-mapping node naming it, of the object mappings' referents for an identifying relationship, and of its rules for a derived relationship; several sources SHALL be unioned. A hop to an entity SHALL reach only objects of that concept. Rows SHALL be read without de-duplication exactly when the dataset's declared keys prove the object mapping's identifier unique; such a read SHALL keep only the rows whose identifier fields without non-null evidence (`models/join-cardinality` › A grain determines a dataset only through a cell key) are non-NULL, and SHALL test no field that has the evidence.

#### Scenario: Duplicate rows are one object
- **WHEN** `AIRCRAFT` holds five rows naming manufacturer `Boeing` and a concept query has metric `count(Manufacturer.*)`
- **THEN** `Boeing` is counted once

#### Scenario: A reference to no object
- **WHEN** `ROUTE.dest_airport_code` holds a code no `AIRPORT` row has, and a concept query has dimensions `Route.id` and `Route.destination.code`
- **THEN** that route's row holds NULL under `Route.destination.code`

#### Scenario: A filtered mapping
- **WHEN** `FLIGHT` holds two rows with `diverted` true and a concept query has metric `count(Flight.*)` and filter `Flight.diverted`
- **THEN** it returns `2`

#### Scenario: A link populated from two datasets
- **WHEN** `BusinessPartner.customer_nr` is mapped from `CUSTOMER` while `BusinessPartner` objects come from `BUSINESS_PARTNER`, and a concept query has dimensions `BusinessPartner.nr` and `BusinessPartner.customer_nr`
- **THEN** each business partner holds its customer number, and NULL where `CUSTOMER` has no row for it

#### Scenario: A proving key reads rows directly
- **WHEN** `FLIGHT` declares `id` its primary key and a concept query with metric `count(Flight.*)` is run with `dry_run`
- **THEN** the generated SQL counts `FLIGHT`'s rows without `DISTINCT`

#### Scenario: A direct read drops NULL identifiers
- **WHEN** `RUNWAY` declares `unique_keys: [[designator, airport_code]]`, `RUNWAYS` holds two runways and two more rows with a NULL `airport_code`, and a concept query has metric `count(Runway.*)`, on DuckDB and on SQLite
- **THEN** it returns `2`, and its SQL reads `RUNWAYS` without `DISTINCT` or `GROUP BY`

#### Scenario: A field with non-null evidence is not tested
- **WHEN** `designator` and `airport_code` both declare `not_null: true` and the same concept query is run with `dry_run`
- **THEN** the generated SQL holds no `IS NOT NULL` test on either field

#### Scenario: A nullable unique key still agrees as an identifier
- **WHEN** `RUNWAY`'s identifier fields `designator` and `airport_code` form a unique key with no non-null evidence and `validate_datasets` runs
- **THEN** it reports no identifier finding for `Runway`

### Requirement: One reader of the formula language
`requires` and `derived_by` entries SHALL be read by one grammar: paths over `.`; facts `r(args)`; `AND`, `OR`, `NOT`; `EXISTS ( … )`; the comparisons `==`, `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IN ( … )`, `NOT IN ( … )`; `+`, `-`, `*`, `/` and unary minus; integer, decimal, string and boolean literals; `AGG[ … ]` with `AVG`, `COUNT`, `MAX`, `MIN`, `SUM`, an optional `WHERE` and an optional `GROUP BY`; `<expression> WHERE ( <formula> )`; parentheses around a formula or an expression; and calls of Ossie Layer 1 scalar functions. Precedence, from loosest: `OR`, `AND`, `NOT`, comparison, `+` `-`, `*` `/`, unary minus. Every formula upstream's reference parser reads SHALL be read. Names SHALL be compared as Ossie compares identifiers.

#### Scenario: Upstream's parser is the floor
- **WHEN** each `requires` and `derived_by` entry of the fixtures vendored from upstream's formula parser tests that upstream's parser reads is read
- **THEN** every one is read

#### Scenario: Forms upstream's examples use
- **WHEN** `Employee <> manager`, `LENGTH(BusinessPartnerNumber) <= 10`, `NOT ( Person.single AND Person.earns > 0 )` and `Money == SUM[Person.earns GROUP BY Person]` are read
- **THEN** every one is read

#### Scenario: A formula that does not read
- **WHEN** `Person.earns >` is read
- **THEN** it does not read, and the rule holding it is not evaluated for the reason `unparseable`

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

### Requirement: Aggregate rules derive a relationship
A `derived_by` entry of a relationship SHALL be evaluated as an aggregate rule when it is `Role == AGG[ e WHERE F GROUP BY g, … ]`, the same with its sides exchanged, or the aggregate alone, where `Role` is the last role, the grouped variables are exactly the other roles, every path of `e` and `F` starts from one further variable (the anchor), `F` binds each grouped variable to a path from the anchor by `g == path` or `path(g)`, and every hop is declared `ManyToOne` or `OneToOne` in the direction walked. The rule SHALL derive, for each combination of grouped objects that at least one anchor object reaches, one link holding the aggregate of `e` over those anchor objects, each counted once; a combination no anchor object reaches SHALL have no link.

#### Scenario: Average departure delay per airport
- **WHEN** a concept query has dimensions `Airport.code` and `Airport.average_departure_delay`
- **THEN** each airport holds the value of the hand-written query averaging `FLIGHT.dep_delay` over the flights whose route departs from it, on SQLite and on DuckDB, and an airport no flight departs from holds NULL

#### Scenario: The four flights rules
- **WHEN** `Airport.average_departure_delay`, `Airport.average_arrival_delay`, `Route.average_departure_delay` and `Route.average_arrival_delay` are each read as a dimension beside their concept's identifier
- **THEN** each equals its hand-written query

#### Scenario: A derived value is aggregated again
- **WHEN** a concept query has metric `max(Airport.average_departure_delay)`
- **THEN** it returns the largest of the per-airport averages

#### Scenario: A count of anchor objects
- **WHEN** `Route.flights` is derived by `Integer == COUNT[Flight WHERE Flight.route(Route) GROUP BY Route]`
- **THEN** `Route.flights` reads each route's number of flights, and NULL for a route with none

### Requirement: Rules derive a concept
A `derived_by` entry of a concept SHALL be evaluated when it is a condition, as a row rule's, on one variable named after a supertype of the concept. The concept's objects SHALL be the supertype's objects for which the condition holds; the population SHALL come from `extends`, never from the entry.

#### Scenario: Customers are business partners with a customer number
- **WHEN** a concept query over the SAP example has metric `count(Customer.*)`
- **THEN** it returns the number of business partners that have a `customer_nr` link

#### Scenario: A comparison carves the subtype
- **WHEN** `Card` extends `Payment` and is derived by `Payment.type == 'card'`
- **THEN** `count(Card.*)` returns the number of payments of type `card`

### Requirement: Several rules are unioned, and a rule may read derived members
The entries of one `derived_by` list SHALL each be evaluated, and the relationship's links or the concept's objects SHALL be the union of what they derive, each distinct tuple once. A rule SHALL read a derived relationship or concept as it reads a mapped one.

#### Scenario: Two rules both fire
- **WHEN** `Person.taxed_at`, declared without a multiplicity, has one rule giving `10.0` and one giving `12.0`, a person satisfies both, and a concept query has dimensions `Person.nr` and `Person.taxed_at` with `to_many_handling` set so the rows are returned
- **THEN** that person appears with `10.0` and with `12.0`

#### Scenario: Two rules give the same value
- **WHEN** a person satisfies two rules that both give `10.0`
- **THEN** that person holds one link

#### Scenario: A rule over a derived relationship
- **WHEN** `Airport.is_delayed` is derived by `Airport.average_departure_delay > 15`
- **THEN** `Airport.is_delayed` is true for the airports whose derived average exceeds 15

### Requirement: A rule that is not evaluated has a typed reason
Every `derived_by` entry SHALL be evaluated exactly as the requirements above read it, or not at all; none SHALL be approximated. An entry that is not evaluated SHALL carry one reason: `unparseable`; `unknown_name` (a concept, relationship, role, variable or function that does not resolve); `type_mismatch` (a fact whose arguments do not fit the relationship's roles, or a comparison of unlike types); `dataset_field` (it reads a dataset field); `recursive` (it reads, through other rules too, what it derives); `not_functional` (a hop that is not declared `ManyToOne` or `OneToOne` in the direction walked); `outside_subset`, naming the construct; `unevaluated_dependency`, naming the rule it reads. A relationship or concept with any entry not evaluated SHALL be not evaluated. Under a mapping a member SHALL further be not readable for: `not_mapped`; `several_datasets` (a link whose positions, or an expression whose fields, come from more than one dataset); `identifier_mismatch` (unioned sources identifying the concept differently).

#### Scenario: Recursion
- **WHEN** `ontology.md`'s `Person.ancestor_of` rules and the People example's `Employee.reports_up_to` rules are read
- **THEN** each relationship is not evaluated for the reason `recursive`

#### Scenario: Each reason
- **WHEN** rules read `Person.gain(Salary)` with no such relationship, `Person.earns(Money) AND Person.ssn(Money)`, `PERSONS.SSN > 0`, `Person.child.earns > 0` with `child` declared without a multiplicity, `Money == SUM[Person.earns] / COUNT[Person]`, and a rule over the relationship of the first
- **THEN** their reasons are `unknown_name`, `type_mismatch`, `dataset_field`, `not_functional`, `outside_subset` and `unevaluated_dependency`

#### Scenario: Mapping-level reasons
- **WHEN** a mapping maps no link for `Flight.registers_longitude_series`, maps a ternary relationship's roles from two datasets, and a concept is populated by two object mappings whose identifiers differ in length
- **THEN** those members are not readable for `not_mapped`, `several_datasets` and `identifier_mismatch`

### Requirement: Rule readings are reported and never refuse a save
Saving, replacing or editing an ontology that the save-time checks accept (`ontologies/ontology-documents` › Ontologies are checked when saved) SHALL succeed whatever its rules read as, and SHALL return, through every surface that reports save warnings, one `not_evaluated` finding per `derived_by` entry that is not evaluated, naming the ontology, the concept or relationship, the entry and its reason. Saving, replacing or editing a mapping SHALL return the same for the mapping-level reasons of the members rules read or queries could read. `validate_datasets` SHALL list both.

#### Scenario: An ontology with a recursive rule saves
- **WHEN** an ontology holding `ancestor_of` is saved
- **THEN** it is stored as written, and the save returns one finding per entry naming `Person.ancestor_of` and `recursive`

#### Scenario: The flights ontology reports nothing
- **WHEN** `flights.ontology.yaml` is saved
- **THEN** the save returns no `not_evaluated` finding

### Requirement: A concept query that cannot be read fails with a typed error
A concept query SHALL fail with a `ConceptQueryError`, before any database is read, naming its reason and what it concerns, when: the ontology is not stored (`unknown_ontology`); its name names several stored ontologies, as Ossie compares identifiers (`ambiguous_ontology`, listing them); no mapping of the datasource that the caller sees resolves and targets it (`no_mapping`); a first segment names no concept (`unknown_concept`) or a later one no member (`unknown_member`), each listing the candidates; a value is read from an entity (`entity_value`); or a member it reads is not evaluated or not readable, with that member's reason.

#### Scenario: A query reads a recursive relationship
- **WHEN** a concept query has dimension `Person.ancestor_of.nr`
- **THEN** it fails with a `ConceptQueryError` naming `Person.ancestor_of` and `recursive`, and no database is read

#### Scenario: Unknown names
- **WHEN** concept queries name ontology `Flghts`, concept `Flite` and member `Flight.rout`
- **THEN** each fails naming `unknown_ontology`, `unknown_concept` and `unknown_member`, the last two listing the concepts and the members of `Flight`

#### Scenario: A name several stored ontologies answer to
- **WHEN** a store holds ontologies `People` and `PEOPLE`, stored before saves refused the pair, and a concept query names `people`
- **THEN** it fails naming `ambiguous_ontology` and both ontologies, before any database is read

#### Scenario: No mapping in the datasource
- **WHEN** a concept query names `Flights` in a datasource holding no mapping to it
- **THEN** it fails naming `no_mapping`

### Requirement: A concept query is rewritten into an ordinary query
A concept query SHALL be rewritten into query-list entries that hold no `ontology` field and read only datasets and stages, before stage ordering, population inference and binding, and SHALL then run as any query: under the caller's session policies, with the engine's fan-out protection, on every supported database. `explain` and `dry_run` SHALL show the rewritten query's plan and SQL.

#### Scenario: Row-level security applies
- **WHEN** a session policy restricts `FLIGHT` to carrier `DL` and a concept query has metric `count(Flight.*)`
- **THEN** it returns the number of `DL` flights

#### Scenario: A root-less concept query
- **WHEN** a concept query has no `population`, dimension `Carrier.name` and metric `count(Flight.*)`
- **THEN** it returns what the hand-written root-less query over `CARRIER` and `FLIGHT` returns

#### Scenario: A forward reference
- **WHEN** a concept query names as its population a stage declared later in the list
- **THEN** it reads that stage, as an ordinary query does

### Requirement: A concept query reads only what its caller may see
The rewrite SHALL read the mappings as the caller sees them (`ontologies/ontology-documents` › Mapping entries hidden by access tags are redacted). A member mapped only from a dataset hidden from the caller SHALL fail as `not_mapped`, and no error, warning, `explain` or `dry_run` output SHALL name a hidden dataset, field or expression.

#### Scenario: A hidden dataset's concept
- **WHEN** a caller who cannot see `AIRCRAFT` runs a concept query with dimension `Aircraft.tailnum`
- **THEN** it fails naming `Aircraft` and `not_mapped`, and names neither `AIRCRAFT` nor a field of it

#### Scenario: The visible part still answers
- **WHEN** that caller runs a concept query with dimension `Carrier.name` and metric `count(Flight.*)`
- **THEN** it answers

### Requirement: Stored queries, refinement and conformances
A saved query or query-backed dataset holding a concept query SHALL be stored as written, validated when saved as any stored query is, and rewritten each time it is read. A refinement SHALL NOT take `ontology`; its clauses SHALL merge into the saved query's final stage and be read under that stage's ontology. Under `conformance="ossie"` a query carrying `ontology` SHALL fail with `E_INVALID_QUERY`, as every key outside Ossie's query shape does. A SLayer SQL statement SHALL carry the field as the trailing setting `ontology` (`lang/extensions`), and SHALL need no other setting.

#### Scenario: A stored concept query
- **WHEN** a query-backed dataset `delays` is saved from `{"ontology": "Flights", "dimensions": [{"field": "Airport.code", "alias": "code"}, {"field": "Airport.average_departure_delay", "alias": "d"}]}`, exported, and read as a population with metric `max(delays.d)`
- **THEN** the export holds the query as written, and the read returns the largest average

#### Scenario: A refinement of a saved concept query
- **WHEN** that saved query runs by name with the refinement `{"filters": "Airport.city.name = 'Atlanta'"}`
- **THEN** it returns Atlanta's airports only

#### Scenario: A refinement cannot set the ontology
- **WHEN** a refinement carries `ontology`
- **THEN** it fails with the typed error naming the key

#### Scenario: Layer 3 refuses the field
- **WHEN** `{"ontology": "Flights", "metrics": ["Flight.id"]}` runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: A statement and back
- **WHEN** the concept query of the first scenario of this capability is printed as SLayer SQL and the statement is run
- **THEN** the statement carries `WITH (ontology = 'Flights')` and no other setting, and returns the query's rows

#### Scenario: A concept statement written by hand
- **WHEN** `SELECT Flight.route.departure.city.name AS city, COUNT(*) AS n FROM Flight GROUP BY 1 WITH (ontology = 'Flights')` runs
- **THEN** it returns one row per departure city name with its number of flights, as the concept query with that dimension and the metric `count(Flight.*)` does

#### Scenario: A dataset is not visible in a concept statement
- **WHEN** a statement carrying `WITH (ontology = 'Flights')` names a dataset of the datasource that is no concept, in `FROM` or as the head of a name
- **THEN** it fails with the typed error naming it, before any database is read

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
