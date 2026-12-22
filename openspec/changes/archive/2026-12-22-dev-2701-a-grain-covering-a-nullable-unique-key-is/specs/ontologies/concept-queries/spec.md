## MODIFIED Requirements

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
