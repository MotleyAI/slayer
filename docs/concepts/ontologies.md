# Ontologies and Mappings

SLayer imports, checks, stores and exports [Ossie](https://github.com/apache/ossie) Layer 4 documents: **ontologies**, which declare concepts, their relationships, identifiers and rules, and **mappings**, which populate an ontology's concepts from one semantic model's datasets. Agents see the concepts in `inspect` and `search`, and `validate_datasets` checks the semantic model and its data against the ontology. A query can be written in an ontology's concepts and relationships ([Queries by concept](#queries-by-concept)).

## What SLayer does with them

- **Import and export.** `slayer import-osi` recognises an ontology by its root `concepts` list, each concept naming itself in `name`, and a mapping by its root `concept_mappings`, `ontology_ref` and `semantic_model_ref` keys; `slayer export-osi --ontology` / `--mapping` writes one back ([Importing](../osi/osi_import.md), [Exporting](../osi/osi_export.md)). An ontology in the shape before Ossie 0.3.0 (root `ontology`, concepts named in `concept`) is refused on every surface; one already stored is listed, inspectable and deletable, but does not load, and the mappings targeting it are unresolved.
- **Storage.** Ontologies are stored once per store, by name; mappings per datasource, by name. A document's name is the `name` it declares, so saving it under another name is refused, as is saving an ontology whose name another stored ontology answers to as Ossie compares identifiers. Each is stored as the text it was saved with and exports byte-identical, comments, `prefixes`, `iri` values and `annotations` included. Deleting a datasource deletes its mappings.
- **Checks.** Every save is refused, with every problem listed, when the document fails the upstream schema, any check upstream Ossie's validator makes, or SLayer's own rules below.
- **Surfaces.** Ontologies and mappings are listed, read, created, replaced and deleted through the Python storage API and client, REST, the CLI (`slayer ontologies …`, `slayer ontology-mappings …`) and MCP, where `inspect` shows them as the entity types `ontology` and `ontology_mapping`. `inspect` of an ontology returns its concept graph (compact), plus its stored text (full).

## Ontology checks

Besides the upstream schema and validator, an ontology is refused when a concept is declared twice, a relationship name repeats within its concept, two roles of one relationship share an effective name (the first role is named after its concept, each further role by its `name`, else its concept), the `extends` graph has a cycle, a value type extends an entity type or reaches no built-in (`Any`, `Boolean`, `Date`, `DateTime`, `Decimal`, `Float`, `Integer`, `String`), an entity type extends a value type or a built-in, a QName `iri` uses an undeclared prefix, an `identify_by` entry is not a binary relationship of the concept or a concept it extends, or a `verbalizes` pattern does not name each role of its relationship exactly once, as `{Concept}` or `{Concept:role}` (`{Store:destination} receives shipments from {Store} in {NrDays}`). Names are compared as Ossie compares identifiers, except inside a pattern, where they compare exactly.

`requires` and `derived_by` rules are stored and exported as written. SLayer checks the forms described in [Checks against the data](#checks-against-the-data) and lists every other `requires` as not checked; it does not interpret `derived_by`.

## Mapping resolution

A mapping belongs to one datasource and must resolve when saved:

- `ontology_ref.name` names a stored ontology; `semantic_model_ref.name` names a semantic model of the datasource, else the datasource itself (every dataset it holds). A reference's `iri` is kept and never fetched.
- At most one mapping of the datasource relates a given ontology and semantic model; a second one is refused, naming the stored one. Stored duplicates are each unresolved, naming the others.
- Every concept and relationship it names is declared, through `extends`, at the position it is used; a link-mapping node at depth *k* names a relationship of arity *k*; an object mapping uses `expression` only for a value type or an entity with a simple identifier, and its `referent_mappings` name each identifying relationship exactly once.
- Every `expression` is a row-level SQL expression over `dataset.field` references of the referenced semantic model, with no aggregate or window. SLayer reads `<value> WHERE ( <predicate> )`, which the upstream examples use but the Ossie spec does not yet define, as the value kept only for the rows where the boolean predicate holds.
- An expression's type must fit the built-in its concept reaches: any numeric type for `Integer`, `Decimal` and `Float`; a date or timestamp for `DateTime`; the same type otherwise; anything for `Any`. An expression of unknown type (an untyped field) is accepted and listed in one note per save.

## Stored mappings stay valid

An explicit change that would break a stored mapping is refused, naming the mapping and each problem: saving, editing or deleting an ontology, a semantic model or a dataset, and removing a field. Deleting a mapping is always allowed. A change that follows the database (ingest, applying schema drift) applies and warns instead; the mapping is then listed and inspected as unresolved, with its problems, until it is saved again.

With [row-level security](row-level-security.md), a caller reads a mapping without the concept mappings that read a dataset hidden from them, and a save by that caller keeps those entries. Ontologies are visible to every caller.

## Concepts as agent context

Every mapping that resolves annotates the datasets of the semantic model it resolves against, as the caller sees the mapping:

- **Fields.** One annotation per mapped position whose expression reads the field: the ontology and mapping, the concept expected there and its `extends` chain (`Delay → NrMinutes → Decimal`), its role — `value` (a value-type position), `identifies` (an identifying position of an object mapping of the dataset's own concept) or `references` (any other entity position) — the relationship it takes part in, and the expression when it is not a plain field. The annotation carries the concept description, the relationship's verbalization filled with the mapped expressions (`Flight `FLIGHT.id` has departure Delay `FLIGHT.dep_delay``), and the value type's `requires`, supertypes' included, as domains: a closed range as `1–10`, a one-sided bound as `<= 90`, an enumeration as `one of A, B, C, D`, any other rule as written and marked not checked.
- **Datasets.** A dataset's own concepts are the entities it produces that no `ManyToOne` or `OneToOne` link of another entity produced in the same dataset reaches; every other entity it produces is listed as also populated (`AIRCRAFT` is an `Aircraft` and also populates `Model`, `Manufacturer` and `Carrier`).
- **Relationships.** A dataset relationship lines up with a binary ontology relationship `C.r` to an entity `E` when, paired in order by `E`'s identifiers, its fields on one side are the plain fields the `E` referents under `C` read and those on the other side are the plain fields `E`'s own object mapping reads, in either orientation.

`inspect` shows these annotations on datasets, fields and relationships, in markdown and json. `search` indexes concept names, `extends` chains, descriptions and verbalizations in every channel, and `entities` accepts `concept:<Concept>` and `concept:<Ontology>.<Concept>`, which select every visible field and dataset annotated with that concept or a subtype:

```json
{"datasource": "flights", "entities": ["concept:Delay"]}
```

Saving, editing or deleting a mapping or an ontology refreshes the search entries of the datasets whose annotations change. A caller never sees an annotation or a search text derived from a dataset hidden from them.

## Checks against the semantic model

These run on every save and edit of a mapping, an ontology, a semantic model or a dataset, returned as `ontology_mismatch` warnings (a Python `UserWarning` without a warnings list), and from `validate_datasets`. They report and never refuse a save or change a model:

- **Identifiers.** A dataset's own concept, identified by plain fields of it, should be unique by the dataset's keys: its primary key, its `unique` fields and its enforced key sets, any of which is a subset of the identifying fields. A mismatch suggests the key to declare.
- **Multiplicity.** A lined-up relationship should be to-one from `C` to `E` for `ManyToOne`, and one-to-one for `OneToOne`. A contradicting cardinality is reported; a missing one is reported with the cardinality to declare. The ontology's multiplicity never changes how a query over datasets is evaluated, and never marks a relationship `trusted`.

## Checks against the data

`validate_datasets` runs these as SLayer queries under the caller's policies and reports the violations' count and up to five samples:

- **Value constraints** (`constraint`). Each value-type `requires` that is a condition on the value type alone — literals, comparisons, `IN`, arithmetic, Layer 1 functions (`LENGTH(BusinessPartnerNumber) <= 10`), `AND`, `OR`, `NOT` — supertypes' included, at every position mapping that value type or a subtype from one dataset: rows where the mapped value is not NULL, the mapping's predicate holds and the rule does not.
- **Required links** (`required_link`). Each entity-level `requires` that is a single path `E.r` (`requires: [ Airport.latitude ]`), per position producing `E` objects: the objects (identifiers with no NULL part) that no mapped position links through `E.r` with a non-NULL value, across datasets.
- **Rules** (`rule`), once per ontology over every mapping that targets it, read as a concept query reads the data:
  - document level: a closed formula of comparisons over literals, arithmetic, functions, aggregates `AGG[ e WHERE F ]` without `GROUP BY` over one concept each, and `EXISTS ( F )` (`COUNT[Airport] > 0`); one violation when it does not hold;
  - entity level: a condition on one variable named after the concept or a supertype (`Payment.id > 0`), for every object of the concept, a subtype's included;
  - relationship level: a condition on the relationship's roles by effective name, for every first-role object with a link, counted once (`Flight.scheduled_departure < Flight.scheduled_arrival`, `Employee <> manager`); a further role reads the link's role, which needs the relationship binary and `ManyToOne` or `OneToOne`.

Conditions are two-valued, as Ossie reads them: a comparison over a missing link or a value that is absent is false, so `NOT (Person.monthly_income > 500)` holds for a person with no income, and a flight with a departure and no arrival violates `Flight.scheduled_departure < Flight.scheduled_arrival`. Entities compare by their identifying values (`Flight.operated_by(Aircraft.carrier)`).

Everything SLayer does not check is listed as `not_checked`, with a typed `reason` and a `detail` naming what it concerns: a rule that is not read (`unparseable`, `unknown_name`, `type_mismatch`, `dataset_field`, `not_functional`, `outside_subset`, `unevaluated_dependency`), one reading a member the caller's mappings leave unreadable (`not_mapped`, `several_datasets`, `identifier_mismatch`), a position whose expression reads several datasets (`several_datasets`), a check the database rejects (`query_failed`, with its message) and a mapping that does not resolve (`unresolved_mapping`, with its problems; its `ontology` is null when the stored mapping names none readably). `inspect` of an ontology shows each `requires` entry as checked or with the reason the ontology alone gives. Every ontology finding is report-only: `slayer validate-datasets --force-clean` never acts on one.

## Queries by concept

A query object with `ontology` set to a stored ontology's name is a **concept query**: its references read the ontology's concepts and relationships, through every mapping of the datasource that resolves and targets the ontology, as the caller sees it.

```json
{"ontology": "Flights",
 "dimensions": [{"field": "Flight.operated_by.name", "alias": "carrier"}],
 "metrics": [{"metric": "count(Flight.*)", "alias": "flights"}]}
```

- **Names.** The first segment of a reference is another entry of the query list, else `time_spine`, else a concept; datasets are not visible. Names compare as Ossie compares identifiers. Each further segment names a member of the concept reached so far, the nearest declaration through `extends` first: a binary relationship to a value is a field, one to an entity a relationship, a unary relationship a boolean field (true for the objects it links), and a relationship of arity three or more a relationship to its links, whose members are its further roles by effective name. A concept name walks a relationship backwards (`Route.Flight.id`). Reading an entity where a value is read is refused, naming its identifying relationships.
- **Data.** A concept's objects are the distinct identifier tuples, with no NULL part, that the object mappings of it and of its subtypes produce (rows are read without de-duplication when the dataset's keys prove them distinct, keeping only rows whose identifier fields without non-null evidence, [`not_null` or `enforced_not_null`](datasets.md#cell-keys), are non-NULL); a relationship's links are the distinct role tuples of every link mapping naming it, or of its rules. Several sources are unioned. A hop to an entity reaches only objects of that concept, so a value read through a missing link is NULL. A `ManyToOne` or `OneToOne` multiplicity is declared on the hop, never trusted; a relationship without one reads as to-many under `to_many_handling`.
- **Everything else** — filters, aggregation, time dimensions, transforms, order, limit, variables, stages, `explain` and `dry_run` — behaves as in a query over a semantic model whose datasets were the concepts, and an unaliased item gets the result key it would have there (`Airport.city.name`, `Airport._count`). The query runs under the caller's policies, on every supported database.
- **Rewriting.** SLayer rewrites a concept query into an ordinary query list — a stage per concept and link source, query-local relationships between them — before it plans it; `dry_run` and `explain` show the rewritten query. A query may mix both kinds of entries; a set query and a refinement take no `ontology`. A saved query or query-backed dataset keeps the concept query as written and rewrites it each time it is read. Under `conformance="ossie"` the field is refused. In SLayer SQL it is the trailing setting `ontology` (with `native_names = TRUE`).

### Rules

`derived_by` entries are read in the Ontology Working Group's formula language and evaluated in these forms:

- **Row rules** of a relationship: a condition on its first role in which every other role is bound — `Role == <expression>`, `path(Role)`, or the entry's own value for the last role (`Person.monthly_income * 12`) — with local variables (`monthly == Person.monthly_income`). Every path starts from the first role and every hop is `ManyToOne` or `OneToOne`, bar the last hop of an existence test.
- **Aggregate rules**: `Role == AGG[ e WHERE F GROUP BY g, … ]` (either side, or the aggregate alone), grouped by exactly the other roles, each bound in `F` to a path from one further variable, every hop functional; a combination no object reaches has no link.
- **Concept rules**: a condition on one supertype of the concept (`Payment.type == 'card'`); the objects are that supertype's for which it holds.

The entries of one list are unioned, and a rule may read derived members. A `requires` or `derived_by` entry that holds nothing (only whitespace, comments or semicolons) is refused on save, as upstream Ossie's validator refuses it. An entry that is not evaluated has one reason: `unparseable`, `unknown_name`, `type_mismatch`, `dataset_field`, `recursive`, `not_functional`, `outside_subset` or `unevaluated_dependency`; under a mapping a member is further unreadable as `not_mapped`, `several_datasets` (a link or expression read from several datasets) or `identifier_mismatch` (sources identifying a concept differently). None is approximated: saving never fails for them, and ontology and mapping saves, `validate_datasets` and `inspect` report them as `not_evaluated`, but a concept query reading such a member fails with a `ConceptQueryError` naming it and its reason, before any database is read. The same error reports an unknown ontology (`unknown_ontology`), a name several stored ontologies answer to (`ambiguous_ontology`), no mapping in the datasource (`no_mapping`), and unknown concepts and members (`unknown_concept`, `unknown_member`, with the candidates).

A member mapped only from a dataset hidden from the caller is `not_mapped` for that caller; no error, warning or plan names the hidden dataset.

See [Ossie compliance](../interfaces/ossie-compliance.md#layer-4-ontologies-and-mappings) for what SLayer claims about Layer 4.
