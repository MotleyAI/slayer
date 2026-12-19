# search/ranking Specification

## Purpose
Search orders its hits by relevance across kinds, so that a memory and an entity compete for a place instead of taking turns.

## Requirements

### Requirement: Each retriever ranks all kinds in one list
By default each retriever SHALL return one ranking over all the documents it scores, and reciprocal-rank fusion SHALL merge the retrievers' rankings into the result. The full-text channel and the embedding channel SHALL score every kind in force; the entity-overlap channel SHALL score memories only; the entities named in `entities` or `query` SHALL form their own ranking, in the order given. A memory and an entity SHALL therefore take their places by score, and a kind SHALL NOT be given a place for being a kind.

#### Scenario: The field a question names comes first
- **WHEN** the comparison suite's dataset is searched with the question `which city does a customer live in`, `max_results=3` and the embedding channel off
- **THEN** `probe.customers.city` is the first hit, and no hit is a help topic or `probe.time_spine`

#### Scenario: A weakly matching memory does not outrank the field
- **WHEN** that store also holds a memory whose text shares only the word `customer` with the question
- **THEN** `probe.customers.city` is still the first hit

#### Scenario: A field and the note about it are found together
- **WHEN** a memory `tier is the loyalty tier, from gold (best) to bronze` linked to `customers.tier` is saved and `loyalty tier` is searched with `max_results=3`
- **THEN** the hits include both `probe.customers.tier` and the memory

#### Scenario: Equal scores order the same way every time
- **WHEN** a search whose fused scores tie between a memory and an entity is run repeatedly over an unchanged store
- **THEN** the hits come back in the same order every time

### Requirement: The fusion method is selectable
The search service SHALL offer two fusion methods: `unified`, the default, and `per_kind`, in which each retriever ranks memories and entities in two lists that fusion interleaves, as before this change. The method SHALL be chosen when the service is built and SHALL default to the environment variable `SLAYER_SEARCH_FUSION`; an unset or empty value SHALL mean `unified`, and any other value than the two SHALL be refused when the service is built, with an error naming the variable and the value. The method SHALL NOT be a parameter of a search call.

#### Scenario: The per-kind method interleaves
- **WHEN** a service built with `per_kind` searches a store where the best memory match is weaker than three entity matches
- **THEN** that memory is among the first two hits

#### Scenario: The unified method ranks it by score
- **WHEN** a service built with `unified` runs the same search
- **THEN** the three entities precede the memory

#### Scenario: Both methods in one process
- **WHEN** two services, one per method, are built over the same store in one process
- **THEN** each answers by its own method

#### Scenario: An unknown value is refused
- **WHEN** `SLAYER_SEARCH_FUSION=best` and a search service is built without an explicit method
- **THEN** building fails with an error naming `SLAYER_SEARCH_FUSION` and `best`

### Requirement: The result cap never reorders hits
Under both fusion methods, changing only `max_results` SHALL NOT change the relative order of the hits: the result for a smaller cap SHALL be a prefix of the result for a larger one.

#### Scenario: A smaller cap is a prefix
- **WHEN** the same search runs with `max_results` 3 and 10, under `unified` and under `per_kind`
- **THEN** under each method the three hits are the first three of the ten

### Requirement: The full-text channel ignores stop words
The full-text channel SHALL drop English stop words from the indexed text, the indexed synonyms and the question before matching, and SHALL keep lower-casing and stemming as before. A question made only of stop words SHALL match nothing in the full-text channel. A search for an entity's exact canonical id SHALL still return it, and a synonym match SHALL still outweigh a text match.

#### Scenario: A stop word does not match
- **WHEN** a dataset's description contains `in` and `a` and none of the other words of the question `which city does a customer live in`
- **THEN** the full-text channel does not return that dataset for the question

#### Scenario: A question of stop words
- **WHEN** `search` is called with the question `what is it of the` and the embedding channel off
- **THEN** no hit is returned

#### Scenario: Stemming still applies
- **WHEN** `shipped` is searched over a field whose text contains `shipping`
- **THEN** the field is returned

#### Scenario: A synonym holding a stop word
- **WHEN** a field has the synonym `date of birth`, another field's description mentions `birth`, and `birth` is searched
- **THEN** the field with the synonym ranks first

#### Scenario: A sampled value that is a stop word
- **WHEN** a field's sampled values are `on` and `off` and `off` is searched
- **THEN** the search answers without error, whether or not it returns the field

#### Scenario: A canonical id is still found
- **WHEN** the exact canonical id of a field is looked up in the canonical field of the index
- **THEN** the field is returned
