# search/kinds Specification

## Purpose
Search can be restricted to chosen kinds of hit, which also makes the help topics searchable on request without putting them in every search.

## Requirements

### Requirement: search filters by kind
`search` SHALL accept `kinds`, a list of `datasource`, `dataset`, `field`, `metric`, `aggregation`, `semantic_model`, `memory` and `help`, on every search surface: the MCP tool and the REST endpoint as `kinds`, the CLI as a repeatable `--kind`, the Python client as `kinds`. With `kinds` unset, the kinds SHALL be every kind except `help`. Only hits of the kinds in force SHALL be returned, entities named in `entities` or `query` included, and the filter SHALL apply before the `max_results` cap. A named entity dropped by the filter SHALL produce a warning naming the entity and `kinds`. An unknown kind or an empty list SHALL be refused with an error listing the valid kinds.

#### Scenario: Only fields are returned
- **WHEN** `search` is called with a question matching a dataset, several of its fields and a memory, `kinds=["field"]` and `max_results=3`
- **THEN** three hits are returned and each has the kind `field`

#### Scenario: The default leaves help out
- **WHEN** `search` is called with a question whose words appear in a help topic body and `kinds` unset
- **THEN** no hit has the kind `help`

#### Scenario: A named help topic needs the kind
- **WHEN** `search` is called with `entities=["help:time"]` and `kinds` unset, over a store holding a memory linked to `help:time`
- **THEN** the memory is returned, no hit has the kind `help`, and a warning names `help:time` and `kinds`

#### Scenario: A named entity outside the kinds
- **WHEN** `search` is called with `entities=["shop.orders.amount"]` and `kinds=["memory"]`
- **THEN** no hit is `shop.orders.amount` and a warning names it and `kinds`

#### Scenario: An unknown kind
- **WHEN** `search` is called with `kinds=["table"]`, and again with `kinds=[]`
- **THEN** each call fails with an error listing the valid kinds

#### Scenario: Every surface takes the filter
- **WHEN** the same question is searched with the kind `field` through the MCP tool, `POST /search`, `slayer search --kind field` and the Python client
- **THEN** all four return the same hits, each of the kind `field`

### Requirement: Help topics are searched on request
When the kinds in force include `help`, the topics of the surface's help catalog SHALL be searched by `question`: each topic's description and body in the full-text channel, and in the embedding channel when one is configured, section by section as `search/sections` requires. A help hit SHALL have the kind `help`, the id `help:<topic>` and the topic's one-line description; under `compact=False` its `text` SHALL be the text of its best section, or the body when the topic has no headings. Help topics belong to no datasource, so under a `datasource` filter they SHALL NOT be returned, and a search that names `help` in `kinds` together with a `datasource` SHALL carry a warning saying so.

#### Scenario: A help search finds the topic
- **WHEN** `search` is called with the question `running total from the start` and `kinds=["help"]`
- **THEN** every hit has the kind `help` and an id of the form `help:<topic>`, and `help:time` or `help:transforms` is first

#### Scenario: A full help hit
- **WHEN** that search runs with `compact=False`
- **THEN** each hit's `text` is the text of its best section and its `description` the one-line description

#### Scenario: Help under a datasource filter
- **WHEN** `search` is called with a question, `kinds=["help", "field"]` and `datasource="shop"`
- **THEN** no hit has the kind `help` and a warning says help topics belong to no datasource

### Requirement: The no-input fallback follows the kinds
A `search` with no `entities`, `query` or `question` SHALL return the newest memories, with its warning, only when `memory` is among the kinds in force. Otherwise it SHALL return no hits and a warning; when `help` is among the kinds, the warning SHALL name the `inspect` call that lists the help topics.

#### Scenario: No input, default kinds
- **WHEN** `search` is called with no input and `kinds` unset
- **THEN** the newest memories are returned with the recency warning, as before

#### Scenario: No input, help only
- **WHEN** `search` is called with no input and `kinds=["help"]`
- **THEN** no hit is returned and a warning names `inspect` with `entity_type="help"`

### Requirement: Help embeddings are cached outside the store
Embeddings of help topics SHALL be kept in the per-user cache directory (`$XDG_CACHE_HOME/slayer/`, or `~/.cache/slayer/` when the variable is unset), keyed by the embedding model and by a hash of the embedded text, and SHALL never be written to the store. A help search SHALL embed only the topics whose vector is missing, in one batched call, and SHALL hold vectors in memory once read. When the directory cannot be written, the search SHALL keep the vectors in memory for the process and answer as usual. A read-only server SHALL NOT write to the cache directory and SHALL create no file or directory there. When embedding fails, the embedding channel SHALL contribute nothing for help and report its usual warning.

#### Scenario: Topics are embedded once per machine
- **WHEN** two processes in turn run a help search with the same embedding model and the same catalog, sharing one cache directory
- **THEN** the first embeds every topic in one batched call and the second makes no embedding call for a topic

#### Scenario: A changed body is embedded again
- **WHEN** a catalog overrides one topic's body and a help search runs over a cache filled for the built-in catalog
- **THEN** exactly that topic is embedded, and the search ranks with the new vector

#### Scenario: An unwritable cache directory
- **WHEN** a help search runs with a cache directory that cannot be written, and runs again in the same process
- **THEN** both searches return help hits ranked by the embedding channel and the topics are embedded once

#### Scenario: A read-only server leaves the cache alone
- **WHEN** a read-only server runs a help search with an embedding model configured and an empty cache directory
- **THEN** the search answers, and the cache directory holds no new file or directory afterwards

#### Scenario: The store holds no help vector
- **WHEN** a help search has run on a writable server with an embedding model configured
- **THEN** the store's embeddings hold no row for a help topic

### Requirement: cypher_filter is deprecated in favour of kinds
Until 3.0, `cypher_filter` SHALL keep its behaviour, with and without the graph extra, and every search that carries it SHALL report a `deprecated_input` warning naming `kinds`; the CLI SHALL report it as one `Deprecated: …` line on stderr and the REST endpoint as other deprecated arguments are reported. Given together with `kinds`, both filters SHALL apply. The search graph SHALL hold no help topic: a search carrying `cypher_filter` SHALL return no help hit, and SHALL carry a warning saying so when `kinds` names `help` or `entities` names a help topic. The description of `cypher_filter` on every surface SHALL be one line stating that it is deprecated and naming `kinds`.

#### Scenario: A Cypher filter still works and warns
- **WHEN** `search` is called with a question and `cypher_filter="MATCH (n:DatasetField) RETURN n.id AS id"`, with the graph extra and without it
- **THEN** each call returns only field hits and a `deprecated_input` warning naming `kinds`

#### Scenario: Both filters intersect
- **WHEN** `search` is called with that Cypher filter and `kinds=["field", "memory"]`
- **THEN** only field hits are returned

#### Scenario: Help under a Cypher filter
- **WHEN** `search` is called with a question, `kinds=["help"]` and a Cypher filter, with the graph extra and without it
- **THEN** each call returns no hit and a warning says the Cypher filter cannot select help topics

#### Scenario: The CLI reports the deprecation once
- **WHEN** `slayer search revenue --cypher-filter "MATCH (n:Dataset) RETURN n.id AS id"` runs with text output
- **THEN** stderr carries exactly one `Deprecated: …` line naming `--kind`
