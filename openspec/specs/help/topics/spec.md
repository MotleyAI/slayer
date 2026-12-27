# help/topics Specification

## Purpose
SLayer's conceptual help is a read-only set of topics shipped with the package and served to agents on every surface, independent of the user's store.

## Requirements

### Requirement: Help topics are a read-only kind served from a catalog
A help topic SHALL have an id, a one-line description stating when to read it, and a self-contained body. Its canonical id SHALL be `help:<topic>` and its entity kind `help`. A catalog SHALL have a flavour, `json` or `sql`. The built-in catalog of either flavour SHALL hold the topics `intro`, `datasets`, `workflow`, `aggregations`, `transforms`, `time`, `relationships`, `json_queries` and `sql_queries`, in that order, with `{{product}}` substituted; `json_queries` SHALL describe the query object and `sql_queries` the SLayer SQL statement, with the same body in both flavours. A catalog SHALL be composable from another with overrides and extra topics, keeping its flavour: an override SHALL target an existing topic, an override's id SHALL equal its key, duplicate ids SHALL be refused, and an unknown placeholder SHALL be refused. Help topics SHALL never be written to storage or read from it, and SHALL be visible under every access policy.

#### Scenario: A fresh store serves help and stays untouched
- **WHEN** a server starts over an empty writable store and `help:intro` is inspected
- **THEN** the built-in body is returned and the store holds no memory, no embedding and no other content for any help topic

#### Scenario: A host composes its catalog
- **WHEN** a catalog is built from the built-in `sql` one with the product name `Motley`, an override of `time` and an extra topic `motley.x`
- **THEN** it holds the nine built-in topics in their order with the overridden `time`, then `motley.x`, no body contains `{{product}}`, and its flavour is `sql`

#### Scenario: Invalid compositions are refused
- **WHEN** a catalog is composed with an override naming no existing topic, with an override whose id differs from its key, with a duplicate id, or from text holding an unknown placeholder
- **THEN** each composition fails with an error naming the offending id or placeholder

#### Scenario: Help is visible under an access policy
- **WHEN** a caller restricted by an access policy inspects `help:intro` and lists the help topics
- **THEN** both answer as they do for an unrestricted caller

#### Scenario: Both shape topics in both flavours
- **WHEN** the help topics of the built-in catalog of each flavour are listed
- **THEN** each lists the nine topics, and the bodies of `json_queries` and of `sql_queries` are the same in both

### Requirement: Surfaces serve the catalog they are given
The MCP server factory, the REST app factory, the inspect service and the search service SHALL accept a help catalog and SHALL serve that catalog. A surface given no catalog SHALL serve the process default, which is the built-in catalog unless the deprecated seeding form has set another; an MCP server or REST app given no catalog SHALL serve the built-in catalog of its flavour, and `slayer serve` SHALL serve that catalog on its REST routes too. The two factories SHALL refuse a catalog whose flavour differs from the server's, with an error naming both flavours. A catalog given to one surface SHALL NOT affect another surface in the same process.

#### Scenario: Two servers with different catalogs
- **WHEN** two MCP servers are created in one process, one with a catalog holding the extra topic `motley.x` and one with the built-in catalog
- **THEN** the first lists and returns `help:motley.x`, and the second reports it as unknown

#### Scenario: A catalog of the wrong flavour
- **WHEN** an MCP server or a REST app of the `sql` flavour is created with a catalog of the `json` flavour
- **THEN** the creation fails with an error naming `sql` and `json`

#### Scenario: A server without a catalog serves its flavour's
- **WHEN** an MCP server of the `sql` flavour is created with no catalog and `help:time` is inspected
- **THEN** its examples are SLayer SQL statements

### Requirement: inspect reads and lists help topics
On every inspect surface (MCP tool, REST endpoint, CLI, Python client), `inspect` with `entity_type='help'` and a reference `help:<topic>` or the bare topic name SHALL return the topic's full body whatever the `compact` setting, in markdown and json, for a single reference and in a batch. An explicit `descriptions_max_chars` SHALL still truncate. With `entity_type='help'` and no reference it SHALL list every topic of the catalog in catalog order with its id and description. An unknown topic SHALL fail with an error listing the known topic ids. Memories SHALL keep the compact preview behaviour.

#### Scenario: Default inspect of a help topic returns its body
- **WHEN** `inspect` is called with `reference="help:intro"`, `entity_type="help"` and no `compact`
- **THEN** the full topic body is returned, not only its one-line description

#### Scenario: A bare topic name is accepted
- **WHEN** `inspect` is called with `reference="time"` and `entity_type="help"`
- **THEN** it returns what `reference="help:time"` returns

#### Scenario: Host help topics are included
- **WHEN** a host topic `help:motley.x` is inspected with `compact=True`
- **THEN** its full body is returned

#### Scenario: Explicit truncation still applies
- **WHEN** a help topic is inspected with `descriptions_max_chars` set
- **THEN** the body is truncated to that length

#### Scenario: The topics are listed
- **WHEN** `inspect` is called with `entity_type="help"` and no reference, in markdown and in json
- **THEN** each answer names every topic of the catalog in catalog order with its `help:<topic>` id and its description

#### Scenario: A batch of topics
- **WHEN** `inspect` is called with `reference=["help:time", "help:queries"]` and `entity_type="help"`
- **THEN** one block per topic is returned in that order, each with its full body

#### Scenario: An unknown topic
- **WHEN** `inspect` is called with `reference="help:nope"` and `entity_type="help"`
- **THEN** it fails with an error listing the known topic ids

#### Scenario: Other memories stay compact
- **WHEN** a user memory is inspected with the default `compact`
- **THEN** only its one-line description is returned

### Requirement: Help topics are entities that references can name
A `help:<topic>` id SHALL resolve wherever an entity reference is accepted. A memory SHALL be able to link a help topic, and the link SHALL count as live for as long as the catalog holds the topic. A reference to a topic the catalog does not hold SHALL be treated as any other unresolvable reference on that surface.

#### Scenario: A memory links a help topic
- **WHEN** a memory is saved with `linked_entities=["help:time"]` and then read back
- **THEN** it is saved without a resolution warning and its entities include `help:time`

#### Scenario: Memories linked to a topic are found by it
- **WHEN** `search` is called with `entities=["help:time"]` over a store holding a memory linked to `help:time`
- **THEN** that memory is returned with `help:time` among its matched entities

### Requirement: The reference spelling memory:help.<topic> is deprecated
Until 3.0, a reference `memory:help.<topic>` whose `<topic>` the active catalog holds SHALL be read as `help:<topic>` with a `deprecated_input` warning naming the new spelling, wherever a reference is accepted: `inspect` (with `entity_type` `memory` or `help`), the `entities` of `search`, and the links of `save_memory`. A memory id that starts with `help.` and names no catalog topic SHALL stay an ordinary memory.

#### Scenario: The old spelling is inspected
- **WHEN** `inspect` is called with `reference="memory:help.intro"` and `entity_type="memory"`
- **THEN** the full body of `help:intro` is returned with a `deprecated_input` warning naming `help:intro`

#### Scenario: The old spelling is linked
- **WHEN** a memory is saved with `linked_entities=["memory:help.time"]`
- **THEN** it is stored with the entity `help:time` and the response carries a `deprecated_input` warning

#### Scenario: A user memory named like help
- **WHEN** a user memory with the id `help.mynotes` exists, no catalog topic is named `mynotes`, and `memory:help.mynotes` is inspected
- **THEN** the user memory is returned without a deprecation warning

### Requirement: The seeding entry points are deprecated forms
Until 3.0, `seed_help_memories(storage, topics=…)` SHALL emit a deprecation warning naming the catalog argument, SHALL write nothing to the store, and SHALL set the process default catalog to the given topics, reading a topic id that starts with `help.` as the id without that prefix. The names `HelpTopic`, `load_help_topics`, `merge_help_topics`, `HELP_TOPICS` and `DEFAULT_HELP_CONTEXT` SHALL stay importable from `slayer.memories.help_seed` and keep their behaviour. `with_bundled_help(storage)` SHALL return the storage it was given, with a deprecation warning. The server factories SHALL accept and ignore the `_seed_help` argument.

#### Scenario: A host that still seeds
- **WHEN** a host calls `seed_help_memories(storage, topics=…)` with a topic whose id is `help.motley.x` and then creates an MCP server without a catalog
- **THEN** a deprecation warning is emitted, the store is unchanged, and the server returns `help:motley.x`

#### Scenario: An explicit catalog wins over the seeded default
- **WHEN** `seed_help_memories` has set a default holding `help:motley.x` and a server is created with the built-in catalog passed explicitly
- **THEN** that server reports `help:motley.x` as unknown

### Requirement: Help rows left in a store read as deleted
Until 3.0, a stored memory whose id is `help.<topic>` for a topic of the active catalog, or the id of a retired built-in topic (`help.formulas`, `help.filters`, `help.extending`, `help.models`, `help.joins`), SHALL read as deleted on every surface: it is not listed, not returned by `search`, not returned by `inspect` as a memory, and its embedding is not used. Such an id SHALL NOT be writable: saving a memory under it SHALL be refused on every surface with an error naming the help topic, and nothing SHALL be written. From 3.0 such an id is an ordinary memory id. A plain load or server start SHALL NOT delete such rows. `slayer storage upgrade` SHALL delete them and their embeddings, and SHALL report them in a dry run without deleting.

#### Scenario: A store seeded by an earlier version
- **WHEN** a server starts over a store holding the memory rows `help.time` and `help.joins` written by an earlier version, and a search for a word of the old `help.time` body runs with `kinds=["memory"]`
- **THEN** no hit is a help row, listing memories omits both rows, and the store's files are unchanged

#### Scenario: Upgrade deletes the rows
- **WHEN** `slayer storage upgrade` runs over that store
- **THEN** the rows `help.time` and `help.joins` and their embeddings are gone, and a user memory in the same store is unchanged

#### Scenario: A dry run reports without deleting
- **WHEN** `slayer storage upgrade --dry-run` runs over that store
- **THEN** it names both rows and the store is unchanged

#### Scenario: A help row id cannot be written
- **WHEN** `save_memory` is called with the id `help.time`, and again with the id `help.formulas`
- **THEN** each call fails with an error naming the help topic, and the store is unchanged

### Requirement: Renamed topics and sections keep resolving
The topic ids `queries` and `sql` SHALL be read as `json_queries` and `sql_queries`, with a `deprecated_input`
warning naming the new id, wherever a help reference or a topic id is accepted: `inspect`, the `entities` of
`search`, the links of a saved memory (stored under the new id), a help topic's own links, and the override keys of
a catalog composition. A section anchor retired by a rewrite SHALL be read as the anchor of the section that now
holds its content, in the same places, with the same warning. Every retired id and anchor SHALL name a topic or
section the built-in catalog holds. An anchor that names no section and is not a retired one SHALL be answered as
before: a stored link reads as the topic's list of anchors, and a new link is refused.

#### Scenario: The old topic ids are inspected
- **WHEN** `help:queries` and `help:sql` are inspected
- **THEN** the bodies of `help:json_queries` and `help:sql_queries` are returned, each with a `deprecated_input`
  warning naming the new id

#### Scenario: A memory links an old id
- **WHEN** a memory is saved whose text links `help:queries`
- **THEN** it is stored linking `help:json_queries` and the response carries a `deprecated_input` warning

#### Scenario: A host overrides an old id
- **WHEN** a catalog is composed with an override keyed `queries`
- **THEN** the override replaces `json_queries` and a deprecation warning names the new id

#### Scenario: A retired anchor
- **WHEN** a section reference using an anchor the rewrite retired is inspected
- **THEN** the section that now holds its content is returned with a `deprecated_input` warning

#### Scenario: Every retired name has a destination
- **WHEN** each retired topic id and each retired anchor is resolved against the built-in catalog of each flavour
- **THEN** each names a topic or a section that catalog holds

### Requirement: Shared topics show their examples in the catalog's flavour
In the topics other than `json_queries` and `sql_queries`, every query example SHALL be written twice, as a query
object and as a SLayer SQL statement, and a catalog SHALL show only the version of its flavour. The text outside
the examples SHALL be the same in both flavours. The two versions of an example SHALL return the same rows.

#### Scenario: One language per catalog
- **WHEN** the body of each shared topic is read from the built-in catalog of each flavour
- **THEN** the `json` catalog holds no SLayer SQL statement example and the `sql` catalog no query-object example,
  and removing the examples leaves the same text in both

#### Scenario: The two versions agree
- **WHEN** both versions of every example pair are run against a datasource seeded with the datasets they name
- **THEN** each pair returns the same rows
