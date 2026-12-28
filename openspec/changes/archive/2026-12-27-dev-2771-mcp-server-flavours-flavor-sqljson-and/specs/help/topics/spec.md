## MODIFIED Requirements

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

## ADDED Requirements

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
