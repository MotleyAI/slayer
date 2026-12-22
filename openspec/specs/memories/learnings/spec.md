# memories/learnings Specification

## Purpose
Every `inspect` of an entity a memory can reference lists the memories written about that entity, so an agent reading
the entity it is about to use also reads what was learned about it.

## Requirements

### Requirement: An inspect lists the memories that reference the inspected entity
A memory's explicit entities SHALL be the destinations of the entity links in its text, each without its anchor and
leaving out a link withheld from the caller, together with its stored tags when the memory carries no query. `inspect`
of an entity SHALL list every memory the caller can see whose explicit entities include one of the inspected ids:

| Inspected | Inspected ids |
|---|---|
| a field, a metric or an aggregation | `<ds>.<dataset>.<leaf>` |
| a model-scoped metric | `<ds>.<name>` |
| a dataset | `<ds>.<dataset>` and the id of each of its fields, named metrics and aggregations |
| a datasource | `<ds>` |
| a memory | `memory:<id>` |
| a help topic, named `help:<topic>`, by its bare name or as `memory:help.<topic>` | `help:<topic>` |

Whether a memory carries a query SHALL NOT otherwise decide whether it is listed. A memory SHALL NOT be listed on its
own inspect. An inspect of a semantic model, an ontology, an ontology mapping, a section (`<reference>#<anchor>`) or a
collection (no reference) SHALL list no memories, nor SHALL the datasets shown inside a datasource's view. Memories
SHALL be listed in the order the store lists them, and each with its matched entities: its explicit entities that are
inspected ids, sorted.

#### Scenario: Each kind lists the memory tagged with it
- **WHEN** datasource `shop` holds dataset `orders` with field `amount`, metric `revenue` and aggregation `p90`,
  model-scoped metric `arpu`, memory `notes`, and one memory is tagged with each of `shop.orders.amount`,
  `shop.orders.revenue`, `shop.orders.p90`, `shop.arpu`, `shop.orders`, `shop`, `memory:notes` and `help:time`
- **THEN** inspecting `shop.orders.amount`, `shop.orders.revenue`, `shop.orders.p90`, `arpu`, `shop`, `memory:notes`
  and `help:time` each lists the memory tagged with it and no other, and inspecting `shop.orders` lists the memories
  tagged with `shop.orders`, `shop.orders.amount`, `shop.orders.revenue` and `shop.orders.p90`

#### Scenario: A sibling's memory is not listed
- **WHEN** a memory is tagged `shop.orders.status` only, and `shop.orders.amount` is inspected
- **THEN** the memory is not listed

#### Scenario: A memory linked in the text is listed
- **WHEN** a memory with no tags has the text `See [amount](shop.orders.amount).`, and `shop.orders.amount` is
  inspected
- **THEN** the memory is listed with matched entities `shop.orders.amount`

#### Scenario: A query memory is listed by its text links only
- **WHEN** memory `q` is saved with a query reading `orders.status` and the text `See [amount](orders.amount).`, and
  `shop.orders.status`, `shop.orders.amount` and `shop.orders` are inspected
- **THEN** `q` is not listed on `shop.orders.status`, is listed on `shop.orders.amount` with matched entities
  `shop.orders.amount`, and is listed on `shop.orders` with matched entities `shop.orders.amount`

#### Scenario: A query memory with no text links is listed nowhere
- **WHEN** a memory is saved with a query reading `orders.amount` and text with no entity link, and `shop.orders` and
  `shop.orders.amount` are inspected
- **THEN** the memory is listed on neither

#### Scenario: A memory is not listed on its own inspect
- **WHEN** memory `a` is tagged `memory:a` and `memory:b`, memory `c` is tagged `memory:a`, and `memory:a` and
  `memory:b` are inspected
- **THEN** `memory:a` lists `c` and not `a`, and `memory:b` lists `a`

#### Scenario: Every spelling of a help topic lists its memories
- **WHEN** a memory links `help:time` in its text, and the help topic is inspected as `help:time`, as `time` and as
  `memory:help.time`
- **THEN** each lists the memory

#### Scenario: Views that list no memories
- **WHEN** a memory is tagged `shop.orders` and `shop`, and the semantic model holding `orders`, an ontology, an
  ontology mapping, the section `memory:notes#intro`, the dataset collection and the datasource collection are
  inspected, and `shop` is inspected with `compact=false`
- **THEN** none lists a memory, except the inspect of `shop`, which lists the memory once, as its own

#### Scenario: The access view decides
- **WHEN** the caller cannot see dataset `payroll`, memory `m1` is tagged `shop.payroll.salary` only, and memory `m2`
  is tagged `shop.orders` and links `shop.payroll.salary` in its text, and `shop.orders` is inspected
- **THEN** `m1` is not listed, and `m2` is listed with matched entities `shop.orders` only

#### Scenario: Store order
- **WHEN** memories `1`, `2` and `3` are each tagged `shop.orders.amount`, and the field is inspected
- **THEN** they are listed in the order the store lists them

### Requirement: Compact views preview each memory and full views show it
In a compact view (the default) of every kind except a help topic, the listed memories SHALL be shown in markdown as a
`## Learnings (<n>)` block holding one line per memory, `- **memory:<id>** (<matched entities, each in backticks,
comma-separated>): <preview>`, and in JSON as a `learnings` list holding `{"id", "description", "matched_entities"}`
per memory. The preview and `description` SHALL be the memory's `description`, or its first paragraph when it has none,
cut by `descriptions_max_chars`. A compact dataset view SHALL list its memories and SHALL still run no query against
the datasource.

In a full view (`compact=false`), and always for a help topic, whose inspect is always whole, each listed memory SHALL
be shown whole, or by its linking sections as `memories/links` defines them, in markdown as
`- **<label>** (<matched entities>): <text>` with the label `memory:<id>` for a whole memory and
`memory:<id>#<anchor>` for a section, and in JSON as `{"id", "learning", "matched_entities"}` for a whole memory or
`{"id", "matched_entities", "sections": [{"section", "text"}]}` for one shown by its sections. The text SHALL be cut by
`descriptions_max_chars`.

In every view the markdown block SHALL follow the entity's own body and precede its warnings; when no memory is listed
there SHALL be no block and no `learnings` key. On a dataset, `sections` without `learnings` SHALL drop the block in
compact and in full views; on other kinds `sections` stays ignored with its warning.

#### Scenario: A compact field inspect previews the memory
- **WHEN** memory `7` with description `In cents` and the text `amount is in cents.\n\nDivide by 100.` is tagged
  `shop.orders.amount`, and the field is inspected with the default `compact` in markdown and in JSON
- **THEN** the markdown ends, before any warnings, with `## Learnings (1)` and the line
  ``- **memory:7** (`shop.orders.amount`): In cents``, and the JSON holds
  `"learnings": [{"id": "7", "description": "In cents", "matched_entities": ["shop.orders.amount"]}]`

#### Scenario: A memory without a description previews its first paragraph
- **WHEN** that memory has no description
- **THEN** its compact line and its JSON `description` read `amount is in cents.`

#### Scenario: A full field inspect shows the memory whole
- **WHEN** the field is inspected with `compact=false` in markdown and in JSON
- **THEN** the markdown line is ``- **memory:7** (`shop.orders.amount`): amount is in cents.\n\nDivide by 100.``, and
  the JSON entry is `{"id": "7", "learning": "amount is in cents.\n\nDivide by 100.", "matched_entities":
  ["shop.orders.amount"]}`

#### Scenario: descriptions_max_chars cuts the preview and the body
- **WHEN** the field is inspected with `descriptions_max_chars=5`, compact and full
- **THEN** the compact preview and the full text are each cut to 5 characters as a description is cut

#### Scenario: A compact dataset lists its memories
- **WHEN** a memory is tagged `shop.orders.amount`, and `shop.orders` is inspected with the default `compact` and no
  engine able to reach the datasource
- **THEN** the skeleton is followed by `## Learnings (1)` listing the memory, and no query runs

#### Scenario: Dataset sections decide the block
- **WHEN** `shop.orders` has a matching memory and is inspected compact and full with `sections` `["fields"]`,
  `["learnings"]` and none
- **THEN** `["fields"]` shows no `Learnings` block and no `learnings` key, and `["learnings"]` and none show it

#### Scenario: No matching memory, no block
- **WHEN** no memory references `shop.orders.amount`, and the field is inspected in markdown and in JSON
- **THEN** the markdown has no `Learnings` block and the JSON no `learnings` key

#### Scenario: A help topic shows its memories in full
- **WHEN** a memory with a description links `help:time`, and `help:time` is inspected with the default `compact`
- **THEN** its `Learnings` entry shows the memory's whole text, not its description

### Requirement: A query memory's full entry shows its query
In a full view, a listed memory that carries a query SHALL be followed in markdown by that query as a JSON code block,
and SHALL carry it in JSON under `query`, in the shape `search` returns for a memory hit's `query`. A compact entry
SHALL NOT show the query.

#### Scenario: The query follows the memory
- **WHEN** memory `q` carries a query and links `shop.orders.amount` in its text, and the field is inspected full and
  compact, in markdown and in JSON
- **THEN** the full markdown entry is followed by a ```` ```json ```` block holding the query, the full JSON entry
  carries `query` equal to the `query` of `q`'s `search` hit, and neither compact output holds the query

### Requirement: Learnings are the same on every inspect surface
The listed memories and their rendering SHALL be the same through the MCP `inspect` tool, the REST inspect endpoint,
the CLI `inspect` command and the Python client, in markdown and in JSON. In a batch, each entity's block SHALL carry
its own memories, and in JSON each array element its own `learnings`.

#### Scenario: Every surface lists the memory
- **WHEN** a memory is tagged `shop.orders.amount`, and the field is inspected through MCP, REST, the CLI and the
  Python client, in markdown and in JSON
- **THEN** each response lists the memory with matched entities `shop.orders.amount`

#### Scenario: A batch lists each entity's memories
- **WHEN** memory `a` is tagged `shop.orders.amount` and memory `b` `shop.orders.status`, and
  `["shop.orders.amount", "shop.orders.status"]` is inspected as fields in markdown and in JSON
- **THEN** the `amount` block and array element list only `a`, and the `status` ones only `b`

### Requirement: A memory's inspect shows its query
A full `inspect` of a memory that carries a query SHALL show the query: in markdown as a JSON code block after the
memory's text and before its `## Linked entities`, and in JSON under `query`, in the shape `search` returns for a
memory hit's `query`. A compact memory inspect and a section read SHALL NOT show it.

#### Scenario: The full memory view holds its query
- **WHEN** memory `q` carries a query, and `memory:q` is inspected full and compact, in markdown and in JSON
- **THEN** the full markdown holds a ```` ```json ```` block with the query before `## Linked entities`, the full JSON
  carries `query` equal to the `query` of `q`'s `search` hit, and neither compact output holds the query
