## ADDED Requirements

### Requirement: A memory can reference a model-scoped metric
A `linked_entities` entry and an entity link's destination naming a model-scoped metric, bare or as `<ds>.<name>`, SHALL resolve to it and SHALL be stored as `<ds>.<name>`. A bare name that names no dataset SHALL resolve to a model-scoped metric of that name before a field, metric or aggregation of that name, in the first datasource in priority order that declares one, names matching as `queries/identifier-case` specifies. `inspect` of a memory SHALL list a live model-scoped metric it references with kind `metric` and the metric's description. For a caller who cannot see a model-scoped metric, `<ds>.<name>` SHALL count as hidden, as an id of a hidden dataset does. Removing a model-scoped metric, from its document or by deleting the document, SHALL remove `<ds>.<name>` from every memory's tags, as deleting a field removes the field's id; a link to it SHALL then read as dangling.

#### Scenario: A tag and a link are stored canonical
- **WHEN** datasource `shop` declares model-scoped metric `arpu`, and through MCP, REST, the CLI and the Python client a memory is saved with `linked_entities` `["arpu"]` and another with the text `See [arpu](arpu).`
- **THEN** the first is tagged `shop.arpu`, the second stores the text `See [arpu](shop.arpu).`, and listing memories for `shop.arpu` returns both

#### Scenario: The qualified form
- **WHEN** a memory is saved with `linked_entities` `["shop.arpu"]` and the text `See [arpu](shop.arpu).`
- **THEN** it is saved tagged `shop.arpu`, with its text unchanged

#### Scenario: A bare name prefers the model-scoped metric
- **WHEN** dataset `orders` of `shop` also has a field `arpu`, and a memory is saved with `linked_entities` `["arpu"]`
- **THEN** it is tagged `shop.arpu`

#### Scenario: inspect lists it as a metric
- **WHEN** a memory tagged `shop.arpu` is inspected in markdown and in JSON
- **THEN** its linked entities list `shop.arpu` with kind `metric` and the metric's description, not dangling

#### Scenario: search finds it by the bare name
- **WHEN** a memory is tagged `shop.arpu`, and `search(entities=["arpu"])` is called
- **THEN** the memory is returned with `shop.arpu` among its matched entities

#### Scenario: The access view hides it
- **WHEN** `arpu` reads dataset `payroll` of its document, which the caller cannot see, memory `m1` is tagged `shop.arpu` only, and memory `m2` is tagged `shop.orders` and links `shop.arpu`
- **THEN** `m1` is not listed, searched or inspectable for that caller, and `inspect` of `m2` flags `shop.arpu` as dangling

#### Scenario: Removing the metric strips its tag
- **WHEN** a memory is tagged `shop.orders` and `shop.arpu` and links `shop.arpu` in its text, and `arpu` is removed from its document, and in a second run the document is deleted
- **THEN** each time the memory's tags are `shop.orders` only, its text is unchanged, and `inspect` of it flags `shop.arpu` as dangling

## MODIFIED Requirements

### Requirement: Entity links are stored as canonical ids
When a memory is saved, on every surface, each entity link's destination SHALL be resolved as a `linked_entities` entry is, `help:` destinations and their anchors against the surface's help catalog, and SHALL be stored as its canonical id: `<ds>`, `<ds>.<dataset>`, `<ds>.<dataset>.<leaf>`, `<ds>.<metric>` for a model-scoped metric, `memory:<id>` or `help:<topic>`, followed by the given `#<anchor>` when it has one. Only the destination SHALL change: the label, a link title, angle brackets around the destination and every other character of the text SHALL be stored as given. An anchor SHALL follow only a memory or help-topic destination and name one of its sections, and an in-text anchor a section of the memory being saved. A destination that does not resolve, resolves ambiguously or names an unknown anchor SHALL refuse the save, on every surface, with a typed error naming the link, and the candidates when it is ambiguous. `memory:help.<topic>` SHALL be stored as `help:<topic>` with the deprecation warning a `linked_entities` entry gets. The response SHALL list each destination it rewrote with its canonical id.

#### Scenario: A short form is stored canonical
- **WHEN** a memory with the text `Use [amount](orders.amount) for revenue.` is saved through MCP, REST, the CLI and the Python client, on datasource `shop`
- **THEN** each stores the text `Use [amount](shop.orders.amount) for revenue.`, and each response lists `orders.amount` as rewritten to `shop.orders.amount`

#### Scenario: Every destination form is rewritten in place
- **WHEN** a memory is saved whose text holds `[a](<orders.amount> "the total")`, a reference definition `[t]: orders.amount` and `[a](memory:help.time)`
- **THEN** the stored text differs from the given text only in the destinations, which read `<shop.orders.amount>`, `shop.orders.amount` and `help:time`, and a deprecation warning names `help:time`

#### Scenario: A bad link refuses the save everywhere
- **WHEN** a memory whose text links `orders.amout` is saved through MCP, REST, the CLI and the Python client
- **THEN** each save fails with a typed error naming `orders.amout`, and no memory is stored

#### Scenario: An ambiguous link names the candidates
- **WHEN** a memory links `orders` and datasources `shop` and `crm` both hold a dataset `orders`
- **THEN** the save fails with an error naming `shop.orders` and `crm.orders`

#### Scenario: An unknown anchor is refused
- **WHEN** a memory links `memory:notes#nowhere` and memory `notes` has no section `nowhere`, and another links `[below](#nowhere)` to a heading it does not have, and a third links `orders.amount#notes`, a field
- **THEN** each save fails with a typed error naming the link

### Requirement: A memory's entities are its tags and its links
A memory's entities SHALL be its stored entity tags together with the destinations of the entity links in its text, each without its anchor. Every reader of a memory's entities SHALL read this set: listing memories by entity, the datasource filter of `search`, the entity-overlap ranking, a hit's `matched_entities`, the access view, the cascade of a deletion and the search graph's mentions. An inspect's `Learnings` SHALL read a memory's explicit entities, as `memories/learnings` defines them. Reading a memory SHALL NOT resolve a reference. Removing a link from the text SHALL remove that entity unless a tag still names it. `linked_entities` MAY be omitted or empty when the text holds at least one entity link; a memory with neither SHALL be refused as today.

#### Scenario: A link-only memory is found by its entity
- **WHEN** a memory saved with no `linked_entities` and the text `See [amount](orders.amount).` exists, and `search(entities=["shop.orders.amount"])` is called, memories are listed for `shop.orders.amount`, and `orders` is inspected
- **THEN** the memory is returned with `shop.orders.amount` among its matched entities, is listed, and appears in the `Learnings` of `orders`

#### Scenario: Tags and links together
- **WHEN** a memory tagged `shop.customers` links `shop.orders.amount` in its text
- **THEN** its entities are `shop.customers` and `shop.orders.amount`

#### Scenario: Removing a link removes the entity
- **WHEN** that memory is saved again with the link removed from its text
- **THEN** its entities are `shop.customers` only, and listing memories for `shop.orders.amount` no longer returns it

#### Scenario: Neither tags nor links
- **WHEN** a memory with no `linked_entities` and no entity link is saved
- **THEN** the save fails as it does today

### Requirement: Learnings show the linking sections
In the full view of any inspect's `Learnings`, a memory with headings that matches the inspected ids only through its links SHALL be shown by the sections whose links, leaving out those withheld from the caller, name an inspected id, each labelled with its `memory:<id>#<anchor>` reference. A memory that matches through a tag it counts as an explicit entity, or has no headings, SHALL be shown whole, as today. A compact view SHALL preview the memory instead.

#### Scenario: A glossary shows its matching section
- **WHEN** memory `glossary` has sections `Margin` and `Amount`, only `Amount` links `shop.orders.amount`, and `orders` is inspected with `compact=false`
- **THEN** its `Learnings` show the `Amount` section labelled `memory:glossary#amount`, and not the `Margin` section

#### Scenario: A field shows its matching section
- **WHEN** that memory is listed by an inspect of `shop.orders.amount` with `compact=false`
- **THEN** its `Learnings` show the `Amount` section labelled `memory:glossary#amount`, and not the `Margin` section

#### Scenario: A tagged memory stays whole
- **WHEN** memory `glossary` is also tagged `shop.orders` and `orders` is inspected with `compact=false`
- **THEN** its `Learnings` show the whole memory
