# memories/links Specification

## Purpose
A memory's text can link the entities it is about with markdown links, so that a note written as prose carries its entity links in place, checked when saved and read by every consumer of a memory's entities.

## Requirements

### Requirement: Which markdown links are entity links
In a memory's text, a markdown link SHALL be an inline link `[label](destination)` or a link reference definition `[ref]: destination`, recognised as CommonMark recognises them; text inside code spans and code blocks SHALL hold no link, and an image SHALL NOT be a link. A destination SHALL be an external link when it has a scheme followed by `//`, or the scheme `mailto:` or `tel:`; an in-text anchor when it starts with `#`; and an entity link otherwise.

#### Scenario: The kinds of destination
- **WHEN** a memory's text holds `[docs](https://example.com/x)`, `[mail](mailto:a@b.c)`, `[below](#margin)`, `[amount](orders.amount)`, `` `[not](a.b)` `` in a code span and `![chart](orders.png)`
- **THEN** only `orders.amount` is read as an entity link, `#margin` as an in-text anchor, and the rest as no entity link

### Requirement: Entity links are stored as canonical ids
When a memory is saved, on every surface, each entity link's destination SHALL be resolved as a `linked_entities` entry is, `help:` destinations and their anchors against the surface's help catalog, and SHALL be stored as its canonical id: `<ds>`, `<ds>.<dataset>`, `<ds>.<dataset>.<leaf>`, `memory:<id>` or `help:<topic>`, followed by the given `#<anchor>` when it has one. Only the destination SHALL change: the label, a link title, angle brackets around the destination and every other character of the text SHALL be stored as given. An anchor SHALL follow only a memory or help-topic destination and name one of its sections, and an in-text anchor a section of the memory being saved. A destination that does not resolve, resolves ambiguously or names an unknown anchor SHALL refuse the save, on every surface, with a typed error naming the link, and the candidates when it is ambiguous. `memory:help.<topic>` SHALL be stored as `help:<topic>` with the deprecation warning a `linked_entities` entry gets. The response SHALL list each destination it rewrote with its canonical id.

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
A memory's entities SHALL be its stored entity tags together with the destinations of the entity links in its text, each without its anchor. Every reader of a memory's entities SHALL read this set: listing memories by entity, the datasource filter of `search`, the entity-overlap ranking, a hit's `matched_entities`, a dataset's `Learnings`, the access view, the cascade of a deletion and the search graph's mentions. Reading a memory SHALL NOT resolve a reference. Removing a link from the text SHALL remove that entity unless a tag still names it. `linked_entities` MAY be omitted or empty when the text holds at least one entity link; a memory with neither SHALL be refused as today.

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

### Requirement: Stored text is never rewritten after its save
A deletion, a load or a read SHALL NOT change a memory's text. A link whose destination names no live entity SHALL NOT count among the memory's live entities and SHALL be shown as dangling; a `help:` link SHALL be live while the surface's help catalog holds its topic and, when it has an anchor, that section. A memory file edited by hand SHALL be read with its destinations as written: a destination that is not a canonical id SHALL be shown as dangling and not canonical, and SHALL be resolved, or refused, when the memory is next saved.

#### Scenario: A deleted entity leaves the text alone
- **WHEN** a memory links `shop.orders.note` and field `note` is then deleted
- **THEN** the memory's text is unchanged, `shop.orders.note` is not among its live entities, and `inspect` of the memory flags the link as dangling

#### Scenario: A hand-edited file
- **WHEN** a YAML store's memory file is edited by hand to link `orders.amount`, and the memory is inspected and then saved again unchanged
- **THEN** `inspect` flags `orders.amount` as not canonical without changing the file, and after the save the file links `shop.orders.amount`

### Requirement: Links follow the access view
For a caller restricted by an access policy, a memory's link destinations SHALL count toward its linked datasets exactly as its tags do, so a memory all of whose links and tags name datasets the caller cannot see SHALL be hidden. In a memory the caller can see, a link to an entity the caller cannot see SHALL be shown as stored and read as dangling. A save by that caller SHALL resolve each entity link as the caller sees the store, except that a destination already present in the stored memory's text and hidden from the caller SHALL be kept as stored; a new destination the caller cannot see SHALL refuse the save.

#### Scenario: Only hidden links hide the memory
- **WHEN** a memory's only entity is a link to `shop.payroll.salary` and the caller cannot see `payroll`
- **THEN** the memory is not listed, searched or inspectable for that caller

#### Scenario: A hidden link in a visible memory
- **WHEN** a memory links `shop.orders.amount` and `shop.payroll.salary`, and the caller can see `orders` but not `payroll`
- **THEN** the caller sees the memory's text as stored, its live entities are `shop.orders.amount` only, and `inspect` flags `shop.payroll.salary` as dangling

#### Scenario: Saving after reading keeps the hidden link
- **WHEN** that caller saves the memory again with one sentence of its text changed and both links kept
- **THEN** the save succeeds and the stored memory still links `shop.payroll.salary`

#### Scenario: A new hidden link is refused
- **WHEN** that caller saves a memory adding a link to `shop.payroll.bonus`
- **THEN** the save fails with a typed error naming the link

### Requirement: inspect shows what a memory links
`inspect` of a memory SHALL list its linked entities, tags and links alike, each with its kind and description, in markdown and in JSON, and SHALL flag each dangling or not-canonical destination.

#### Scenario: Linked entities are listed
- **WHEN** a memory tagged `shop.customers` linking `shop.orders.amount`, `help:time` and the deleted `shop.orders.note` is inspected in markdown and in JSON
- **THEN** each response lists the four, with kinds `dataset`, `field`, `help` and a dangling flag for `shop.orders.note`, and the descriptions of the three live ones

### Requirement: Learnings show the linking sections
In a dataset's `Learnings`, a memory with headings that matches the dataset only through links SHALL be shown by the sections whose links name the dataset or its fields, metrics or aggregations, each labelled with its `memory:<id>#<anchor>` reference. A memory that matches through a tag, or has no headings, SHALL be shown whole, as today.

#### Scenario: A glossary shows its matching section
- **WHEN** memory `glossary` has sections `Margin` and `Amount`, only `Amount` links `shop.orders.amount`, and `orders` is inspected
- **THEN** its `Learnings` show the `Amount` section labelled `memory:glossary#amount`, and not the `Margin` section

#### Scenario: A tagged memory stays whole
- **WHEN** memory `glossary` is also tagged `shop.orders` and `orders` is inspected
- **THEN** its `Learnings` show the whole memory
