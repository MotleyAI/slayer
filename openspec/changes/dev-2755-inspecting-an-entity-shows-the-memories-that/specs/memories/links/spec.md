## MODIFIED Requirements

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
