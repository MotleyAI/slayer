# help/links-and-sections Specification

## Purpose
Help topics link each other with the same inline links as memories, checked when a catalog is composed, and are read and searched by section like memories.

## Requirements

### Requirement: Help topics link each other
A help topic's body SHALL link other topics with markdown entity links whose destination is `help:<topic>`, optionally followed by `#<anchor>`. A catalog SHALL be refused when composed, with an error naming the topic and the link, when a topic links a topic the catalog does not hold, names an anchor its target does not have, or links any destination other than a help topic, an in-text anchor of its own or an external link. The built-in topics SHALL write their cross-references as such links.

#### Scenario: The built-in catalog composes
- **WHEN** the built-in catalog is composed
- **THEN** it composes without error, and `help:intro` links `help:aggregations` with a markdown link

#### Scenario: A broken link refuses the catalog
- **WHEN** a catalog is composed with a host topic linking `help:nope`, another linking `help:time#nowhere`, and another linking `shop.orders`
- **THEN** each composition fails with an error naming the topic and the link

### Requirement: inspect shows what a help topic links
`inspect` of a help topic SHALL list the topics it links, each with its description, in markdown and in JSON, after its body.

#### Scenario: The intro's links
- **WHEN** `help:intro` is inspected
- **THEN** the response lists `help:aggregations` with its description among the linked topics

### Requirement: Help links stay out of the search graph
The search graph SHALL hold no help topic and no mention of one; a `cypher_filter` SHALL select no help hit, as `search/kinds` requires.

#### Scenario: A memory linking help under a Cypher filter
- **WHEN** a memory links `help:time` and a search carries a Cypher filter matching the memory's mentions
- **THEN** the graph holds no `help:time` node and no hit has the kind `help`
