## MODIFIED Requirements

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
