# search/sections Specification

## Purpose
Long memories and help topics are searched by section, so that search returns the part of a text that answers a question, with a reference to that part.

## Requirements

### Requirement: Texts are split into sections at their headings
A memory's text and a help topic's body SHALL be split into sections at their ATX and setext headings; a heading inside a code block SHALL NOT split. A section's anchor SHALL be its heading's slug: the heading text lower-cased, with every character other than a letter, a digit, `-`, `_` and a space removed, and each space replaced by `-`; a slug already taken in the same text SHALL take the suffix `-1`, then `-2`, and so on. Text before the first heading SHALL be a section without an anchor, whose reference is the bare id. A text without headings SHALL be one section, searched as it is today.

#### Scenario: Anchors from headings
- **WHEN** a memory's text has a preamble and the headings `## Gross Margin (%)`, `### Notes` and `## Notes`
- **THEN** its sections are the preamble, `gross-margin-`, `notes` and `notes-1`

#### Scenario: A heading in a code block
- **WHEN** a memory's text holds `# not a heading` inside a fenced code block and no other heading
- **THEN** the memory is one section

### Requirement: Each section is indexed on its own
The full-text channel and the embedding channel SHALL score each section as its own document: its heading trail, then its text up to the next heading of any level, and its memory's or help topic's description. Each channel SHALL rank a memory or help topic by its best-scoring section, ties going to the section that comes first in the text, and SHALL give fusion one entry per memory or help topic. The ranking rules of `search/ranking` and the `kinds` filter SHALL hold unchanged, under both fusion methods.

#### Scenario: The matching section wins
- **WHEN** memory `glossary` has sections `Margin` (about costs) and `Escalation` (about the billing queue), and `billing queue` is searched
- **THEN** `glossary` is returned once, carrying its `escalation` section

#### Scenario: A long memory does not flood the results
- **WHEN** a memory with ten sections that each mention `revenue` and three fields describing revenue are searched for `revenue` with `max_results=4`
- **THEN** the memory is returned at most once

#### Scenario: A smaller cap is a prefix, with sections
- **WHEN** the same search over sectioned memories runs with `max_results` 3 and 10, under `unified` and under `per_kind`
- **THEN** under each method the three hits are the first three of the ten, and repeated runs return the same order

### Requirement: A hit carries its section
A memory or help hit SHALL carry `section`, the reference `<id>#<anchor>` of its best section, or null when that section has no anchor, and `heading_trail`, the headings above and including it. With `compact=false` its `text` SHALL be that section's text; with `compact=true` it SHALL carry its description and heading trail. Its `id` and `kind` SHALL be as before.

#### Scenario: A full section hit
- **WHEN** the `billing queue` search runs with `compact=false`
- **THEN** the `glossary` hit has `id` `glossary`, `section` `memory:glossary#escalation`, `heading_trail` `["Glossary", "Escalation"]`, and `text` the `Escalation` section's text

### Requirement: A section is read by its anchor
`inspect` of `memory:<id>#<anchor>` or `help:<topic>#<anchor>` SHALL return that section with the sections nested under its heading, in markdown and in JSON; an unknown anchor SHALL fail with an error listing the text's anchors.

#### Scenario: Reading a section
- **WHEN** `inspect(reference="memory:glossary#escalation")` is called
- **THEN** the response holds the `Escalation` section and its sub-sections, and no other section

#### Scenario: An unknown anchor
- **WHEN** `inspect(reference="memory:glossary#nowhere")` is called
- **THEN** it fails with an error listing `margin` and `escalation`

### Requirement: Section embeddings follow their text
A memory's stored embeddings SHALL be one per section, refreshed when the memory is saved: a section whose text is unchanged SHALL NOT be embedded again, and the embedding of a section the new text no longer has SHALL be deleted. Forgetting memory `<id>` SHALL delete the embeddings of `memory:<id>` and its sections only, and no embedding of another memory, whatever the ids.

#### Scenario: One edited section is embedded again
- **WHEN** a memory with three sections is saved again with one section's text changed, with an embedding model configured
- **THEN** exactly that section is embedded

#### Scenario: A renamed heading leaves no stale embedding
- **WHEN** a memory's heading `Escalation` is renamed `Escalations` and another heading is removed, and the memory is saved again
- **THEN** the store holds no embedding for `memory:glossary#escalation` or for the removed section, and holds one for `memory:glossary#escalations`

#### Scenario: Forgetting a memory spares its dotted neighbour
- **WHEN** memories `notes` and `notes.q1` both have embeddings and `notes` is forgotten
- **THEN** the embeddings of `notes.q1` remain
