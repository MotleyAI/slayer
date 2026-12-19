## Why

Ossie reserves no name prefix, so a dataset, field, metric or relationship named `__slayer_x` is valid Ossie, yet SLayer refuses it on authoring and loads it inert with a warning. After DEV-2696 this is the one class of Ossie names that does not work. The prefix is reserved only because SLayer puts its own names into namespaces it shares with user names and tells them apart by spelling.

## What Changes

- A name starting with `__slayer_` is a name like any other: it loads live with no warning, is accepted on every authoring surface (storage saves, the edit tools, REST, MCP, CLI, SLayer SQL, ingestion, the Cube, dbt and Ossie importers), and is read in every reference position, bare or double-quoted. This covers dataset, field, metric, relationship, relationship-key, query (stage) and alias names.
- A dataset query variable starting with `__slayer_` saves. GraphQL treats it as any other variable starting with `__`; the `reserved name` skip for such a dataset goes.
- Every name SLayer generates for its own use is distinct, by construction, from every declared name it shares a namespace with, and no declared name is ever read as an internal one by its spelling. A model that declares a name spelled like an internal one queries correctly.
- Models that declare no such name see no change: internal names keep today's spellings, so emitted SQL, result keys, messages and golden baselines are unchanged.
- Architecture: system principle 16 ("Internal names are minted, never reserved") is added with a law test, and the reserved-prefix clause leaves semantics Axiom 1.
- Docs no longer list the prefix as reserved.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/stored-format`: "Names are stored as written" loses the inert load and the authoring refusal for the prefix.
- `models/save-validation`: "Dataset query variables do not use the reserved prefix" is removed.
- `queries/expression-grammar`: "Identifiers and quoted identifiers" accepts a `__slayer_` identifier.
- `queries/identifier-case`: "Any non-empty string is a name" loses its one exception; a new requirement states that a name SLayer generates never meets a declared name.
- `graphql/schema`: the `reserved name` skip for a dataset with a `__slayer_` variable goes, and such a variable gets a typing stand-in like any other.
- `graphql/requests`: the translator's variables differ from every dataset and client variable.

## Impact

- Code: `slayer/core` (names, keys, models, syntax, relationship walker, query, a new minting module), `slayer/engine` (stage ordering, plan, definitions, joined, binding, field dependency, compile stages, query engine), `slayer/sql` (naming, generator, scope check, untrusted projection, templates, Mode A variables, dialects), `slayer/storage` (semantic models, Ossie render, legacy grammar, array-agg documents), `slayer/lang`, `slayer/graphql`, `slayer/cube`, ingestion.
- Architecture harnesses: `architecture/system.arc42.md` (principle 16), `architecture/semantics.arc42.md` (Axiom 1).
- Docs: `docs/concepts/datasets.md`, `docs/concepts/references.md`, `docs/concepts/semantic-models.md`, `docs/reference/cli.md`, `docs/reference/graphql.md`, `docs/upgrading/stored-format.md`.
- No stored-format migration: no internal name is ever stored.
