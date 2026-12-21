# Docs CLAUDE.md

SLayer is simple: you describe your tables once as datasets, then you ask for data with a query, and SLayer writes
and runs the SQL. The docs must make it feel that simple. A reader should understand a page from its first
paragraph, and only read further for detail.

`docs/concepts/queries.md` and `docs/concepts/datasets.md` are the model pages. Match their shape and voice.

## Who calls SLayer

Most queries come from AI agents, through MCP. People set SLayer up: they connect databases, write datasets, and
check what the agent gets back. Write for that split.

- "You" is the person reading the page, who sets SLayer up and owns the agent.
- Name the agent when it is the one acting: "Your agent sends a query through the MCP `query` tool."
- List MCP first among the interfaces. REST, Python and the CLI come after.
- Say what the agent gets and how it finds its way: descriptions, `search`, `inspect` and memories are what an agent
  reads to choose the right dataset and field.

## Two kinds of reader

- People who run SLayer: they connect a database, write datasets and point an agent at it.
- People who build SLayer into a Python app: they pass their own client, policy, cache or storage.

A page that only works from Python goes in the "Build with Python" nav section, and opens with the
`!!! info "Build with Python"` note that says who it is for. Never file such a page under a section the first kind of
reader uses. Do not make an "Advanced" section: sort by reader, not by difficulty.

## Page shape

1. **What it is.** The first paragraph defines the concept in plain words, in two or three short sentences.
2. **Who uses it, where, and what they get.** The second paragraph says it outright: "Your agent sends a query through
   MCP and gets rows back." Every concept page answers this before anything else.
3. **One small example**, with its result when there is one. It goes in a box, as below.
4. **The parts.** A short list naming the pieces of the concept, one line each.
5. **Examples.** One per part or common task. A heading, at most two short sentences, the snippet.
6. **Reference.** Tables for the whole surface: every key, parameter, function or flag. One short sentence per cell.
7. **Worth knowing.** At most five bullets, only for behaviour that changes a result or would surprise a reader.

The first example sits in an `!!! example` box, straight after the opening paragraphs. The title says what the box
shows:

- `!!! example "What it looks like"` shows a thing: a dataset, a query with its result, a filter, a document.
- `!!! example "How it works"` shows steps in time order: a command, what it prints, what you can do next.

"How it works" means what the reader sees happen. It never explains how SLayer works inside. Only the first example
gets a box. Pages made of steps have none: Get started, the tutorials and the upgrade pages.

Keep the concept apart from recipes. A concept page says what a thing is and how it behaves. How to create it, import
it or generate it is a recipe: give it a short section near the end, or a link to the page that covers it. Never put a
recipe in the first paragraph.

## Home and Get started pages

These pages must make the product feel as simple as it is. `docs/index.md` and `docs/getting-started/index.md` are
the model pages.

- One sentence carries the product: you describe your tables once, your agent asks for numbers, SLayer writes the SQL.
- Show the smallest thing that works: a dataset, a query, the rows. Add power one line at a time, in two or three steps.
- One path and no choices: MCP with the demo first, your own database second. Other interfaces are links at the end.
- Every step is one command and what the reader should see. No flags explained, no alternatives. Link to the reference.
- Up to "One more line", use only these terms: dataset, query, metric, dimension. Everything else gets one line
  under "When you need more".
- The home page's section "How SLayer is different" is the README's pitch, told by these rules. When the pitch
  changes in `README.md`, change it here too, and the other way round.
- The quickstart includes one edit to a dataset, so the reader sees that they define terms and the agent uses them.
- Use the same demo query on every intro page.
- No internals, no class names, no feature lists, no arguments against a named tool.

## Tutorials

A tutorial earns a page only when it does one of two things:

- it reaches a goal that takes several concepts, such as "find the stores whose revenue fell"
- it uses data other than the demo, or another tool, such as a dbt project or a CSV file

A walk through one concept's features is not a tutorial. It repeats that concept page's examples, and the two copies
drift apart. Put the example on the concept page.

Name a tutorial by what the reader does: "Query a CSV file with DuckDB", not "DuckDB".

A tutorial has one or two sentences on what the reader will do and have at the end. Then numbered steps, each with at
most two short sentences, the snippet and what the reader should see. Then where to go next.

## Notebooks

Notebooks are not in the nav, because the site cannot render them. Link each one from the page it belongs to, by its
GitHub URL: `https://github.com/MotleyAI/slayer/blob/main/docs/examples/...`. A relative link would make the reader
download the file. `tests/test_docs_guards.py` checks that every notebook is linked, or listed there as not ready.


`docs/upgrading/stored-format.md` is the model page. The reader has an older SLayer and wants to know what to do.

1. **Who must read it.** Name the releases it applies to, and say when a reader can skip the page.
2. **What to do.** Numbered steps, each one command. Say what happens if they wait, and whether a rerun is safe.
3. **What changes.** A before-and-after table of what they will see in their files, commands and results.
4. **What you can rely on**, when the release makes a promise.
5. **What you may notice** and **What you may need to change.** One short entry per change, with the fix.
6. **Rolling back.**

Leave out how the upgrade works inside: format version numbers, write order, how conflicts are detected.

## The reader's point of view

Every sentence answers one question: what does this mean for the reader and their use case? Say what they can rely
on, what they must do, or what they will see. How we build, test or implement it is our business, not theirs.

| Instead of | Write |
|------------|-------|
| Tier 1: tested against a live database in CI. A regression there fails the build. | Tier 1: fully supported. We test SLayer on a real instance of each of these databases. |
| The embeddings are hash-skipped on restart. | A restart costs nothing when no dataset changed. |
| The planner interns each metric into a slot. | (Delete. The reader gets nothing from it.) |

- Lead with the effect on the reader. Add how we achieve it only when it builds trust, in one short clause.
- Never mention our CI, builds, test suites, regressions, code structure or class internals.
- A mechanism earns a place only when the reader must act on it or will see its effect: a limit, a cost, a wait, a
  different result.
- If a true sentence has no consequence for the reader, delete it.
- Use the reader's words, not ours. Write "works on every database", not "dialect-portable".

## Density

Dense prose is the enemy. Prefer a list, a table or an example to a paragraph.

- A paragraph has at most three sentences. Most sentences have under 20 words.
- One idea per sentence. No semicolons, no parenthetical asides, no stacked qualifiers.
- Introduce at most one new term per paragraph, and define it where it first appears.
- A section says enough to understand why the feature exists and roughly how it works. Stop there. Edge cases belong
  in `openspec/specs/`, not here.
- Show, don't explain: an example with its result beats a rule.

## Words

Plain verbs and concrete nouns. Write "has", "lists", "returns", "reads", "joins". Avoid "declares", "determines",
"resolves", "supplies", "attaches", "is quantified over".

| Instead of | Write |
|------------|-------|
| It declares the fields that queries read. | It lists the columns you can query. |
| The population determines the rows the result is quantified over. | The population is the dataset you count. |
| A reference names its dataset first. | Every name starts with its dataset: `orders.status`. |
| Ingestion creates datasets from a datasource's tables. | (Not in an overview. A recipe, later on the page.) |

Address the reader as "you". Use the same word for the same thing on every page.

## What to leave out

- How the engine handles edge cases. Keep a rule only if a reader would get a different result than they expect.
- Errors: class names, messages and the conditions that raise them. The error text is the documentation.
- Implementation: generated SQL shapes, internal stages, planner terms.
- History: renames and deprecated spellings belong in `docs/upgrading/`.
- Before deleting a behaviour rule, check that `openspec/specs/` or a test still states it. List any that neither
  does, rather than dropping it silently.

## Formats

- Queries are JSON, datasets are YAML, commands are CLI. No Python outside the Python pages; link to them instead.
- Use JSON for query objects, never Python constructors: `{"field": "stores.name"}`, not `QueryDimension(...)`.

## Examples

- Every example must run on the bundled demo (`slayer datasources create demo --ingest`). Run it before committing.
  Use relative dates (`"last 6 months"`), because the demo's dates move with the day it is generated.
- A snippet that cannot run on the demo gets `!!! note "Illustrative schema"` above it.
- `tests/test_doc_examples.py` runs every query in README, `docs/index.md`, `getting-started/`, `examples/` and
  `reference/` on the demo. Put `<!-- doc-check: not-a-query -->` before a block that mentions `population` without
  being a query.
- `tests/test_doc_examples_without_population.py` runs every JSON query that has no `population` key, on every page
  except `upgrading/`. A query that reads something the page creates first, such as a dataset the reader saves in the
  step before, gets `<!-- doc-check: needs-setup -->` on the line above its block. The test fails if a marked query
  runs on the plain demo, so do not mark one that needs no setup.
- A result that depends on the day the demo was built gets this sentence: "Your months and numbers depend on the day
  you built the demo." Do not write the date you ran it.

## Links and anchors

- Other pages and tests link to headings. Before removing or renaming a heading, search for links to its anchor.
  Keep the anchor, as a heading or as a hidden `<a id="..."></a>`, or update every link to it.
- `tests/test_docs_guards.py` checks the nav, links, anchors, redirects and that every example parses. Run it after
  any docs change.

## Generated pages

`scripts/gen_cli_reference.py` writes the CLI reference from the argparse parser. Change the help text in
`slayer/cli.py` and regenerate; do not edit the generated page by hand.
