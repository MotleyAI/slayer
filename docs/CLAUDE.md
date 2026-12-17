# Docs CLAUDE.md

## Style Rules

- Use JSON/dict syntax for all query objects in docs and examples — not Python class constructors. 
Write `{"field": "stores.name"}` not `QueryDimension(field="stores.name")`, `{"metric": "count(stores.*)", "alias": "n"}` not `QueryMetric(metric="count(stores.*)", alias="n")`. 
This keeps examples portable across Python, REST API, and MCP interfaces.
- `tests/test_doc_examples.py` runs every query in README, `docs/index.md`, `getting-started/`, `examples/` and `reference/` on the demo: put `!!! note "Illustrative schema"` before a query on a hypothetical schema, and `<!-- doc-check: not-a-query -->` before a block that mentions `population` without being a query.

## Page shape

`docs/concepts/queries.md` is the model. A concept or configuration page has four parts, in this order:

1. **Overview.** At most 150 words: what the thing is, when you use it, and one minimal example.
2. **Examples.** The most common case first. Each is a snippet plus at most two sentences.
3. **Reference.** Tables for the whole surface: every key, parameter, function or flag, with its type or default and
   one line on what it does. The surface must be complete; the behaviour need not be.
4. **Worth knowing.** At most five bullets, only for behaviour that changes a result or would surprise a reader.

Aim for under 2,000 words a page. Reference tables may push a page past that; prose may not.

## What to leave out

- How the engine handles edge cases. Behaviour is specified in `openspec/specs/`; the docs describe concepts and
  basic behaviour. Keep a rule only if a reader would get a different result than they expect without it.
- Errors: class names, messages and the conditions that raise them. The error text is the documentation.
- How it is implemented: generated SQL shapes, internal stages, planner terms.
- History: renames, deprecated spellings and "moved" notes belong in `docs/upgrading/`.
- Before deleting a behaviour rule, check that `openspec/specs/` or a test still states it. List any that neither
  does, rather than dropping it silently.

## Language

- Technical terms, simple sentences. One idea per sentence. Use the same word for the same thing throughout.
- Say what something does before how to configure it.
- No Python outside the Python pages. Datasets are YAML, queries are JSON, commands are CLI. Elsewhere, link to the
  Python page instead of showing code.

## Examples

- Every example must run on the bundled demo (`slayer datasources create demo --ingest`). Run it before committing.
  Use relative dates (`"last 6 months"`), because the demo's dates move with the day it is generated.
- A snippet that cannot run on the demo gets `!!! note "Illustrative schema"` above it.

## Links and anchors

- Other pages and tests link to headings. Before removing or renaming a heading, search for links to its anchor.
  Keep the anchor, as a heading or as a hidden `<a id="..."></a>`, or update every link to it.
- `tests/test_docs_guards.py` checks the nav, links, anchors, redirects and that every example parses. Run it after
  any docs change.

## Generated pages

`scripts/gen_cli_reference.py` writes the CLI reference from the argparse parser. Change the help text in
`slayer/cli.py` and regenerate; do not edit the generated page by hand.
