## Context

The first iteration (flavours and toolsets) gave the MCP server a `sql` flavour by narrowing what one shared
surface lists: `query` is one function whose listed schema hides `query` and `refine`, and the help topics are one
set of files whose fenced examples switch per flavour. Measured on `--flavor sql --toolset query`: the `query` tool
is 745 characters of description and 3,226 of schema, 2,400 of them the `sql` argument's syntax notes and function
names; the six other tools are about 8,500; the seven shared topics explain the query object in prose.

`AGG` over an aggregate expression, and the warning on an aggregate outside it under a written join, came with the
joined-relations change (`lang/measures`). Over scott's `emp e JOIN pet p` (7 joined rows, 5 owners):
`SUM(e.sal)` is 17,625 with a `repeated_rows` warning naming `AGG(SUM(e.sal))`; `AGG(SUM(e.sal))` and
`AGG(e.sum_sal)` are 11,675; under `LEFT JOIN` 29,025 against a plain 34,975; with one table in `FROM` it equals
the plain aggregate. From `pet` with no join written, `SUM(emp.sal)` is 29,025: every employee, not only owners.

Principles that apply: system §3.8 (one reader of Mode B: the function coverage test reads names from the engine's
sets and the topic through `core.syntax`, never its own tokenizer), §3.13 (one SQL front end: the SQL `query`
function runs a statement through the same door), §3.17 (errors speak the query's language: the leakage scenario).
No arc42 or model edit: `slayer.help` and `slayer.mcp` keep their nodes and their imports.

## Goals / Non-Goals

**Goals:**
- A SQL-flavour server whose `query` function, listed arguments, texts and help set are its own.
- The smallest SQL surface that gives correct numbers from plain SQL; everything else in one reference.
- The JSON flavour byte-identical: its listed surface, and the bodies and order of its nine topics.

**Non-Goals:**
- Reducing the 21 tools outside the `query` toolset, or any text of the JSON flavour. (user)
- A separate full function-list topic; a SQL-side name for `recommend_population`. (user)
- An audit of statement refusals: the leakage scenario covers them, and anything it catches is fixed here. (default)
- Running SQL mode in slayer-evals: that repo starts plain `slayer mcp` and has to pass the flavour and toolset.

## Decisions

1. **The SQL `query` is its own function; `query`, `refine` and `result_binding` are refused there.** Weighed:
   keep accepting both and reword the errors. Taken because a SQL-flavour agent is never shown a query object, an
   eval run must not be answerable in the other language, and no error path then needs scrubbing by hand. (user)
2. **`conformance` stays accepted and unlisted on the SQL server.** It is a statement-level switch for
   Ossie-compliance clients, not for answering questions. (default)
3. **Two native help sets in separate directories**, `content/json/` and `content/sql/`. Weighed: flavour-tagged
   prose in shared files, which keeps the SQL text bound to the JSON topics' structure. The paired-example
   mechanism goes with it; the JSON files hold their JSON examples outright. (user)
4. **The SQL set is one statement reference plus `datasets`.** Weighed: several small topics read on demand, which
   needs a topic index on the surface and makes "did it open the right topic" an eval variable. `datasets` stays
   so `--toolset all` is coherent. (user)
5. **Functions outside standard SQL are documented, with signatures, in the reference; the standard ones are
   reachable only through the unknown-function error.** Weighed: every name on the surface; a separate full-list
   topic. A set of standard-SQL names is kept beside the engine's function sets, and a test requires every engine
   function to be in it or named in the topic. Names outside ISO SQL but common across dialects (`ifnull`, `log2`,
   `lpad`) count as non-standard and are named without explanation. (user)
6. **The function section is written by hand and guarded by tests**, not generated: the engine holds names and
   argument counts, not argument names. Every function that takes a keyword argument or a non-obvious positional
   one gets an example call, which the example-runs scenario executes. (user; raised by codex)
7. **Paths lead, `AGG` covers written joins.** Weighed: joins first with "always `AGG`". (user, approved wording):

   > Reach a related dataset's field by its path, with no join: `customers.regions.name` in a statement
   > `FROM orders`. An aggregate over a path counts each row of its own dataset once.
   >
   > When you write a `JOIN`, put every aggregate inside `AGG`: `AGG(SUM(o.amount))`,
   > `AGG(SUM(o.amount) / COUNT(c.id))`. Inside `AGG`, each row of the tables the aggregate reads counts once,
   > however often the join repeats it; the join only decides which rows are read. Outside `AGG` an aggregate counts
   > the joined rows, as in SQL, and the reply warns when the join may have repeated them.
   >
   > A saved metric is read as `AGG(orders.revenue)`, or by its bare name.

8. **Stripping covers the seven `query`-toolset tools and the instructions, in the SQL flavour only.** Weighed:
   `query` alone; all 28 tools, whose cuts the evals could not validate. (user)
9. **`recommend_population` stays listed and speaks of `FROM`.** Weighed: unlisting it; a SQL-side name. Its JSON
   result keeps its keys: `format` is unlisted there and the keys are a data contract. (user; the JSON keys default)
10. **The surface carries the pointer plus the three rules whose absence gives a wrong answer without an error.**
    Weighed: a pointer only; an instruction to read the reference first. (user, approved wording):

    Instructions:
    > SLayer answers questions over datasets that know their relationships and metrics. search(question='…') finds
    > datasets and saved notes; inspect a dataset for its fields; then answer with one query(sql=…) statement.

    plus the existing connect line and read-only line when they apply.

    `query` description:
    > Run one SLayer SQL statement: a SELECT over the datasets as tables.
    > - Read a related dataset's field by its path, with no join: customers.regions.name in a statement FROM orders.
    > - If you write a JOIN, put every aggregate inside AGG: AGG(SUM(o.amount)).
    > - Answer one question with one statement. Without a LIMIT it returns 20 rows.
    >
    > query(sql="SELECT customers.regions.name AS region, SUM(orders.amount) AS amount FROM orders GROUP BY 1 ORDER BY 2 DESC LIMIT 3")
    >
    > Saved metrics, period comparisons, running totals and the non-standard functions:
    > inspect(reference='help:sql_queries', entity_type='help').

    The `sql` argument carries no description.
11. **Listed arguments per tool** as in `mcp/flavours` "The SQL flavour lists a reduced set of arguments"; each
    companion description is one or two sentences; a listed argument is described only where its name and type do
    not say it. (user)
12. **A topic id only the JSON set holds reads as `sql_queries` on a SQL catalog.** Weighed: an unknown-topic
    error, which would break links in memories a JSON-flavour server stored in a shared store. On save through a
    SQL surface the link is stored as `help:sql_queries`, anchor dropped, with a non-deprecation warning; stored
    memories are not rewritten; a host override keyed by such an id is refused. (default; detail raised by codex)
13. **The leakage rule names only terms the query object alone has**, and covers the seven tools, the
    instructions and `help:sql_queries`; `metrics` and `filters` are dataset vocabulary and stay. (codex)
14. **`sql` is required in the SQL schema**; a call without it fails naming `sql` alone. (codex)
15. **Each of the seven tools gets a per-flavour listed set**, the accepted set recorded before narrowing, as
    `query` does today. (codex)
16. **Seeded help rows of either built-in set are hidden whatever the server's flavour**, so an old store's
    `help.time` row does not surface as a memory on a SQL server. (codex)
17. **`docs/reference/mcp.md` gains a section for the SQL flavour's seven tools**, written by hand like the rest of
    the page: the arguments each lists and the help set. `scripts/gen_mcp_reference.py` feeds no page and is deleted;
    its `TOOL_GROUPS` table moves to `scripts/mcp_surface_report.py`, its one user. (codex; deletion: user)
18. **Regression tests for the other surfaces and for usage reporting**: REST, CLI and Python client output
    unchanged; the SQL `query` keeps the usage operation name, dry-run accounting, warnings and error classes.
    (codex)
19. **Codex: the function list is removed from the field the spec names.** rejected (codex): the requirement is
    changed on purpose by decision 5.
20. **Eval tasks this surface relies on are tracked below.** (user)

## Eval tasks to add (slayer-evals)

1. A one-to-many written join where a plain aggregate is wrong and `AGG(…)` is right.
2. The same question answerable by a path.
3. A self-join or range join, which no path expresses, with `AGG` of a ratio.
4. A saved metric read under a written join.
5. A question needing a documented non-standard function.
6. A function that does not exist: recovery from the unknown-function error.
7. An aggregate of a related dataset where some of its rows have no match in the `FROM` dataset.
8. Period-over-period with a `WHERE` on the date (look-back).
9. A question needing an argument the SQL flavour no longer lists (more than 20 rows; a second datasource).

## Risks / Trade-offs

- [A SQL-fluent agent writes joins and bare aggregates and never opens the reference] → the two rules are on the
  `query` description and the reply warns naming `AGG`; eval tasks 1 and 2 measure it.
- [A capability the reference dropped is missed] → intended: it shows as a visible eval failure and is added back.
- [The SQL and JSON sets state shared semantics twice and drift] → every SQL-set example runs in the suite; the SQL
  set is small.
- [A host composed a SQL catalog overriding a shared topic] → refused with the catalog's topic ids; documented in
  the upgrading page.
