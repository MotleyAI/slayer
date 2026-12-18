## Context

See proposal.md for why. `execute_slayer_sql` (`slayer/engine/slayer_sql.py`) already converts a statement through
`lang` and runs it as native queries, `DESCRIBE` included (`conversion.rows`). MCP's `query` tool reads a string as
a saved dataset's name, and its `conformance` takes the native values. REST answers a `SlayerError` as
`400 {"detail": str}`; the client rebuilds only `OssieQueryError`. `Conformance` (`slayer`, `ossie-l3`) and
`SqlConformance` (`slayer`, `ossie-l2`) are separate enums in `slayer/core/enums.py`.

Principles that apply (`architecture/system.arc42.md` §3): 5 async-first (client sync twins via `run_sync`); 6
pydantic only; 8 one reader of Mode B — no surface reads, tokenises or composes statement text, so the MCP row cap is
an engine argument judged on the conversion; 9 one writer of result values — REST bodies and error attributes are
written by the shared codec; 13 one SQL front end — every new door calls `engine.execute_slayer_sql`, nothing else
converts; 14 carriers hold. No new import arrows: surfaces already import engine and core. The new specs attach as
cross-cutting: `lang/surfaces` under `lang` (whose `touches` gains `python.surfaces` in `architecture/index.yaml`),
`results/errors` under `results` (already touching `python.core` and `python.surfaces`).

## Goals / Non-Goals

**Goals:** one engine entry point behind every SQL door; one reader and one writer of the typed parameter form; one
encoder and one decoder of REST's error body; one canonical conformance value per layer, the layer following from the
input form.

**Non-Goals:**
- A describe call on any surface (`describe_slayer_sql` stays a wire-protocol need; `DESCRIBE <relation>` runs as a
  statement).
- SQL through GraphQL.
- `data_source` on REST `/query` and on CLI native queries.
- A typed wire channel for deprecations on Flight SQL (the server log only).
- Moving `refine` into the query object.
- Renaming the `queries/ossie-l3-binding` spec path.

## Decisions

1. MCP form: a `sql` argument on `query`, exactly one of `query` and `sql`, over a separate tool — keeps the single
   query tool and its one-query guidance. (user)
2. MCP SQL guidance lives in the help topic `memory:help.sql`; the tool description states only that `sql` exists and
   points there. "When to prefer SQL" moves there from the issue's tool-description item. (user, approved
   simplification)
3. Conformance values `slayer | ossie`, the layer following from the input form. (user)
4. MCP keeps `parameters` (SQL only): under `ossie` they are the only way to parameterise, `{name}` being refused.
   (user)
5. The `slayer | ossie` vocabulary applies everywhere: engine, SQL wire session setting, every surface. (user,
   approved scope extension)
6. Old spellings are deprecated, not refused or silent aliases; crossed spellings (`ossie-l2` for a native query,
   `ossie-l3` for a statement) stay refused, naming `slayer` and `ossie`. (user)
7. REST gets a separate `POST /sql`, not a `sql` key in `/query`: REST and MCP have different rules. (user)
8. The endpoint is named `/sql`. (default)
9. No describe call on any surface. (user, approved simplification of the issue's `describe_slayer_sql` item)
10. Typed errors on both REST routes and the client: an additive body, one encoder and one decoder in
    `slayer.core.errors`. (default — user delegated, "keep it structurally clean")
11. Typed parameter form: REST strict (JSON scalar or `{"type", "value"}`), the client writes it, MCP accepts both.
    (user)
12. Surface rule: MCP adaptive and forgiving, REST clean and strict. (user)
13. MCP inapplicable arguments are ignored with an `ignored_argument` warning, uniformly — the existing `refine` and
    `result_binding` refusals included; both or neither of `query` / `sql` is still refused. (user)
14. MCP `data_source` applies to both forms. (default)
15. The CLI is strict. (user)
16. The Python client is strict. (default)
17. `data_source` SQL-only on REST and the CLI, as the issue scopes it. (default)
18. The MCP statement row cap is pushed down through an engine argument (`row_cap`): a response-side cap would cut a
    statement's own `LIMIT`, and MCP cannot read the statement. (default)
19. MCP and CLI errors stay `ClassName: …` text, already the typed form. (default)
20. Deprecation channels: a NOTICE on the Postgres wire, the server log on Flight SQL. (default)
21. One `Conformance` enum `{slayer, ossie}` replaces `Conformance` and `SqlConformance`; each entry point parses its
    own spellings (`execute` reads `ossie-l3`, `execute_slayer_sql` and the wire read `ossie-l2`, MCP reads both), so
    a crossed spelling can never pass. (default; codex)
22. The spec corpus and the docs are respelled to `ossie`. (default)
23. Spec homes: new `lang/surfaces` and `results/errors`, plus the `index.yaml` `lang.touches` edit. (default,
    approved by user)
24. MCP `data_source` is passed to `engine.execute` for a native query as well as to `execute_slayer_sql`. (codex)
25. REST error dispatch order: `OssieQueryError` (its code object) → `SchemaDriftError` (422 object) → database
    failures (502) → unknown key (422, current shape) → any other `SlayerError` (400 typed body, `QueryInputError`
    included) → a plain `ValueError` (400 string). (codex)
26. Error `attributes` are the error's public instance attributes, written by the shared codec; a value it cannot
    write goes as its text; cause and traceback are never sent; the client rebuilds message and attributes without
    re-running the constructor, `SlayerError` for an unknown class name. (codex)
27. One decoder in core reads the typed parameter form for MCP, REST and the CLI; one encoder writes it for the
    client. A malformed typed value is refused on MCP too: it is a bad value, not an inapplicable argument. (codex)
28. "The outermost query sets a row limit" is judged on the conversion's final query (the root stage or set
    operation), never on text: a subquery's or CTE's limit does not count, `OFFSET` alone sets none, `LIMIT $1`
    counts. (codex)
29. Rows answered without a database (`DESCRIBE`, constants) are cut response-side by `row_cap`; native conversions
    get the limit pushed down, a multi-stage conversion on its final stage. (codex)
30. MCP reads a crossed deprecated spelling as `ossie` too (its forgiving rule overrides the refusal on MCP only); one
    deprecation warning per call; the old spellings are accepted on every channel — URL parameter, CLI flag, client
    argument, Postgres options / `SET`, Flight header. (codex)
31. CLI `--variables` / `--variables-json` apply to both forms, as today. (codex)
32. CLI `--sql -` reads all of stdin as UTF-8; `@file` as today; an empty statement is the engine's
    `SlayerSqlSyntaxError`, with no special case. (codex)
33. MCP exactly-one edge cases are pinned: `query=null`, `sql=""`, both, neither; the selected-form-only error rule
    stays. (codex)
34. Usage reporting for a statement observes its converted native queries through `execute_slayer_sql`'s `observe`
    hook, then the executed response; dry runs are marked; the statement's text is never recorded. (codex)
35. `describe_slayer_sql` and `DESCRIBE` on inspect-like calls — rejected (codex): the user dropped the describe call
    (decision 9).
36. `/sql` always returning the generated SQL — rejected (codex): the issue asks for the response a native query
    gets, and `/query` returns it only on a dry run or explain.
37. The `index.yaml` cross-walk being incomplete — rejected (codex): `results` already touches `python.surfaces`
    and `python.core`, the client is a surface, and `lang` gains `python.surfaces`; `la-arch-check` verifies it.

## Risks / Trade-offs

- [Two scenario titles keep their old wording because OpenSpec pins a MODIFIED scenario's title — `mcp/query-tool` ›
  "Refine with a query object errors" (now a warning), `lang/entry-point` › "The native entry point does not take
  ossie-l2"] → the bodies state the new behaviour; the titles are reworded when those requirements are next reworked.
- [A delta cannot carry a spec's Purpose: `lang/conformance` and `queries/ossie-l3-binding` keep `ossie-l3` /
  `ossie-l2` there] → reworded by hand at archive (tasks).
- [Existing tests using the old spellings now see a deprecation warning; those pinning exact warnings fail] → renamed
  to `ossie` mechanically in pr-tests, with the user's approval of the list.
- [A forgiving MCP answers a call whose `refine` it ignored with rows the agent did not intend] → the
  `ignored_argument` warning names the argument and why.
- [The new error body leaks a field an error holds privately] → only public attributes are sent, never the cause or
  traceback.
- [`examples/comparisons/matrix.yaml` is also being changed on the DEV-2713 branch] → the Q19 edit is one cell; merge
  conflicts are resolved by keeping both.
