## Context

See proposal.md — Why. The typing query is built in `_planned` (`slayer/graphql/members.py`); aggregation parameters already get stand-ins (`_stand_ins`), query variables none. The engine binds each dataset it reads under that dataset's own defaults plus the query's `variables` layer, never another dataset's defaults (`bind_dataset`, `slayer/engine/plan.py`). Typing reads no database. `TypeCache` keys each dataset's types on the digest of its connected component (`_component_digests`).

Structural cause: the typing query stands in for every input a request supplies except query variables. The fix makes it stand in for all of them, from a superset computed from the datasets the cache key already covers, so no second reading of "which variables the engine needs" has to agree with the engine by hand.

Principles (`architecture/system.arc42.md` §3): §3.4 (SQL as AST — stand-ins enter through the engine's variable binding, never string substitution), §3.5 (async-first), §3.6 (Pydantic only), §3.8 (one reader of Mode B — variable names come from the existing `extract_variable_refs` / `variable_names`). `slayer.graphql` sits in the `surfaces` bucket, which has no arc42 file; no harness edit. The spec delta attaches to the existing `graphql/schema` capability.

Probed on this branch (offline): with stand-ins, both issue cases and the connected-dataset case type with no warning on all nine Tier-1 dialects; a query-backed dataset whose stage reads a variable with no default is refused at save (`POST /datasets` 400); `POST /query` and GraphQL refuse a missing SQL or filter variable.

## Goals / Non-Goals

**Goals:**
- Every saved metric and function field whose typing query needs a variable with no default gets its returned type.

**Non-Goals:**
- Query-backed datasets' stage variables: one with no default cannot be saved.
- A variable placed where `0` is not valid SQL (e.g. a table name): it keeps today's `Value` and warning.

## Decisions

1. Stand-ins cover the typed dataset's whole connected component, not the typed dataset alone. Options: root only (the reporter's proposal) or the component. Root only leaves `regions = count_distinct(customers.region)` typed `Value` when `customers`' filter reads `{region}` (probed). The component is the unit the cache key covers. (default)
2. A stand-in is the typed dataset's default when it has one, else `0`. Overriding the typed dataset's own default with `0` would type its members at a value no request that relies on the default uses; a text stand-in fails in a number slot; `0` plans in number, quoted and `IN (…)` slots on all nine Tier-1 dialects (probed). (default)
3. A member whose returned type depends on a variable's value gets the type planned with its stand-in. (user — the issue)
4. Names used only inside `{? ?}` blocks get no stand-in: only the bare names of `extract_variable_refs` count. Without a value a block collapses, as in a request; a stand-in would type different SQL. (default; test (codex))
5. `__slayer_` names get no stand-in: they skip their dataset and no request can carry them; a test covers a connected dataset that uses one. (default; test (codex))
6. Query-backed stage variables are out of the set: a stage variable with no default is refused at save (probed). (default)
7. `variables` is sent only when there are stand-ins, so every other typing query stays as today. (default)
8. `docs/reference/graphql.md` lines saying that `POST /query` compares a missing SQL or filter variable as text are corrected: it refuses it (probed on REST and GraphQL), and the file is touched by this change. (default)
9. A variable where `0` is not valid SQL keeps `Value` and the warning, the existing fallback. (default)
10. A connected dataset's own default gets no stand-in; a scenario pins it. Codex cited `graphql/requests` lines that are about nesting depth; the rule it meant is the docs' "a saved metric read through a relationship takes your value, else its own dataset's default", which the plan already follows. When another connected dataset needs the name undefaulted, the stand-in overrides the connected dataset's default, as a request that passes the value does; decision 3 covers types. (codex)
11. Rejected (codex): a `TypeCache` regression for a connected dataset's change. The stand-ins are a function of the component, which the key already covers; existing tests pin the re-plan (`tests/gql/test_member_types.py`, `tests/gql/test_rebuilds.py`), and no such test can fail on a stand-in bug, since the connected case types `Long` with or without the filter.
12. Rejected (codex): a test that a variable where `0` is invalid stays `Value`. Which placements fail to plan is the planner's, and the `Value` fallback is existing, tested behaviour; such a test would pin a guess.

## Risks / Trade-offs

- [A stand-in overrides a connected dataset's default when another connected dataset needs the name undefaulted] → types are value-independent in practice; decision 3 accepts the stand-in's type.
- [Sending `variables` runs the substitution pass on every dataset the typing query reads] → sent only when non-empty; typing is off the event loop and cached.
