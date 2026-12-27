## Context

See proposal.md › Why. Two structural causes sit under the four symptoms:

- **Two code paths decide what a call is.** Mode B reads any unknown `f(…)` as an aggregation candidate
  (`aggregations/functional-form`). SLayer SQL lowering (`slayer/lang`) classifies a select item as an aggregate from
  that node shape and runs its clause checks (`GROUP BY` ordinal, grouping key, aggregate in `WHERE`) before the engine,
  the one place that knows the callable vocabulary, checks the name.
- **Three hand-rolled, case-sensitive guesses** (`engine/binding.py` `_name_suggestion` and `_unknown_function_error`,
  `core/syntax.py` `_not_a_metric`), none of them reachable from `lang`, which imports only `core`.

Constraints: system §3.8 (Mode B is read only by `core.syntax`), §3.13 (every SQL door converts through `lang`), §3.17
(errors speak the query's language); core §3.5 (typed errors, one format); engine §3.2 (parsing is pure syntax);
`models/model-access` (invisible models absent from suggestions); `models/extended-metadata` (hidden members left out
of listings, queryable by name). The import law allows `lang → core`, `engine → lang`, `engine → core`; no arrow is
added and no harness changes.

## Goals / Non-Goals

**Goals:**
- One guess helper for every "did you mean".
- One callable vocabulary, consulted by SLayer SQL before it classifies a call.
- Candidates drawn only from what the caller's resolver holds.

**Non-Goals:**
- Other SQL refusals (`UNNEST` errors, ambiguity errors, ordinal-range errors).
- GraphQL, whose suggestions are graphql-core's and stay hidden.

## Decisions

1. **Hidden names in errors** — options: A never guessed nor listed; B guessed and listed as today; C listed nowhere,
   guessable. Taken **C**: `hidden` means unlisted, not unknown (`models/extended-metadata`; `inspect` resolves a hidden
   dataset or member by name). (user)
2. **"Allowed to see"** = access-tag visibility (`models/model-access`), satisfied by drawing every candidate from the
   resolver over the access-filtered store, plus the `data_source` narrowing. (default)
3. **Unknown-function check through the `CatalogResolver` protocol** into the engine's one vocabulary, not a second
   vocabulary in `lang` — one code path decides what a call names. Precedent: `CatalogResolver.extended` already raises
   the engine's own error. Alternative rejected: a callable list in `lang` (two lists that must agree by hand). (default)
4. **One guess helper** in `core/names.py` ("the one name matcher"), adopted by all three existing sites; it compares
   ignoring letter case and returns the declared spelling. (default)
5. **Guess threshold**: difflib's default cutoff 0.6, one guess. (default)
6. **Bare unknown relation listing**: at most 20 non-hidden datasets, else none ("when there are few"); the Jaffle demo
   fits. A module constant. (default)
7. **Guess placement**: the `suggestion:` line of the SLayer SQL errors; the JSON route keeps its placement. (default)
8. **Keyword at a relation position**: a dataset of that name (ignoring case) → the double-quote hint; otherwise the
   relation guess. (default)
9. **Unknown function placement**: `at <clause>` of the call. (default)
10. **JSON-route changes** (case-insensitive guesses; hidden members out of `UnknownReferenceError` listings) are
    extensions beyond the issue that follow from decisions 1 and 4; approved with the plan. (user)
11. **The binder places the unknown-function error** at its clause; `check_call` takes no clause. (codex)
12. **`Column` carries `hidden`** (from `CatalogDataset.listed` / `CatalogMeasure.hidden`); listings skip it, guesses
    keep it. Access-tag restriction needs no extra filter: `access_tags` are dataset-level and the filtered store drops
    invisible datasets, prunes joins into them and filters model metrics. (codex)
13. **Column guesses are built at the binder's clause-aware failure point** — `FROM` columns plus the select aliases and
    model-scoped metrics the clause resolves — not in `scope.unknown_column` alone. (codex)
14. **Relation candidates are built in `Lowering.relation()`**, from the CTE scope, `time_spine`, the datasource filter
    and the resolver's models, and handed to the relation error. (codex)
15. **`check_call` refuses only a name in no callable category** — built-ins, the datasource's custom aggregations, the
    custom aggregations of the statement's extended datasets, granularities; reserved names, granularity calls and every
    other refusal stay with the engine binder, keeping its precedence. (codex)
16. **The refused relation token travels through `_StatementSyntax`** (its text and whether it is a keyword), set on
    every relation-name failure path and passed by `parse_statement()` into `SlayerSqlSyntaxError.relation_word`; the
    suggestion is added after the parse by a `lang` function over the resolver, called from `engine/slayer_sql._read`.
    (codex)
17. **Coverage for the edge cases Codex listed** — quoted mixed case, CTE and spine near-misses, qualified and joined
    columns, alias guesses, unknown functions in every clause, extension aggregations, codec round trips — is in the
    scenarios. (codex)
18. **Quoted names guess case-sensitively — rejected (codex)**: a guess is not a resolution; a case-blind guess is what
    lets `"ORDERS"` find `orders`. Non-regular candidates are still spelled double-quoted.

## Risks / Trade-offs

- [`check_call` sees the datasource, the engine sees the bound bundle] → `check_call`'s vocabulary is a superset of the
  engine's (every dataset of the datasource plus the statement's extensions), so it never refuses what the engine
  accepts; a name only some unreached dataset declares falls through to the engine, which refuses it as today.
- [A guess names a hidden member] → intended (decision 1); listings never do.
- [New error attributes break the codec] → `suggestion` and `relation_word` join the round-trip matrix of
  `tests/test_slayer_errors_on_surfaces.py`.
- [Case-insensitive guesses change JSON-route messages] → only the guess text changes; error classes and summaries
  stay.
