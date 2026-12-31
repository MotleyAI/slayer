## Context

See proposal.md (Why). Sources: slayer-evals profile `slayer-sql`, toolset `query`, split `tune`: run B
`20261229-152233` (Haiku 5.5) and run C `20261229-161619` (Opus 5.5), both on round 1 + DEV-2903.

Principles that apply: system §3.17 (edited by this change, decision 6), §3.8 (every parser change is in
`core.syntax`), §3.13 (each change holds on every SQL door), §3.16 (no minted name shown); engine P9. No `.c4` edit;
every delta attaches to an existing spec group.

DEV-2916's rules bind: a change stays only if the re-run moves the flavour's point up or left and the gain carries to
the hold-out tasks; the surface budget grows only with a stated reason; no exact-wording tests.

## Goals / Non-Goals

**Goals:** the seven concrete fixes of DEV-2916's scope, each as the member of its class; the build the DEV-2065
session runs with Opus 5.5 and with each ablation switch.

**Non-Goals:**
- reading a refused statement by conversion on the MCP door only (`UNNEST(x)` as a call, `e.value`, a select alias in
  a window partition): DEV-2926;
- `<list>.value` as a row-repeating shorthand for `UNNEST`, and teaching `.value` in fixes: rejected, decisions 1 and 4;
- table arguments accepted as parameters: DEV-2737; stage names in errors over a joined subquery: DEV-2829;
- DEV-2913, DEV-2914, DEV-2915 as their issues scope them;
- any surface change for the struggle signals (`help_before_query`, `assembled_answer`, `long_exploration`): the
  ablation runs measure them first (decision 3);
- REST, CLI and Python-client warning shapes; any JSON-flavour text;
- exact-wording tests.

## Decisions

**`<list>.value` is the native path, not a second `UNNEST`.** A probe on the list fixture (customers `[a, b]`, `[b]`,
`[c, c]`, `[]`, NULL) shows the dataset-qualified `customers.tags.value`, which already runs under `slayer`: grouped,
`COUNT(*)` counts customers (`c` → 1, with an associated warning) where the `UNNEST` form counts elements (`c` → 2); a
row-level select is refused for repeating rows; `WHERE` pushes a semi-join. The unqualified form gets exactly that
meaning, in the one place the list-member refusal is raised today, so resolution order cannot change. Fixes keep
naming `CROSS JOIN UNNEST`, the form with SQL's meaning that works in every clause; round 1's `lang/entry-point`
requirement stands.

**The parser's wording follows the language being read.** The expression reader's messages are built at many sites
with a fixed "Invalid Mode-B expression" label. One place in `core.syntax` supplies the label by whether a statement
is being read; no site is reworded by hand and native text is byte-identical. The datasource's granularities are added
to the `date_trunc` refusal in `lang`, where the datasource is resolved.

**Warnings are placed by one rule.** `lang` restates every warning that carries a place through one mapping from the
warned native query and metric to a statement part (unique select item, CTE name, subquery alias, else the statement),
replacing today's per-kind restating of three kinds.

**Aliases after `AS`.** The requirement "bare wherever the grammar leaves no second reading" already covers an alias
after `AS`; the parser refused it. Only `with` stays excluded, as that requirement states.

**JSON warnings** are shaped at the MCP reply, the one place that serializes them for an agent; the warning models and
their REST round trip do not change.

### Decisions log

1. Unqualified `<list>.value` accepted with the native meaning; `SELECT UNNEST(x)` not accepted. Options after the
   probe: accept and keep teaching `UNNEST` / accept and teach `.value` / accept as `UNNEST` shorthand / keep refusing.
   Taken: the first — consistent with the qualified form that already runs; the others steer into a failing or
   differing form, or break the qualified form. (user)
2. Reading `UNNEST(x)` as a call as `x.value` on the MCP door lands in DEV-2926, not here: the per-door mechanism is
   designed once. DEV-2913, DEV-2914 and DEV-2915 were asked; none covers it. (user)
3. The capability line is on by default in the SQL flavour; function names stay off. The round-2 ablation runs
   (Opus 5.5) decided it: with the line, tune +12 passes at +11% tokens per task and hold-out +4 at +9%, tokens per
   pass down on both (37.8k → 34.9k, 37.2k → 36.0k); function names gave +2 passes at +15%, tokens per pass up. The
   instructions grow by 263 characters (213 → 476), under their 1000 limit; `--no-capability-list` turns the line
   off. Options: none / capability line on by default / a change for cut results; "none, measure first" held until
   the runs. (user)
4. A statement's list fixes keep naming `CROSS JOIN UNNEST`. An earlier answer (teach `.value`) was withdrawn after the
   probe showed `.value` fails row-level and counts differently. (user)
5. A keyword other than `with` is an alias after an explicit `AS`, on every door; the places that still refuse a
   keyword-named alias name its quoted form. Options: accept / refuse with a better message. (user)
6. System §3.17 becomes: "**Errors and warnings speak the query's language**: a refusal or a warning on a query names
   its place and its fix in the language its query was written in, and each field as the query wrote it, never by a
   name SLayer generated or a term of its internals." (user, approved wording)
7. The law tests of §3.17 are extended to warnings and internal terms, and every violator they find is fixed here.
   Options: edit the principle / spec requirements only. (user)
8. `e.value` and a select alias in a window partition get clearer refusals only; their conversion is a DEV-2926
   candidate. (default)
9. The variables spelling is shown in the `FROM name(…)` error, in the undefined-variable error, in `inspect` and in
   help: the error alone would not have helped run C, where the saved query ran without its variable. (default)
10. The `variables` tool argument stays unadvertised in the SQL flavour: one spelling, in the statement. (default)
11. Native queries keep the "Mode B" wording; only a statement's errors change. (default)
12. JSON warning shaping in the MCP reply only, both flavours; REST unchanged, as round 1's decision 16. (default)
13. `ORDER BY limit` for an alias named `limit` gets the quoted-form message of decision 5. (default)
14. Round 1's law check against `.value` in free-text advice stays. (default)
15. `.value` under `slayer` only; `ossie` refuses it as every path into a field. (codex)
16. `.value`'s meaning is stated by scenarios: grouped count with a repeated element, the row-level refusal with the
    `UNNEST` fix, empty and NULL lists, `WHERE`, beside a written `UNNEST`. (codex)
17. `e.value` tests for `AS e`, `AS u(tag)` and a quoted alias; the fix names the alias as written. (codex)
18. Arguments after a relation are recognised only directly after a relation name in `FROM`, a shape that never parses
    today; tests that `LEFT(`, `UNNEST(` and a derived table read as before. (codex)
19. A statement's undefined-variable refusal names the settings spelling and the condition as written (today: "in
    filter: 'customers.tier = {t}'"). (codex)
20. The window-alias refusal covers plain `PARTITION BY` too, an alias defined later, a quoted alias; it fires only when
    the name is a select alias and no column. (codex)
21. One wording boundary in `core.syntax`, not per-site edits; a test pins native text. (codex)
22. Datasource granularities are added in `lang`; with none, the built-in units only. (codex)
23. `message` is the sentence for every kind; the seven kinds with a `message` field already return it as their
    sentence, so nothing collides; a test asserts it per kind. (codex)
24. A per-kind placement rule with tests for two items of one metric, a CTE, a subquery and no metric. (codex)
25. `mcp/response-row-cap`'s scenarios still hold for the trimmed reply (kind and returned row count); the model round
    trip is untouched. (codex)
26. The budget counts the advertised surface only; errors, warnings and `inspect` output are outside it. (codex)
27. Reversing `lang/entry-point`'s "never names `<field>.value`": rejected (codex) — decision 4 keeps it.
28. The row cap and the size cap apply to data queries only; an explain reply and a dry run are never cut, on the MCP
    tool and on the engine's `row_cap`. Found in pr-tests: a 34,366-character DuckDB plan was cut to no rows. (user)
29. Compact `inspect`, the default view, lists a query-backed dataset's variables in both flavours, as the full view
    does; in the SQL flavour a dataset's compact view also shows the statement that passes them. Found in review: the
    compact view read only a dataset's SQL, filters and fields, so `tier_revenue` showed no `tier`, and the statement
    of decision 9 appeared only with `compact=False`. A datasource's listing of its datasets gains the variables
    line and no statement. Options: SQL flavour only / both flavours / a separate issue. (user)

## Risks / Trade-offs

- [An agent expecting SQL unnest semantics from `tags.value` gets a count of rows] → the associated warning flags it
  and help states the difference; the re-run decides whether it stays (DEV-2916's keep-rule).
- [`AS from`, `AS select` become legal] → only after an explicit `AS`, where no other reading exists.
- [The extended law tests find violators outside the eval traces] → fixed here by decision 7; their wording is not
  measured by the re-run.
- [DEV-2914 edits the same functions in `scope.py` and `bind.py`] → whichever PR merges second merges main and re-runs
  its tests.
