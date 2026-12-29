## Context

See proposal.md (Why). Source: slayer-evals run `20261229-113128` (profile `slayer-sql`, toolset `query`,
claude-haiku-5-5, tune split); each fix names the traces behind it in the decisions below.

Principles that apply: system §3.17 (errors speak the query's language — the fix in its language, each field as
written), §3.13 (one SQL front end: a statement's errors are made in `lang`), §3.16 (a minted name is never shown);
engine P9 (every algebra type error raises in the checker, as a `QueryTypeError`). No arc42 or `.c4` edit; every delta
attaches to an existing spec group.

## Goals / Non-Goals

**Goals:** the round-1 fixes in the SQL flavour; the two ablation switches the evals flip.

**Non-Goals:**
- the scalar-subquery share (`SUM(x) / (SELECT SUM(x) …)` in an aggregated select list): DEV-2903;
- accepting `SELECT UNNEST(...)` as a set-returning call: round 2, only if the re-run still shows agents writing it;
- the general leak of `stage._N` names into errors: DEV-2829;
- any JSON-flavour work — the switches there, measuring the shared changes on it, its own run's fixes: DEV-2904;
- exact-wording tests (DEV-2775 rule).

## Decisions

**List refusals as typed remedies.** The checker's list refusals pass free-text suggestions spelled with the native
element access `<field>.value`, and `lang/remedies.in_sql` restates only typed `Remedy`s, so the free text reaches a
statement unchanged — a §3.17 violation the law test misses, as it matches only query-object keys. Each list refusal
gets one new `RemedyKind` per wording, its native rendering today's text and its SQL rendering the `CROSS JOIN UNNEST`
form; the reference is the refused field, so `in_sql` spells it as written. A non-field operand keeps a
language-neutral wording. The law test also refuses free-text advice spelling a list element `.value`, closing the bug
class. The two list warnings (grouping by a list, `count_distinct` over one) are restated through `warning_in_sql`.
The order-key refusal's summary names the list field itself in both languages (a native bug fix: it named the element).

**One rule for a dotted name headed by a field.** `tags.value` and `order_date.month` are one case: the head resolves
to a field, the member names nothing. The rule applies only where an unknown-column error is raised today, so
resolution precedence (aliases before columns, CTE and outer scopes) cannot change; there it replaces the fuzzy guess
over the whole dotted string (`'amount'` for `order_date.month`) with a fix by the field's type, each unit offered only
where valid for a date or a timestamp.

**`UNNEST` as a call** is intercepted in `lang` before the unknown-function error, at every expression position.

**The size ceiling** cuts whole rows from the rendered reply in each format until the reply with its notice fits;
characters, not tokens, as no portable token count exists across clients. `ResponseTruncationWarning` gains an optional
`total_rows`, set when every row was fetched (an explicit limit), and the cut reason; the 20-row cap's notice stays as
today, and one reply carries one notice.

**Switches** are typed flags on `slayer mcp` and `slayer serve` and arguments of both factories; a JSON-flavour
server refuses them, so a no-op flag can never pass for an ablation arm.

### Decisions log

1. Round-1 scope: list errors in SQL terms; `UNNEST` as a function gets a `FROM` hint; `order_date.month` gets a
   `date_trunc` hint; `search` drops empty fields; a size ceiling even with an explicit limit; the two ablation
   switches. Traces: q27-category-ratings 5, 6, 8; q27-customers-per-tag 4, 6, 7; c-tier-credit-tags 5, 9;
   c-top-customers-per-tag 5; t-rolling-gap 3; c-best-and-average-month 3, 4; j-c05-median-orders-per-customer 4. (user)
2. `SELECT UNNEST(...)` not accepted in round 1 (a second spelling, Postgres zip semantics for several); only the error
   changes; round 2 if the re-run still shows it. (user)
3. The scalar-subquery share split to DEV-2903, with its own worktree: an engine semantics fix, not a tuning change. (user)
4. Size ceiling: trim with a notice, not a hard row maximum and not a refusal, accepting that an agent may answer from
   a partial result the notice flags. (user)
5. Size ceiling unit: characters of the rendered reply, not tokens (no portable tokenizer); 20,000, with or without
   a limit. (user)
6. Switches as two dedicated typed flags, not one hidden `NAME=on|off` option. (user)
7. Switches in the SQL flavour only; JSON-flavour work in DEV-2904, created with its own worktree. (user)
8. Shared-code changes reach the JSON flavour too; no code keeps the JSON flavour unchanged, no separate JSON work. (user)
9. A statement's list warnings also name the `UNNEST` form (an approved extension: the same leak class). (user)
10. The capability-list line is exempt from "everything the instructions state is stated elsewhere" while the switch
    exists, so the off arm is exactly today's surface; the ablation's decision ends the exemption. (user)
11. Capability-list line wording: "One statement puts several grains on one row (shares of a total, ranks, top N per
    group), compares periods, nests aggregates and aggregates joined datasets without double counting: never split a
    question into several statements or combine their results yourself." (user, approved wording)
12. Finding 1 fixed structurally — typed list remedies and a stronger §3.17 law test — not by rewording. (default)
13. `tags.value` and `order_date.month` share one rule (a dotted name headed by a field), not two special cases. (default)
14. The `UNNEST` hint quotes the field as written; a bare `UNNEST(tags)` already runs (lang/relations › A bare list name
    and no column alias). (default)
15. The order-key refusal names the list field in both languages. (default)
16. `search` trimming per hit, top-level keys only, both serialization paths; `false` and `0` stay; REST unchanged. (default)
17. A JSON-flavour server given a switch fails at startup rather than ignoring it. (default)
18. `--function-names` in the SQL flavour lists the full engine function sets, as the JSON flavour's `metrics` does. (default)
19. The size notice's paging hint follows the query's language (`OFFSET` / `offset`). (default)
20. The switches also cover `slayer serve`, `create_mcp_server` and the REST app factory, as the flavour does; no
    environment variable. (codex)
21. The SQL `UNNEST` fix only for a field operand, spelled as written in its query, CTE or subquery; any other operand
    keeps a neutral wording. (codex)
22. Rows are cut until the whole reply, notice included, fits; when fixed content alone does not fit, zero rows and the
    notice. (codex)
23. `ResponseTruncationWarning.total_rows`, set only when every row was fetched; otherwise "more rows exist". (codex)
24. The dotted-name rule fires only where an unknown-column error is raised today; tests for an alias that is also a
    field, a CTE column and a member that is also a column. (codex)
25. Date-part units offered by type: year–day for a date, all units for a timestamp; a time-of-day member on a date
    gets no fix. (codex)
26. `UNNEST` tests in every clause, nested, CTE and subquery, plus the unchanged known-function list for another
    unknown function. (codex)
27. One per-hit filter on both `search` serialization paths; tests for compact and full hits, a hit with a query,
    `false` / `0`, and the top-level reply. (codex)
28. No minted name in the SQL fixes, and the notice last in every format with `explain`, are tested. (codex)
29. Exact native-text snapshots: rejected (codex) — DEV-2775 forbids exact-wording tests, and existing tests already pin
    the native texts.

## Risks / Trade-offs

- [An agent answers from a cut result] → the notice states the cut, the total and the fix; the re-run measures it.
- [Ceiling at 20,000 characters is a guess at client limits] → one constant beside `_MCP_ROW_CAP`; DEV-2065 re-runs
  show whether any reply still overflows.
- [The law test's `.value` check over-matches] → it inspects advice passed to `QueryTypeError` construction sites only.
