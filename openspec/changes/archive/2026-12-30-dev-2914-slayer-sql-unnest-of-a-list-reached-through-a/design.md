## Context

See proposal.md — Why. What the code does today, probed at `4fa211016` on DuckDB with `tests/_list_fix_fixtures.py`:

- `_resolve_joined` (`slayer/lang/scope.py`) returns a dotted name with no alias head as an unqualified rest.
  `Binder._unbound` / `_unresolved` (`slayer/lang/bind.py`) read such a rest only from `source.dataset` and
  `source.reachable`, which a joined source does not carry, so it ends as `no column 'customers.name'`.
- `UNNEST`'s path goes through `_path_resolved` and `_PathHead.reached` (`slayer/lang/lower.py`), called from
  `_Joining.unnest` and from `unnested_from` / `parent_rows` / `related_rows`. It knows qualifiers and own columns
  only, matches a hop by relationship name alone (taking the first match), and builds its refusal with
  `unknown_column(source, written)`, which guesses from the whole dotted text (`customer_id` for `customers.tags`).
- The engine already runs the alias-headed spelling: `UNNEST(orders.customers.tags)`, `orders.customers.name` beside
  an `UNNEST`, `o.customers.name` over `orders o CROSS JOIN products p`. The native `unnest` operand takes only a path
  that starts at an alias (`queries/joined-relations`; `unnest_hops` in `slayer/engine/joined.py`).
- A subquery's `FROM UNNEST` over an enclosing row is rewritten to read that row's dataset again under a minted alias,
  correlated on its primary key through the enclosing relation's name. With no alias on the enclosing relation, the
  minted alias hides that name and `_resolve_joined` raises "named by its alias here" before any enclosing query is
  consulted.
- A relationship followed against its declared direction beyond an alias is refused today in both readers, alias
  spelled or not (`UNNEST(c.orders)`, `SUM(c.orders.amount)` over a join, the edge declared on `orders`).
- In a single-relation `FROM`, `buyer.name` (a relationship name as the head) runs with `deprecated_input` (removal
  3.0, "use orders.buyer.name"); `customers.name` runs with no warning.

Principles that bind this change: `semantics.arc42.md` §4 Principle 1 (a reference is anchored at its first segment;
an alias of a joined relation is its first hop; an ambiguous route is refused) and Axiom 16; `system.arc42.md` §3; the
model's import law — `lang` imports `core` only, so the engine's router is out of reach and no new edge is added. No
arc42, model or `index.yaml` edit: `lang/relations` is already mapped under the cross-cutting `lang` group.

## Goals / Non-Goals

**Goals:**

- One resolver for a dotted path in `slayer/lang`, with one result shape, consumed by the expression binder, by
  `_Joining.unnest` and by the subquery `FROM UNNEST` rewrite. `_path_resolved`, `_PathHead` and `_Reached` go.
- Every refusal of a dotted path comes from that resolver, so the two readers cannot disagree on head, hop spelling,
  ambiguity or guess.

**Non-Goals:**

- A relationship followed against its declared direction beyond an alias, and a naked aggregate over a fanning path
  beyond a relation: DEV-2913. This change only qualifies the name; the qualified spelling then behaves as it does
  today.
- Heads several relationships away, unrelated datasets and `time_spine` in a joined `FROM`: refused (decision 5).
- Converting a relationship-name head on the MCP door: DEV-2926.
- The single-relation `FROM` without `UNNEST`, including its `deprecated_input` warning.
- The native (query object) `unnest` operand and reference resolution: unchanged.
- Adding dataset or relationship names to the guess candidates.

## Decisions

1. **Support the form rather than refuse it.** `lang/relations` already says `UNNEST`'s path is "resolved as any
   column reference is", `SELECT customers.tags FROM orders` is a valid column reference, and the engine runs the
   alias-headed spelling. Weighed: keep refusing with a fix naming the relation. `(default)`
2. **Structural fix: one resolver, not a patch to `_path_resolved`.** The symptom is one of four disagreements between
   two resolvers. `(default)`
3. **Scope split with DEV-2913.** This change carries the resolution rule for both readers (expressions and `UNNEST`'s
   path). DEV-2913 stays open for its two other causes and builds on this change. Weighed: everything here; `UNNEST`'s
   path only. `(user)`
4. **The name is qualified in the SQL layer**, to the path from the relation's alias, before the engine sees it: the
   native `unnest` operand takes only alias-headed paths and `lang` may not import the engine. `(default)`
5. **Heads accepted: a dataset with a declared relationship to or from a relation in scope.** Several-hop, unrelated
   and `time_spine` heads are refused in a joined `FROM`. Weighed: hand every other dataset head to the engine
   unqualified, as a single-relation `FROM` does (turns refusals into unrelated-dataset figures through engine gaps);
   declared direction only (a neighbour declared on the other dataset stays refused after a join). `(user)`
6. **A relationship-name head is refused, the fix naming the qualified path**, in a joined `FROM` and in `UNNEST`
   paths, on every door. Weighed: accept it with a deprecation warning; convert it on MCP only (DEV-2926). `(user)`
7. **The un-aliased subquery gap is in scope**, by the general rule: a name hidden by an alias of the query's own
   `FROM` resolves to the enclosing query's relation of that name. Weighed: specify the subquery form with an aliased
   enclosing relation only. `(user)`
8. **Several qualifying relations are an ambiguity error**, as a bare column two relations have. `(default)`
9. **`UNNEST(customers)` runs**, a one-segment path under the same rule. `(default)`
10. **A hop is spelled by its relationship's name or its target dataset's name**, in `UNNEST`'s path as in an
    expression. `(default)`
11. **The guess keeps today's candidates**: the last segment against the columns the path reaches; never the whole
    dotted text. `(default)`
12. **A single-relation `FROM` without `UNNEST` is unchanged.** `(default)`
13. **Tests are DuckDB unit tests.** The statements lower to the alias-headed native query the Tier-1 suites already
    run; no new integration test. `(default)`
14. **No arc42, model or help-topic change.** `(default)`
15. **Ambiguity counts relationships, not relations**: one relation with two relationships to the head's dataset is
    ambiguous, each listed by its relationship's name; the same for a hop inside an `UNNEST` path. `(codex)`
16. **A relation name its alias hides is excluded before the head rule**: `orders o JOIN customers c … UNNEST(customers.tags)`
    keeps its "named by its alias here" refusal although `o.customers.tags` would be a reading. `(codex)`
17. **The resolver has one result**: the alias the path starts at, its hops (each a relationship of the catalog), and
    what it ends at — a column, a list field, or a dataset. The binder turns it into the native path; `_Joining.unnest`
    into the unnest step and its columns; the subquery rewrite into its operand and correlation pairs. `(codex)`
18. **The enclosing query is consulted before the hidden-name refusal is raised.** `(codex)`
19. **Narrowing decision 7 to the `UNNEST` subquery only** — rejected: decision 7 was taken knowing it changes every
    correlated subquery, and it is SQL's scoping. `rejected (codex)`
20. **"On every door" in decision 6 covers the joined `FROM` and `UNNEST` paths only**, not the single-relation
    `FROM`. `(codex)`
21. **Added scenarios**: two relationships to one target; a hidden dataset name after aliasing; a misspelled hop versus
    a misspelled list field; the un-aliased subquery with and without a matching enclosing relation; the reading under
    `ossie`. `(codex)`

## Risks / Trade-offs

- [The hidden-name rule changes every correlated subquery] → a statement refused today as "named by its alias here"
  now reads the enclosing relation; none that runs today changes. Pinned by the two hidden-name scenarios.
- [Finding the datasets that declare a relationship to a relation needs the model's other datasets] → read them from
  the catalog only when a head is otherwise unresolved, and only in a joined `FROM` or an `UNNEST` path.
- [A head declared on the other dataset resolves and then fails in the engine until DEV-2913] → the scenario asserts
  parity with the qualified spelling, not a figure, so DEV-2913 changes no scenario of this change.
- [DEV-2916 edits `scope.py` and `bind.py` near `field_member`] → the field-headed requirement keeps its precedence
  over the head rule; whichever change merges second merges main and re-runs its tests.
