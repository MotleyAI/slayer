## Context

See proposal.md › Why. Probed on SQLite at `f9d54794a`:

- **Cause 1, SQL generation.** `_row_supply_base` (`slayer/sql/generator.py`) works out which stage grain slot each
  row-supply cell column supplies by reversing spellings. It builds a name→slot map from every grain slot's declared
  name, public aliases and public name, and `_fill_crossed` resolves each fill's `column` through the same map. The map
  is not one-to-one: in the issue's query both grain slots spell `status` (the dimension's alias, and the time
  dimension's declared name), the second overwrites the first, and `_row_supply_branch` raises its `ValueError`. The
  same happens with no alias read: `population: orders`, dimension `status` aliased `created_at`, time dimension
  `fill(orders.created_at)` at month.
- **Cause 2, binding.** An unaliased time dimension whose whole field is a bare name another entry declares gets that
  name as its declared name and the key `root_spelling + "." + name` (`_legacy_key`, `slayer/engine/bind_inputs.py`).
  Over a joined population the root spelling is the minted `__slayer_joined_0`; over a named one it puts the population
  in the key (`orders.d`). `_dedupe_equivalent_time_dimensions` binds without the query's names, so such a time
  dimension never merges with its written-out twin (joined: two identical columns; plain: a `NameCollisionError`
  naming `orders.created_at.month` twice).

Principles: system P16 (minted names: role is data, never read from spelling), ir P1 (representation only) and P3
(`ValueKey` is the identity spine), engine P4 (interning), sql P3 (one naming authority), P9 (fail closed), P10 (one
composition primitive). No arc42 or model edit.

## Goals / Non-Goals

**Goals:**

- No row-supply path reads which grain member a column supplies back from a spelling.
- One keying rule for an unaliased time dimension reading a declared name, under every population.

**Non-Goals:**

- An expression time dimension that reads an alias (`d + interval '1' day` keys `date_add_d_1_day`) keeps its key.
- `_domain_base` is unchanged: it maps forward from the stage's own slot ids to joinback pairs keyed by those slots'
  own aliases, never from another plan's spelling back to a slot.
- No docs change: `docs/concepts/queries.md` says only that `alias` is the column name, which stays true; the keying
  rule is an edge case and lives in the spec (`docs/CLAUDE.md`).

## Decisions

1. **Result-key leak in scope.** Key the issue's time dimension as the reference its alias reads (`o.created_at`).
   Options: in scope / a separate issue. Taken: in scope. It is the same entry and the same query, and it makes the
   issue's "as `fill(o.created_at)` does" literal. `(user)`
2. **Reach of the rule (A2).** The whole class under every population: an unaliased time dimension whose field is a
   name another entry declares (a dimension's or a time dimension's alias, through any chain) is keyed, named and
   declared as the same time dimension with that entry's definition written in place of the name, and is one time
   dimension with its written-out twin. Options: the whole class / joined populations only. Taken: the whole class,
   one rule reduced to declared-name semantics; it also removes the plain keys that carry the population (`orders.d`,
   `orders.dd`). `(user)`
3. **Row-supply identity by key.** The row-supply IR carries, for every column that supplies a stage grain member, the
   consumer stage's `ValueKey` of that member; the generator resolves the slot through the stage's key→slot map, and
   the spelling map in `_row_supply_base` and the `names[column]` lookups in `_fill_crossed` go. Options: key identity
   / a name map preferring public names / a local guard. Taken: key identity, which removes the bug class (system P16,
   ir P3). `(default)`
4. **The key is the consumer's, translated at every boundary.** The key a column carries is recorded where the planner
   names the column, and is translated wherever the name is translated today (`_evaluation_at_home`'s
   `host_by_rerooted`, `_spine_rows`'s reader names, operand supplies). It is never read back from the producer plan's
   own slot key, which can be rerooted at its home. `(codex)`
5. **Restrict branches.** Every column that supplies a grain member carries its consumer key, restrict branches
   included. Only `extra` agreement columns stay names: they are minted, supply no grain member, and are matched
   between a branch and its restriction by their own name. `(codex)` `(default)`
6. **`PlannedFill` keeps `column`.** The physical column name stays, for the fill CTE's output and `_derived_fill`. A
   separate `member` key names the grain member it fills. `(codex)`
7. **`fill(k)` over a name.** `fill(k)` whose `k` is such a name is keyed and filled as `fill` of the written-out `k`,
   stated explicitly in the `queries/references` delta. `(codex)`
8. **Dedupe binds alias reads.** `_dedupe_equivalent_time_dimensions` binds an alias-reading time dimension the way
   its entry binds it (with the query's names), so it merges with its written-out twin. `(codex)`
9. **No typed refusal for "fill can't read an alias".** The fill reads it, so the issue's fallback is moot. `(default)`
10. **PR #902's printer case.** `PRINTED_ONLY` in `tests/test_slayer_sql_printer_catalog.py` drops "an alias read in a
    filled time dimension" in whichever PR lands second. If #902 is on main first, this branch merges main and drops
    it; otherwise its session is messaged. `(default)`
11. **Tests are unit tests** on SQLite and DuckDB over the shop fixture (`tests/_slayer_sql_shop.py`). `(default)`
12. **Consumers of the new key are tested:** a later stage reading its column, a saved query-backed dataset, an order
    key spelling the key, and response `attributes`. The SLayer SQL round trip is PR #902's printer case.
    `main_time_dimension` is not added, since A2 does not change what it reads. `(codex)`
13. **One regression per supply path.** The collision case (a dimension alias equal to a time dimension's declared
    name, with a fill) runs on each path that reaches the generator's map: a named population's host rows, an inferred
    population-less stage, the spine population, a transform or a partitioned aggregate beside the filled grain, and a
    degenerate re-aggregation reading its reader's rows over the spine (its second time dimension at `day`, so the two
    read two home keys). A fill under a partitioned aggregate and the spine reader's own producer cannot collide: their
    consumer is a carrier whose grain names are key-derived and unique, so each gets a regression guard asserting the
    rows of the same query with the alias renamed. `(codex)` `(user)` `(fable)`
14. **`_domain_base` unchanged.** Rejected `(codex)`: it maps forward from the stage's own slot ids and cannot collide.
15. **No docs change.** Rejected `(codex)`: the docs state no rule this changes; edge cases live in the spec.
16. **Two grain members reading one home key.** In scope. When two of a stage's grain members reroot to the same home
    key (a spine bucket beside its axis column at the same granularity), the home producer joins back on every such
    member; a re-aggregation planned at its home reads its evaluation rows, and a windowed producer its cells, on the
    first such member, the join-back on every member keeping only the cells where they agree. The home-to-host map is
    never inverted into one host key per home key. A cell off the diagonal reads the aggregate's empty value (NULL for
    `sum`, 0 under `coalesce(…, 0)`). Today one member is dropped: `sum` repeats a cell's total in every spine month,
    and a degenerate re-aggregation crashes. Key identity (decision 3) does not fix it. `(user)` `(fable)`
17. **A degenerate re-aggregation's empty cell.** A degenerate re-aggregation planned at its reader's rows reads, in a
    cell its home producer lacks (off decision 16's diagonal), its aggregation over its one operand cell with each inner
    aggregate at its empty value, when that folds to a constant (`max(coalesce(sum(x), 0))` reads 0,
    `count(coalesce(sum(x), 0))` reads 1); otherwise its own empty value. The value has its key's type (`EmptyValue`
    admits a float). Options: this rule / one home grain column per host member / a typed refusal. Taken: this rule; a
    producer rooted at a non-spine home cannot read a spine key, and the reader cannot host a re-aggregation over a
    product. `(user)`

## Risks / Trade-offs

- [A supply path names a column by a key that is not the consumer's] → decision 4, plus one regression per path
  (decision 13); the generator's `ValueError`s stay as fail-closed backstops.
- [Result keys change for queries that run today] → only keys built from an alias spelling change (a minted name or
  the population glued to an alias); tests pin each new key.
- [PR #902 pins the old key in its printer goldens] → reconcile when the second of the two PRs merges main.
