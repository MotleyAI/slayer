## Context

A joined relation `J` is a host dataset with one trusted many-to-one hop per alias to that alias's rows, and one per
alias set to its joint rows (`slayer/engine/joined.py`). `J` also records, as `RowRepetition`
(`slayer/core/models.py`), which alias sets match at most one row of which alias: rules from the key equalities of
its join conditions, its one-row stages and its unnest operands.

Only the `repeated_rows` warning reads those rules. Attribution (`slayer/engine/cardinality/relationship_safety.py`,
consumed by the producer synthesis in `slayer/engine/compile/stages.py`) judges a chain hop by hop. A field of
another alias is reached from the home's rows by the reverse of the home's hop into `J`, then `J`'s hop to that
alias; the reverse hop always fans, so every such field is typed unattributable.

Reproduced on the shop fixture (DuckDB): the issue's statement, the same join to `customers` on its primary key, the
same with the dataset measure `AGG(o.revenue)`, and `orders o JOIN f JOIN orders o2` all warn falsely;
`AGG(SUM(c.id))` by `o.status` warns correctly.

Principles that apply: semantics Axioms 5 (determination), 7 (attributability), 8 (mode axis), 16 (joined
relations); system principle 10 (one typing); engine principle 10 (dependencies are closures).

## Goals / Non-Goals

**Goals:**

- One fact, the relation's repetition rules, read by both `repeated_rows` and attribution.
- Attributability over a joined relation follows determination (Axiom 7), in the whole-relation case, the partial
  case (another alias repeats the home's rows) and for joint-row homes.
- Result rows unchanged.

**Non-Goals:**

- Lowering such an aggregate directly over the joined relation's rows (DEV-2925). No trust flag on pins here: trust
  matters only for that lowering.
- The internal location `stages[N]` in the warning text (DEV-2829).
- Declaring alias hops one-to-one, or re-reading homes through joint-rows datasets.

## Decisions

1. **Attributability follows full determination**, partial and joint-row cases included, not only "the join repeats
   none of the home's rows". Axiom 7 decides it; stopping short leaves the axiom violated for the partial case.
   `(default)`
2. **Expressed as a typing rule in the hop-chain judgement**, not as relationship cardinality. Options weighed: the
   typing rule; one-to-one alias hops plus re-reading homes through joint rows (probe: a one-to-one joint hop did not
   change the route, keys are re-read through `J` itself); both. The typing rule states the fact once and covers
   every case uniformly. `(user)`
3. **No direct-join lowering here.** Measured on DuckDB at 10M rows: 1.043 s against today's 1.088 s, within noise.
   `(user)`
4. **Aggregating directly over the joined relation (about 3x) is its own issue and worktree**, DEV-2925, blocked by
   this change. `(user)`
5. **Keys that pin** are exactly those `repeated_rows` uses: primary key, declared unique keys, keys unique by
   construction, one-row stages, an unnest operand's parent. `(default)`
6. **The rule applies wherever a home's determination is asked**, not only to the warning: the `"error"` mode gate,
   grain determination, default ranking keys, partition keys. `(default)`
7. **No trust flag in this change.** Evaluation stays association, which is right on any data. `(default)`
8. **`stages[N]` in the warning text** is left to DEV-2829. `(default)`
9. **Axiom 16 addition**, after "…so an aggregation through `a` associates over `J`'s filtered rows (Axiom 8)."
   `(user, approved wording)`:

   > Aliases **pin** an alias `b` of which `J` provably holds at most one row per combination of their rows — a key of `b` equated with their values, a singleton (3.1), a list child's parent (3.2) — and determine every alias they pin, transitively (Axiom 7).

   with the tag `[enforced: test:tests/test_joined_relations_pinned_aliases.py]` on the axiom.
10. **One function for the pin judgement.** Attribution and grain determination judge hop chains in separate
    functions today (`safe_reachable`; `_hop_pins` / `_path_grain_determined`), and ranking, binding, filters and
    producer checks call them independently. The pin rule lives in one function every chain judgement of the
    cardinality node calls; each consumer is audited for how it receives the relation's repetition. `(codex)`
11. **"Determined through a pin" is its own classification in the producer synthesis.** Today the "attributable,
    evaluated by association, never warned" lane is entered only for untrusted to-one branches. A dimension
    determined only through a pin uses the association evaluation, adds no `associated` warning, is not refused
    under `"error"`, and never takes the direct-join path (a direct join of the home's rows to `J` multiplies them
    when another alias repeats the home). `(codex)`
12. **One yardstick for ranked, nested and partitioned aggregations**: the rows and warnings of the same aggregation
    over a field reached by the declared `orders → customers` relationship. Probed today: `AGG(LAST(o.amount))`,
    `AGG(LAST(o.amount, o.created_at))` and `AGG(AVG(SUM(o.amount) PER (o.status)))` by `c.region` already return
    the relationship path's rows; only the false warning on the two `LAST`s differs. `(codex)`
13. **Fail-closed cases are scenarios**: `or`, non-key equality, right and full joins, a further conjunct, a filter
    on the relation. The proof itself is unchanged. `(codex)`
14. **The existing "another alias's field" case is kept** as the contrasting scenario of the modified requirement.
    `(codex)`
15. **The promise is unchanged result rows and the association evaluation**, not byte-identical SQL. `(codex)`
16. **Choosing a home judges each hop alone.** Choosing an expression's or aggregation's home asks whether every
    row of the relation that reads a field also holds a row of the candidate home. A pin does not prove that: in
    a `full` join, a `using` key reads the other alias's value on a row where the candidate is padded. So the pin
    rule applies to attribution and grain determination, never to choosing a home. `(implement)`

## Risks / Trade-offs

- A consumer of hop judgements missed by the audit keeps the old answer for a pinned alias → the one-function rule
  (decision 10) plus a test through attribution and one through grain determination on the same relation.
- A pinned dimension routed to the direct-join path would multiply home rows in the partial case → the
  "another alias repeats the home's rows" scenario pins the figures.
- Existing tests that pin the old warning for a pinned alias (for example `e.sum_sal` by `m.job` on the self-join,
  where `e` pins `m`) fail once the rule lands → aligned per file with the user's approval, never worked around.
- The fact is not visible as a relationship: code reading relationships without the hop judgement does not see it.
  Accepted with decision 2.
