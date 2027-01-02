## Context

See proposal.md › Why. Traced on `main` at `f9d54794a`:

- `_StagePlanner` keeps query-backed datasets out of the statement's datasets. A stage is planned in attempts: each
  attempt derives the stage's universe from the splice state (`_universe` + `_with_placeholders`: the statement's
  datasets, each spliced query-backed dataset as read, each unspliced one as a placeholder), records what it walks
  (`observe_traversals`), splices what it touched (`_splice_demand`) and repeats.
- The joined relation is the one part of a stage's universe not derived that way. `plan_stage` calls `_joined` once,
  before the attempt loop, over `self.bundle`, which holds neither placeholders nor spliced datasets. `alias_edges`
  drops an edge whose target is not in the universe it is given, under `unobserved()`, so nothing is seen, nothing is
  spliced and no retry happens. `_Builder.unnest` resolves its hops over the same universe.
- `_joined` also has effects: it appends the relation's and aliases' stages to `state.planned`, adds their datasets to
  `self.bundle` and records `joined_reads`. `_carry` re-plans the stage through `_plan_stage` with the hosted query.

Principles that bind the change: engine P5 (a stage is read only as the dataset its schema defines, bound like any
other dataset), engine P3, semantics Axiom 16, system P17 (errors name fields as the query wrote them), system P11
(fail at save time: a stored joined query is planned at save with the same planner), system P16 (minted names).

## Goals / Non-Goals

**Goals**

- One derivation of a stage's universe: the joined relation's datasets come from the attempt's universe, like
  everything else the stage reads, so a joined population and a plain one splice on the same demand.
- The refusal of an unresolvable hop past an alias reads the same as a dimension, a filter and an aggregation's source.

**Non-Goals**

- DEV-2986: an associated aggregation over a keyless query-backed dataset whose grain holds a NULL. The aggregation
  scenarios here use a query-backed dataset whose grain holds no NULL (approved scope cut, decision 1).
- DEV-2831: the conditioned relationship over a plain population. DEV-2848. DEV-2935 and any other error naming a
  minted relation.
- Splicing a query-backed dataset eagerly because a joined alias's dataset has a relationship to it.

## Decisions

1. **Where the aggregation-source scenario runs.** Options: file a new issue and pin the scenario on a query-backed
   dataset whose grain holds no NULL / fix the NULL-grain drop in this change / pin the plain-population rows over the
   issue's four-field `tier_qb`. Taken: the first; the defect is DEV-2986 (filed, own worktree). The dimension,
   filter, path and unnest scenarios keep the issue's four-field `tier_qb`. `(user)`
2. **`unnest` into a query-backed dataset.** Options: spec and tests cover it / leave it working but unpinned. Taken:
   cover it. `(user)` — approved extension of the issue's scope.
3. **Build the joined relation inside each planning attempt.** Options: (a) per attempt, over the attempt's universe;
   (b) splice every query-backed dataset incident to an operand before building, as `_spine_demands` does; (c) hand
   placeholders to `alias_edges` only. Taken: (a). (b) splices datasets nothing reads and keeps a second universe;
   (c) leaves edges computed against the stored form after the splice (a relationship the query-backed dataset
   declares is read from its declarations as resolved) and does not cover `unnest`. Verified by a throwaway
   prototype: the repro, every scenario of the spec delta and 1031 existing joined / query-backed / conditioned tests.
   `(default)`
4. **The build is attempt-local; its effects commit once.** The build returns its result (host dataset, alias and
   joint rows, planned relation stages, reads) and changes no planner state. The attempt plans over a bundle holding
   the built datasets. When the attempt converges, the planner commits the relation's stages to `state.planned` ahead
   of the stage, the datasets to the statement's bundle and `joined_reads`; a retry or the `_carry` re-plan rebuilds
   and replaces what an earlier build committed, under the same minted names. Anything a discarded build touched that
   outlives the attempt (the statement's `AttachTable`, `_stage_datasets`) must be unchanged by it or restored.
   `(codex)`
5. **The build's universe is one mapping, used for every lookup the build makes.** Operand lookup, `unnest` hops and
   `alias_edges` (both directions: `neighbors` and `_declaration`) read the same universe: the statement's datasets
   with the query's extensions applied, each spliced query-backed dataset as read, each placeholder. The stage bundles
   the build records for emission hold no placeholder. `(codex)`
6. **The build is observed.** It runs under the attempt's `observe_traversals`: an `unnest` hop or an operand that
   reaches a placeholder is recorded, spliced and the attempt repeats; a build that fails is retried after a splice
   and raises its own error only when no splice progressed. `alias_edges` stays `unobserved()`: an edge into a
   placeholder is kept and is recorded when the stage walks it. A dataset that failed to splice raises its error only
   if the stage strictly reads it (`_raise_failure`, unchanged). `(default)`
7. **Refusal wording.** A reference anchored at a joined relation whose first hop is an alias, refused because a later
   hop resolves nowhere, names the alias's spelling as its root and the chain after the alias, which is what the
   aggregation-source form prints today: `Cannot resolve dimension 'o.nothing.tier': not a valid relationship path
   from 'o'. 'nothing' is not a valid relationship chain: hop 'nothing' does not resolve from dataset 'o', …`. The
   alias's spelling is the alias dataset's `spelling`, already set by `_alias_dataset`; the refusal site takes it from
   the dataset the first hop reaches, not from the hosted query. Alternative rejected: giving the joined dataset a
   spelling of its own, since no name the query wrote stands for it. `(default)`; mechanism `(codex)`
8. **Conditioned and interval scenarios are pinned now.** The issue defers them to DEV-2831, but over a joined
   population the alias restates the relationship's condition and the prototype returns the table-backed rows without
   that fix. The plain-population form stays with DEV-2831. `(default)`
9. **Cross-database coverage.** The new test file runs on SQLite and DuckDB. The Tier-1 servers run one check in the
   shared conditioned suite, over a query-backed `tier_qb` and a dataset over `orders` declaring the relationship to
   it, registered in `suite_datasets` (the existing `orders` dataset is left as is). The fix is in the planner and
   emits only SQL shapes already emitted. `(default)`; fixture plumbing `(codex)`
10. **A query-backed dataset nothing walks is not read.** Pinned by a scenario: no SQL for it, no failure and no
    warning from a broken one, and its own error once a reference walks it. `(codex)`
11. **Scope of the wording fix.** This refusal only; other errors naming a minted relation stay with their issues
    (DEV-2935). `(default)`

Codex findings not folded: none. Its finding that SQLite and DuckDB alone do not meet "on every engine" is answered
by decision 9.

## Risks / Trade-offs

- [A rebuild per attempt repeats the joined relation's condition binding] → attempts are few (one per splice round);
  the cost was not measured.
- [A discarded build leaves state behind] → decision 4; a test plans a joined stage that needs two rounds and asserts
  the emitted SQL holds each relation stage once.
- [Minted names drift between builds] → the joined index is counted over committed stages only; pinned by
  `tests/test_joined_stage_names.py` and the two-round test above.
