## Context

A shifted producer evaluates its operand in the moved frame (Axiom 11.3). A windowed producer inside it takes its own cells (DEV-2419: a windowed aggregate inside a transform's operand evaluates over its own cells, never the population's). Only forms containing a shift reach that path — `time_shift`, `change`, `change_pct` and any transform nesting one or nested in one; probes on `main` at `74d2f31a9` show `rank`, `percent_rank`, `lead`, `last`, `cumsum` and `lag` over a windowed aggregate take the population's or the row supply's cells instead.

Two rules decide those own cells today:

- an inner windowed aggregate (`_windowed_attach_endpoints`, own-cells branch, `slayer/engine/compile/stages.py`): its home's tuples under the moved frame's bare spine bounds — a group with no home row inside the moved frame is no cell, though its window reaches back to earlier rows;
- a windowed outer aggregation (`_windowed_outer_kernel` with no endpoints, its operand supplied under `windowed_frame`-widened bounds): its operand's cells under bounds moved back over the window to a whole bucket — a group whose rows lie only in the widened slack is a cell whose every window is empty.

The row supply decides an inferred query's spine tuples by a third rule, the exact one: a windowed witness `count(*, window=w)` (under the enclosing shifts) positive in a visible bucket (`slayer/engine/compile/row_supply.py` `_witness`, planned by `_plan_operand_cells`). Because that witness is itself a shifted windowed aggregate, it runs through the inner rule above, so inferred rows are lost too.

Principles that apply: semantics Axioms 11.3, 11.6, 15 and Law 3 (`architecture/semantics.arc42.md`); engine principle 1, typed pipeline (`architecture/python.engine.arc42.md`); system principles 4 (AST-built SQL) and 6 (Pydantic v2) (`architecture/system.arc42.md`). The change touches `python.engine` only; its spec is `queries/transforms`, already mapped.

## Goals / Non-Goals

**Goals:**

- One rule decides a windowed producer's own cells inside a shift, inner and outer alike: the row supply's witness rule, judged in the moved frame.
- Every shape of `queries/transforms` › *Transforms evaluate over their operand's domain*'s new scenarios holds on SQLite and DuckDB.

**Non-Goals:**

- A named population widening a transform's domain on the spine (`cumsum` / `lag` reading 0 outside the domain): DEV-2747.
- A shift's read over a moved period with no rows, off the spine: DEV-2705.
- A windowed aggregate partitioned coarser than the query grain on the spine: DEV-2527 (its strict xfail stays an XFAIL).
- Docs: `docs/concepts/time.md` already states that a trailing window or `time_shift` reads rows before the lower bound.

## Decisions

1. **Fix the branches that disagree** (default). The bug is a second (and third) rule for one concept; the fix removes them rather than patching a consumer.
2. **The witness rule, not widened bounds, for the inner producer** (codex, reverses an earlier default). Widening by `windowed_frame` admits slack tuples whose every window is empty; under a shift a rank-family transform or `first` / `last` ranks them (they read 1 instead of NULL), so widened and exact domains are not value-equivalent.
3. **The windowed outer follows the same rule** (user, option A over keeping the outer on widened bounds and filing it separately). The outer's slack cells make `time_shift(rank(sum(count(orders.id), window='60d'), direction='asc'), -1)` read 1 for N and S with start 2025-05-01 where no window holds a row; one rule for every windowed producer's tuples under a shift is the structural end state. The outer keeps widened bounds for the rows its window values read — only its cells change.
4. **Inferred rows follow** (default). `queries/time-spine` already requires a spine query's P to be judged "with every `window=` and `time_shift` its source carries"; once the witness's own cells are right, S is a row with start 2025-03-01.
5. **The spec judges a spine domain's tuples as the row supply does, in the frame the operand is evaluated in** (default; codex asked which frame "visible" means). The delta names the moved frame for a shifted operand and a windowed aggregation over an aggregate alongside a plain windowed constituent.
6. **Region E reads 0 under `population: customers`** (user): out of scope, filed as DEV-2747 with its own worktree. The new scenarios compare E across frame starts but pin no E value for shifted counts.
7. **Docs unchanged** (default): `docs/concepts/time.md:112` already states the rule.

Codex plan review, other findings:

- Apply the rule on the producer's own axis after the host-spine substitution, keeping non-spine masks (codex): a gotcha in tasks 2.1.
- DATE versus TIMESTAMP axes (codex): one TIMESTAMP-axis run in the first new scenario.
- Multi-part durations, month-end clamping, custom granularities — rejected (codex): the witness is a windowed `count(*)` rendered by the same trailing-window kernel as the measure it judges, so no new date arithmetic is introduced.
- Forward and nested shifts (codex): a scenario for each.
- Other transforms reaching the own-cells path (codex): probed (Context); `change_pct` and a rank under a shift get scenarios.
- A named-population run including E, full-response and `row_sources` comparison across frame starts (codex): folded into the scenarios.
- The DEV-2527 test must stay an XFAIL, not merely fail (codex): task 3.2.

## Risks / Trade-offs

- [Witness planning recursion: the cells of a shifted windowed producer are planned with a windowed witness, itself a windowed aggregate] → the witness is home-local to the cells' dataset, as the row supply already plans it today; a test with the inferred form covers it.
- [SQL goldens of shifted windowed spine shapes change] → each changed golden is shown to the user before it is re-blessed.
- [Values change for shifted windowed shapes that read slack cells today] → intended (decision 3); pinned by the outer-rank scenario.
