## Context

See proposal.md for motivation. The current state, after DEV-2524:

- `query_engine._inferred_rows` gives an inferred stage a **provisional host** (`inference.provisional_host`): its dimension anchor's first listed dataset, else the first dataset a metric, then a filter, names.
- `plan._StagePlanner._attempt` binds the stage's dimensions and metrics under that host (`elaborate.typing_bind`), computes the row plan (`compile/row_supply.row_plan`), and when the plan's host differs, re-roots the stage (`_reroot`, `_spliced_reroot`) and binds it in full under the new host.
- `row_plan` moves the host in three cases: one unrestricted branch that is one home's own cells (`_own_cells`: host = that home, planned straight from it); no dimensions (`_unit_plan`: the first supplying home, sorted); several branches and no single anchor (`_supplied_host`).
- Aggregation interiors, their `FILTER`, `partition_by` and parameters already bind in the aggregation's own frame (`binding._bind_agg_call`). Every other query reference is routed from the host in one place, `binding._anchored_parts`.
- `population/home_reading.home_read` reads a bound key at a home: recursive over the key, an aggregate's interior left in its own frame.

Probed on DuckDB at `063dab62c`, with `_own_cells` forced off so every inferred stage stays at its provisional host:

- Every case of `tests/test_dev2524_row_plan_host.py` returns today's rows, except `host_dependent_filter`, which is refused as ambiguous from `regions`.
- The SQL is the general supplied form (`_base_host`, `_keys`, `_base`, `_cm_*`) where today a single-home query is one `SELECT … GROUP BY`.
- With two parallel relationships `orders.customer` / `orders.buyer`, `count(orders.customer.*)` by `orders.order_id` runs and returns the values in the delta spec; today it fails.
- The association warning prints `order_id` where today it prints `orders.order_id`.

Principles that apply: semantics Axioms 2.5, 2.9, 12.2–12.4, 14, Principle 1, Laws 6, 7, 8, 10; engine P1, P3, P5, P9; system P4.

## Goals / Non-Goals

**Goals:**

- One host rule, read from dimensions and named datasets; one bind per planning attempt.
- Today's SQL for every single-home query, produced by a lowering inside compile.
- The same rows, values, column names, `row_sources`, reported population and stage schema for every query that runs today; warnings name a dimension as the query writes it.

**Non-Goals:**

- Changing the row supply rule or any axiom.
- Product-anchor work (DEV-2540, DEV-2542).
- A general post-planning fusion pass over planned relations.
- An arc42 or `.c4` edit.

## Decisions

1. **Rows follow the axioms, not the issue comment's expected values.** The comment on the issue expects `{1: 1, 2: 1, 3: 1, 4: 0, 5: 1, 6: 0}` for `count(orders.tier_at_sale.*)` by `orders.id`, which is the result under `population="orders"`. Axiom 12.3, Law 8 and `queries/population` › *A dimension value no metric reaches is not a row* give the home's cells: orders 4 and 6 are not rows. The pinned test's expected values are corrected to the row supply's. (user)

2. **The lowering emits from the home.** After the one bind, when the row plan is one unrestricted branch that is one home's own cells with no witness, compile builds the statement over that home's rows and re-reads each bound key there. Weighed against fusing `cells ⟕ producer` into the producer after planning: that needs a structural-equivalence pass over planned relations that does not exist, and it would change most single-home goldens. (user)

3. **`tests/test_dev2524_row_plan_host.py` is aligned.** `_assert_one_plan` asserts one bind and one row plan per stage. The two `…_under_the_provisional_and_the_final_host` tests keep their cases and queries and are renamed. `test_a_typing_bind_failure_propagates` keeps its assertion and is renamed. `test_the_supply_rule_over_bound_keys` and `SHAPES` are untouched. The docstring and the `CASES` comment are reworded. (user)

4. **The host rule is today's provisional host.** The dimension anchor's first listed dataset (a linkage is listed by its reader); with no dimensions, the first stored dataset a metric names, then a filter, else the first sibling stage they name. A stored inferred stage is hosted at its pin. Weighed: sorting the named datasets for the unit. Not taken: the emission base, not the host, fixes the SQL. (default)

5. **The row plan picks an emission base.** `RowPlan.host` becomes the dataset the statement is emitted from: the home for a one-branch own-cells supply; the first supplying home, sorted, for the unit; today's choice for several branches with no single anchor. The bound host is the same in all three. (default)

6. **A reference the host cannot route is bound anchored, its error deferred.** At `binding._anchored_parts`, an ambiguous route from the host yields a key carrying the reference's anchored spelling and the routing error. The error is raised when the host's own rows are read: its cells are supplied, or an aggregation is homed on it. The rule is position-independent: field filters, order keys, computed dimensions, query-window keys, ranking keys, fill values. Each home reads the reference through its aggregation's frame. From Principle 1 and Axiom 14; refusing it would break `host_dependent_filter`, which runs today. (default; widened from filters and order keys by codex)

7. **The at-home re-reading is one recursive mapping over every `ValueKey` kind**, with explicit frame boundaries: an aggregate's interior stays in its own frame, and only its grain is read through the home. It is the reader rule the supply's cells already use. (codex)

8. **The lowering is total over today's straight-from-home shapes; the general supplied form is a fail-safe only.** A key that cannot be re-read at the home makes compile emit the general form, which is the row supply rule itself: never an error, never a changed value. A query that runs today and reaches the fail-safe is a defect; the parity suite asserts the lowered path was taken for every case in it. (default; the assertion from codex)

9. **Only `_anchored_parts` routes from the host at bind time.** Aggregation interiors, `FILTER`, `partition_by` and parameters bind in the aggregation's frame. The operand-grain, temporal-axis and ranking-key checks judge a key where the statement is emitted, so they run there, on the one bound query. No second bind is kept for any construct. (codex: the enumeration folded; rejected (codex): "retain a second bind for any construct whose key depends on the host", which contradicts the issue's first acceptance line)

10. **Rejected (codex): "refuse, or keep the old path, when a key cannot be lowered".** The general form is correct by construction; refusing would turn a slower query into an error. (rejected (codex))

11. **Rejected (codex): "the linkage host is not its reader".** `StageAnchor` lists a linkage factor by its reader, so the anchor's first listed dataset is the reader. The plan's wording is the first listed dataset, and a test covers a reader that is not alphabetically first among its linkage's datasets. (rejected (codex); the test folded)

12. **The parity matrix covers every bind-time surface** (codex): computed dimensions and dimension aliases in filters, saved metrics, aggregate `FILTER`, measure-typed filters, `partition_by`, ranking and order keys, query windows and windowed columns under a query zone, transforms and fills, query extensions and variables, a sibling-stage population, a spliced stored inferred stage, a spine query, and raw-row carry. Each case asserts rows, values, warnings, column names, stage schema and `row_sources` against values captured on `main` before the change, a warning's dimensions respelled as the query writes them (decision 14), and that the stage bound once. (codex)

13. **Golden SQL diffs need the user's sign-off one by one.** No golden changes for a single-home query. Any diff is shown with its equivalence and weight argument; none is re-blessed without sign-off. A diff that changes meaning is a defect. (default)

14. **Messages name a dimension as written.** The association warning and the unresolvable-dimension error print `orders.order_id` whichever dataset hosts the query or emits its statement; a warning that prints a bare `region` today prints `customers.region`. (user)

15. **Renames go through `trmv:rename-move`.** `inference.provisional_host`, `StageAnchor.provisional` and `RowPlan.host` are renamed to say what they are (the host; the emission base). (default)

16. **No arc42 or `.c4` edit.** Axiom 2.9 and Law 6 already state what the change implements. If `la-arch-check` asks for one, it is put to the user as its own approval. (default)

17. **The pinned DEV-2738 test.** `tests/test_conditioned_relationships.py::TestPositions::test_a_measure_homed_across_one_of_two_bindings_infers_its_population` is not on this branch. When it arrives through `main`, its `xfail` marker is dropped and its expected values corrected per decision 1 (orders 4 and 6 absent, plus a NULL row if the fixture has a tier version no order matches; probe it). If DEV-2738 has not merged when this change is implemented, the DEV-2738 session is told the expectation is wrong, and the task stays open. (user)

## Risks / Trade-offs

- [A key re-read at the home differs from the key a bind under the home produced: another identity, column name or warning] → the parity matrix (decision 12) compares against values captured on `main`; the full golden suite must stay byte-identical for single-home queries.
- [A shape today's rule plans straight falls to the general form] → the parity suite asserts the lowered path; a miss is a defect to fix in the re-reading, not to accept.
- [The deferred routing error is never raised where the host's rows are read] → the scenario *The same filter is refused when the anchor's rows are read*, and one negative test per reference position.
- [A stored inferred stage spliced under its pin behaved differently after its re-root] → a spliced stored stage is a parity case; `_spliced_reroot` is removed only with that case green.
- [The memories resolver roots a rootless query at the provisional host] → it reads the same rule under its new name; its tests are in the local scope.
- [`main` moves under DEV-2738 while this is in flight] → merge `origin/main` at the start of each stage; decision 17 covers the test.
