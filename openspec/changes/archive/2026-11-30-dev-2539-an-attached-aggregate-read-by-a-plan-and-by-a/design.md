## Context

See proposal.md › Why. A `RegroupAttachPlan` stores its producer's root relative to its reader: `None` for "the plan
reading me", a dataset name for "rooted elsewhere". Three readers each turn that into an absolute root by hand:

- `regroup_producer_identity` (`slayer/ir/planned.py`) keys on the relative spelling, so in the issue's query the
  status-partitioned `sum` is spelled `None` inside the `avg` producer (rooted at `orders`) and `"orders"` in the
  outer plan (rooted at `customers`) — two identities for one body, so planner interning
  (`_intern_producer` / `_minted`) and render-time sharing (`_gen_rendered_producers`) both miss.
- `SQLGenerator._producer_render_bundle` branches on `None` against a name.
- `plan_value_keys_by_root` (read by `statement_reads`) falls back to the enclosing root on `None`.

Every producer plan carries its own dataset (`render_source_dataset`); wherever the field names a dataset it equals
that dataset (survey over the producer suites).

Principles that apply: sql P10 (one composition primitive, structural identity), sql P3 (one naming authority — CTE
names unchanged in kind), sql P6 (CTE dependencies declared — a shared CTE keeps its reuse edges), sql P9 (fail
closed), sql P11 (one flat WITH), engine P4 (interning is the dedup mechanism), ir P1 (representation only).

## Goals / Non-Goals

**Goals:**
- One absolute producer root, derived from the producer plan, read by identity, render bundle and statement reads.
- A producer read from several plans renders as one CTE.

**Non-Goals:**
- Other duplicate CTE bodies — an aggregate spelled with and without its default grain, repeated `_base` / `_keys`
  stage bodies — are DEV-2541.
- Giving every producer plan its own canonical render bundle (Codex F1, rejected below).

## Decisions

1. **Duplicates with other causes go to a separate issue** (user). DEV-2541, child of DEV-2415, own empty worktree.
   Options weighed: separate issue / bring them in / leave untracked.
2. **Remove the relative root; derive it from the producer plan, read by all three readers** (default — structural
   fix). Rejected: dropping the root from the identity alone, which leaves two readers on the relative spelling.
3. **A derived `producer_root` property, not a stored absolute field** (default). A stored copy must agree with the
   plan by hand — the cause again.
4. **`RegroupAttachPlan` refuses a producer plan without its own dataset when built** (codex, F2). Fails at plan
   construction instead of at render or read analysis; no producer lacks one today.
5. **Producer identity = (kernel fingerprint, producer-plan fingerprint)** (default). The plan fingerprint already
   holds its own dataset and source relation.
6. **`_producer_render_bundle` is one rule** (default): `base = producer_plan.stage_bundle or bundle`; rendered over
   `base` as is when `base` is already rooted at `producer_root` and the kernel carries no association (a product
   bundle keeps its factors), else `base` rerooted at `producer_root`, an associated kernel also taking its numbered
   identified datasets. Probed across 2,475 producer, golden-SQL and CTE-dependency tests: no failures, no golden diff.
7. **Align the 61 existing test references in 20 files mechanically** (user): `producer_root_dataset == "X"` →
   `producer_root == "X"`; `is None` (host-rooted) → `== "<that test's host>"`; `is not None` → `!= "<host>"`; the
   constructor argument in `test_dev1871_alias_stability.py` dropped. Three tests that build a producer plan by
   hand (`test_dev1871_alias_stability.py`, `test_dev1838_transform_predicate_scope.py`,
   `test_dev2063_grain_guarantee.py`) give it a `render_source_dataset` named after its relation, as decision 4
   requires (user).
8. **Engine P4 clause** (user, approved wording): "A producer interns by its body alone, never by which plan reads
   it: one per statement. [enforced: test:tests/test_producer_cte_sharing.py]"
9. **Test file `tests/test_producer_cte_sharing.py`** (default — no issue number in code identifiers).
10. **Spec: ADDED requirement in `sql/statement-assembly`** rather than `skip_specs` (default): emitting a producer
    once is observable, the behaviour the issue names as expected.
11. **Spec wording narrowed to "one planned body over one set of rows"** (codex, F4). The approved P4 clause stays: a
    body over a stage's rows reads different rows, and DEV-2541's duplicates are different bodies.
12. **Rejected (codex, F1): a canonical render bundle on every producer plan.** A shared CTE renders under its first
    reader's bundle when the producer plan carries none. Over 2,113 producer, multi-stage, spine and golden tests the
    fix adds no case of one identity read under two effective bundles; the one existing case
    (`test_unrelated_datasets::test_one_entry_per_dataset_and_stage`, already on `main`) differs only in which reader
    population is listed as a referenced dataset, which the events producer never reads, and its values are correct.
13. **Rejected (codex, F3): resolving nested producer keys in each producer's own universe in `statement_reads`.**
    Over the same 2,113 tests every producer root is in the enclosing universe; with the root always the plan's own
    dataset the fallback is not taken.

## Risks / Trade-offs

- [A shared CTE renders under its first reader's bundle (decision 12)] → unchanged from today's host-rooted sharing;
  the new tests and the existing multi-stage suites run in `pr-implement`.
- [Golden SQL elsewhere may lose a duplicate CTE and renumber names] → re-run the golden suites; none differed in the
  probe.
