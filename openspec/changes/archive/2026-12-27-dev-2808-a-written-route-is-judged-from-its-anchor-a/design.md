## Context

The walker (`slayer/core/relationship_walker.py` `_walk`) refuses a hop onto a dataset already on the path, counting
from the walk's root. For a query reference the root is the reading dataset, so the verdict depends on the population
and on the inferred leg (`via`) the user never wrote. `follow` already walks composed paths with revisits as separate
occurrences, and the rest of the engine (keys, join aliases, homes) identifies an occurrence by its path, so nothing
downstream needs the refusal for a query path.

Structural cause: one flag, `_walk(revisits=...)`, means both "the tokens are already canonical" and "do not judge
revisits", so a spelled query path cannot be walked with its spelling checks and without the judgement. The judgement
belongs to the frame kind (definition vs query), not to the walk.

Principles that apply: `architecture/semantics.arc42.md` Axiom 1, Axiom 2.4, Principle 1 (edited below), Axiom 5
(partition keys), Law 4 (position parity); `architecture/system.arc42.md` §3.11 (fail at save time — definitions
keep it), §3.17 (errors speak the query's language); `architecture/python.core.arc42.md` principles 5 and 6;
`architecture/python.engine.arc42.md` principle 7. No new capability: the deltas attach to `queries` and `models`,
both already in `cross_cutting_specs`.

Probes run at planning (SQLite, payer seed of the `queries/references` delta), with the refusal switched off in the
walker: every row in the delta's scenarios marked *probed* below was observed; the rest are derived and must be
confirmed against the twin dataset or a hand-written SQL oracle when the tests are written.

- Probed: the issue query under `orders` / inferred / `twin`; the two-dimension sibling rows; the spelled-in-full
  route; Q6 (with and without `count(customers.*)`), R3, R4, R6 (`PartitionKeyError` on `orders` and on `twin`);
  `sum(customers.regions.customers.spend)` emitting `SUM(customers.spend) FROM customers`; the ambiguous-anchor
  refusal and its suggested spellings; `customers.orders.customers.customer_id` from `customers`.
- Derived, not probed: `count(orders.customers.orders.*)`; the saved metric over a returning route; the
  `returning_reference` spellings; the role-chain rows on the `last_order` schema of
  `tests/test_dev2074_frame_local_revisit.py`.

## Goals / Non-Goals

**Goals:**

- One rule for query paths: taken as written, never judged, whatever the population, the leg or the position.
- The revisit judgement is an explicit property of each walker call, chosen by frame kind.
- A notice where the own-row spelling is a plausible intended meaning.

**Non-Goals:**

- Definitions: `slayer/engine/field_dependency.py`, `slayer/sql/field_expansion.py`,
  `slayer/engine/reference_closure.py`, `slayer/engine/param_binding.py` (default cancellation) keep judging, with
  today's errors.
- Dataset-filter and query-backed dependency cycles (DEV-2805's subject).
- GraphQL's own refusal of revisiting selections (`graphql/requests` › Paths that revisit a dataset are refused).
- `slayer/engine/population/anchors.py` route search.

## Decisions

1. **Revisits inside a written route.** Options: keep refused (the issue's baseline); allow a return over a
   different relationship and refuse an immediate there-and-back; never judge a query path. Taken: **never judge**.
   It is the only option where the verdict depends on the path alone: under either other option
   `customers.orders.payer_id` runs while the same joins spelled `orders.customers.orders.payer_id` are refused, and
   the ambiguous-anchor error keeps suggesting a refused spelling. (user)
2. **Scope extension.** The issue's rule D exempted only the junction between the inferred leg and the written
   route; this change drops the judgement for every query path. (user, via decision 1)
3. **Notice trigger.** Options: a there-and-back over one relationship only; every return to a dataset on the path.
   Taken: **there-and-back only** — a role chain cannot be a mistyped own-row read, and a notice that is wrong every
   time it fires gets ignored. (user)
4. **`architecture/semantics.arc42.md` Axiom 1**, replacing the sentence "Revisits are **frame-local**: each spelled
   path — … — is judged alone; composing a definition onto a path is never a revisit (…).": "Revisits are
   **frame-local**: each definition (column, filter or saved measure) is judged alone, from its declaring dataset;
   composing a definition onto a path is never a revisit (from root `a`, `b.d` with `d ≔ a.x` reads a second `a`). A
   query path is never judged: it is taken as written (Principle 1)." (user, approved wording)
5. **Axiom 2.4**, replacing "Only definition defaults cancel — a revisiting query path is refused (its anchor is no
   revisit, Principle 1), a revisiting `DatasetField.sql` likewise.": "Only definition defaults cancel — a revisiting
   query path is taken as written (Principle 1), a revisiting `DatasetField.sql` refused (Axiom 1)." (user, approved
   wording)
6. **Principle 1**, replacing "a written route is taken as written.": "a written route is taken as written, each
   dataset it returns to a separate occurrence." plus the tag
   `[enforced: test:tests/test_written_route_revisits.py]`. (user, approved wording)
7. **Existing tests pinning a query-typed refusal are aligned**, each as listed in `tasks.md` §2. (user)
8. **R6 stays refused, R4 has a `(4, NULL)` row.** Read from `orders`, `customers.orders.payer_id` is the sibling
   orders' payer, which the grain `orders.order_id` does not determine (Axiom 5), so it is no partition key; the
   twin refuses alike. In R4 the population reads the filter over sibling orders and the aggregation's home reads it
   on its own row (`a.b.a ≡ a`, Principle 1). (default)
9. **The notice** is permanent, of kind `returning_reference`, once per reference per query, absent on aggregation
   sources. Message: "`<reference>` goes from '<a>' to '<b>' and back over the same relationship; `<spelling>` reads
   the '<a>' row it started from." (default)
10. **The flat-spelling hint keeps its wording**: it fires where a walk fails, which a query-typed return no longer
    does; a valid route wins over a flat name, as for any non-returning path. (default)
11. **OpenSpec scenario titles are identity keys**, so "The same chain typed in one frame is refused"
    (`models/column-definitions`) and "A query-typed revisit is refused" (`queries/semantics`) keep their titles
    while their bodies state that the query runs. (default)
12. **Bound query paths use the resolved lookup.** `binding.py` `_terminal_dataset_for_path` and the star partition
    key look up a bound path's terminal with `terminal_dataset`, which returns `None` on a revisit; they move to
    `resolved_terminal`. (codex)
13. **Saved-metric walks are query-frame walks.** `binding._anchored_saved_metric` and `bind_inputs._walk_dotted`
    walk unjudged; the metric's own formula stays judged. (codex)
14. **The notice is raised where the position is known**, not in `_anchored_parts`, which binds aggregation sources
    too. (codex)
15. **Warning plumbing.** `BindRecords.notices` widens beyond `ChangedReferenceWarning`; the new class joins
    `AnySlayerWarning`; the notice is deduplicated by reference, not by message text. (codex)
16. **Caller classification** (codex, amended): Codex would keep population inference and the memory resolver
    judged. Taken instead: a walk is judged iff it reads a definition; every walk that reads a query reference, or
    mirrors how binding reads one, is taken as written — otherwise an inferred query refuses a host the named
    population runs on. The table:

    | Call site | Frame | Revisits |
    | -- | -- | -- |
    | `binding._walk_relationship_chain` from `_resolve_anchored`, `_resolve_anchored_star`, `_anchored_saved_metric.host_path`; `_walk_prefix`, `_flat_spelling_refusal`, `_reject_opaque_elements` under them | query | as written |
    | `binding._walk_relationship_chain` from `_resolve_dotted`, `_resolve_dotted_star` (unanchored scope) | definition | judged |
    | `binding._anchored_saved_metric` (`walk_terminal` from the anchor) | query | as written |
    | `binding.py:1589` (`walk` of a route alone) | SLayer's route | simple by construction |
    | `binding._terminal_dataset_for_path`, star partition key (`:2076`) | bound path | resolved lookup |
    | `bind_inputs._walk_dotted` | query | as written |
    | `extensions.py:265`, `:271`, `:293` (`resolve_anchored_path`) | query | as written |
    | `population/inference.py` `_walk_to_one`, `item_blockers`, `:204`, `:1102`, `:1120` | query (mirrors binding) | as written |
    | `population/inference.py:1043` (`reached.route`) | SLayer's route | simple by construction |
    | `population/anchors.py:331`, `:459` | query (reference after its anchor) | as written |
    | `sql/naming.py:1054` | query (result-key route) | as written |
    | `memories/resolver._walk_relationship_path` | query-style entity reference | as written |
    | `engine/param_binding.py:403` and the cancelling walk | definition default | judged, unchanged |
    | `engine/field_dependency.py`, `sql/field_expansion.py`, `engine/reference_closure.py`, `engine/elaborate_env.py:1714`, `engine/dataset_reads.py`, `engine/statement_reads.py`, `storage/ossie_render.py`, `storage/declared_aggregations.py` | definition | judged, unchanged |

    A site whose frame turns out otherwise at implementation is a plan change: stop and ask.

## Risks / Trade-offs

- A mistyped `a.b.a.x` now returns sibling rows with a notice instead of failing → the notice names the own-row
  spelling.
- A handler removed as unreachable could still be reached by a definition walk → each removal is checked against
  the table above; definition frames keep theirs.
- PR #846 (DEV-2525) edits `binding.py` and `home_reading.py` and adds strict xfails for the junction repros → merge
  `origin/main` after it lands, before touching `binding.py` (see `tasks.md` §1).
