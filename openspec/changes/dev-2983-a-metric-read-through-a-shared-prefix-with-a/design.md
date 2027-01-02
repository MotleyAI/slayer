## Context

See proposal.md for the symptom. `_back_then_forward` (`slayer/engine/population/home_reading.py`, called from
`_read_through_frame`) builds the home's path to a reference: the source's path walked back, then the source anchor's
route to the reference, minus their shared prefix. A guard, `_back_to_one`, truncates the cancellation at the first
shared relationship whose reverse is not provably to-one (decision 12 of the archived change
`2026-12-11-dev-2618-join-paths-a-joined-datasets-aggregate`). It ties two separate things together: which row
supplies the value, and whether a source-anchor row lies behind the home row. A reference whose route passes through
the home skips the guard, so on `main` one filter is read two ways:

| Probe on `main` (f9d5479) | Result |
| -- | -- |
| `tests/_dev1853_fixtures.py` `parallel_engine(named=True)`: `sum(orders.billing_customer.spend)`, filter `orders.billing_customer.tier = 'gold'` (home `customers`, through the home) | 160: counts Cara, gold, billed for no order |
| Same filter, `sum(orders.billing_customer.regions.pop)` (home `regions`, short of the home) | 100: excludes Cara's South |

Principles that apply: semantics Principle 1 (`a.b.a ≡ a`, no to-one qualifier), Axioms 2.9, 6, 7, 14, 16, Law 5;
engine Principles 1 and 3. None contradicts the rule below, so no arc42 or `.c4` file changes.

Probe of the rule (the two guard lines of `_back_then_forward` deleted, then reverted): the issue's repro gives the
expected values under all three roots; the full non-integration suite (99,936 passed) fails only
`tests/test_dev1853_pushdown.py::TestNamedEdgeTargetPathPushesDown::test_filter_sharing_the_named_edge_prefix_binds_to_the_chain`
(100 → 300) because of it. Case B of the repro then carries `read_path_changed` and no `associated` warning.

## Goals / Non-Goals

**Goals:**

- One rule for every read of a reference by a home: the row on the home's own path. No cardinality test and no
  existence test in the read path, so the value cannot depend on the root.

**Non-Goals:**

- A route written differently from the source's path but path-identical to it (Axiom 3.4) does not cancel, as today.
- No new notice for results that differ from 2.7.0 (decision 4).
- The joined-relation rule that a dataset read through an alias holds only the rows the relation reaches (Axiom 16,
  `_alias_matched`) is untouched.

## Decisions

1. **Filter reads carry no "reached by the source anchor" test.** Options weighed, on the repro plus a customer `c2`
   (core plan 7, charge −7, no status row), population `statuses`:

   | Rule | Filter `core`: cancelled / value | Grouped `core`: cancelled / value | Pinned test |
   | -- | -- | -- | -- |
   | The issue's: test only when the cancellation stops short of the home | −60 / 67 | −67 / 67 | 100 |
   | Test on every filter read whose cancelled prefix fans backwards | −60 / 60 | −67 / 67 | 100 |
   | No test | −67 / 67 | −67 / 67 | 300 |

   Taken: no test. It is the only rule under which Law 5 and Axiom 6 hold on unreached rows, and it is what
   through-home filter reads already do. It replaces the issue's proposed filter conjunct, the typed hand-off to
   `_home_filters`, the Principle 1 clause, and the acceptance line that the pinned test stays green. (user)
2. **Align `test_filter_sharing_the_named_edge_prefix_binds_to_the_chain`**: expected `rp` 100.0 → 300.0, comment
   reworded to say each region counts once when one of its customers is gold (Alice in North, Cara in South). (user)
3. **Fix the `docs/concepts/time.md` `whole_periods_only` example in this change.** It asks for `this year` by month,
   which has no whole month in January, so `tests/test_doc_examples_without_population.py` fails on `main`. Options
   weighed: fix here, a separate issue, leave it. Taken: fix here, range `["last 6 months", "this month"]`. (user)
4. **No new notice for results that change against 2.7.0.** `read_path_changed` already announces the newly cancelled
   reads (it compares against the full back-read or the home's own route); computing a second "former path" would
   keep the truncation alive. (default)
5. **New tests go in files that already enforce Principle 1, Law 5 and Axiom 16**, so no arc42 status tag changes.
   (default)
6. **No arc42 or `.c4` edit.** Principle 1 as written states the rule. (default)
7. **The three-hop case also runs under `to_many_handling: "error"`**, where today it is refused as associated. The
   deprecated `"broadcast"` mode is not added. (codex)
8. **One joined-relation regression**: a home past an alias, a filter on that alias's field, and an alias row the
   joined relation does not reach stays excluded. Its hop fans backwards, so it is the relationship kind the old guard
   applied to. (codex)
9. **The requirement says the prefix is compared "position by position from the source anchor".** (codex)
10. rejected (codex): `docs/upgrading/2.0.md` "by its only to-one path" (lines 318, 371) describes how a dataset
    reaches a reference's anchor, which this change does not touch.
11. rejected (codex): shared-prefix tests for conditioned relationships, list children, composites, inherited stage
    edges and the spine. The comparison is by relationship and orientation whatever the kind, and the probe run
    passed every existing test for them.
12. rejected (codex): tests for path-identical routes and written revisits. The first is a non-goal above; the second
    is covered by `tests/test_written_route_revisits.py`, which passed under the probe.

## Risks / Trade-offs

- [Results change for a filter read through a fanning shared prefix short of the home] → `read_path_changed` names the
  reference, the path taken and the former path; the proposal marks it BREAKING for the release notes.
- [A relationship kind the probe's suite does not cover with a fanning shared prefix] → the comparison does not look
  at the kind; decision 8 adds the one kind where the old guard applied.
