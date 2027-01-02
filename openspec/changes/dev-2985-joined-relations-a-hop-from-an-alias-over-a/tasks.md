## 1. Failing tests (pr-tests)

Every test that executes SQL runs on SQLite and DuckDB (in-process engines: unit tests, not `integration`). Seed and
builders: `tests/_conditioned_fixtures.py`. Each scenario asserts the literal rows of the spec delta and that the same
query returns them when `tier_at_sale` reaches the table `tier_history`.

- [x] 1.1 New `tests/test_joined_alias_into_query_backed.py`, one test per scenario of `queries/joined-relations` ›
  *References into a joined relation* added by this change: a path into a query-backed dataset (stored without
  fields, and saved through the engine), a filter, a path past it, an interval relationship, an aggregation, a
  relationship the query-backed dataset declares, through a raw-row stage, the joined query stored as a query-backed
  dataset. Verify each fails today with the error the issue quotes.
- [x] 1.2 *A query-backed dataset no reference walks*: the SQL reads `tier_history` nowhere and the response has no
  warning, with a sound and with a broken `tier_qb`; walking the broken one raises its own error. Verify the first
  half passes today and the last assertion fails today.
- [x] 1.3 *A path no relationship continues*: the four refusals, each asserted by its text and by holding no
  `__slayer_`. Verify the dimension and filter forms fail today (they name `__slayer_joined_0`).
- [x] 1.4 *An unnest operand…*: the two new scenarios. Verify they fail today with `JoinedRelationError`.
- [x] 1.5 A joined stage whose planning needs two splice rounds (two query-backed datasets, the second reached
  through the first) emits each relation and alias stage once, under the names a one-round plan mints.
- [x] 1.6 Shared Tier-1 suite `tests/integration/_conditioned_suite.py`: register a query-backed `tier_qb` and a
  dataset over the `orders` table declaring `tier_at_sale` to it (plain and interval) in `suite_datasets`, add one
  check (dimension, filter, interval) and call it from every database file that calls `check_tiers`.
- [x] 1.7 Find existing tests that pin the old behaviour (the refusal text naming the minted relation for a hop past
  an alias; `tests/fixtures/joined_refusal_wording_accepted.json`). List each file and the change it needs, and ask
  for approval before aligning any.

## 2. Implementation (pr-implement)

- [ ] 2.1 `joined_population` and `_Builder` take the build's universe and read every operand, `unnest` hop and alias
  edge from it (design decision 5); verify by 1.1 and 1.4.
- [ ] 2.2 `_StagePlanner`: the joined relation is built inside each attempt, observed, attempt-local, and committed
  on convergence; `_carry` re-plans through the same path (decisions 3, 4, 6); verify by 1.1, 1.2, 1.5 and the
  existing joined-relation suites.
- [ ] 2.3 The unresolvable-hop refusal names the alias (decision 7); verify by 1.3 and
  `tests/test_joined_refusal_wording.py`.
- [ ] 2.4 Docs: `docs/concepts/cross-dataset-queries.md` › *Past an alias of a joined population*, one sentence that
  the path may cross a query-backed dataset; verify the page builds and is in the `zensical.toml` nav already.
- [ ] 2.5 Gates: the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the
  baseline, `poetry run la-arch-check`.
