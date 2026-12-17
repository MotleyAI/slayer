## 1. Tests

- [x] 1.1 Add the issue's query plus `max(customers.tier)` as an `@example` on `test_a_generated_query_round_trips`; verify it fails with the `AssertionError` before the fix
- [x] 1.2 Add a shop catalog on SQLite beside the DuckDB one (`file_provider("sqlite", …)`) and run every test below on both; verify both backends collect
- [x] 1.3 Test each scenario of "An alias may equal another entry's field name" natively: exact result keys, the two columns' values, and rows equal to the twin query with the alias `r`; verify scenarios 1–4 fail before the fix
- [x] 1.4 Test the same shapes after a SLayer SQL round trip (`round_trip_problem` is `None`) and scenario 5 through `execute_slayer_sql` (columns `status`, `status_1`); verify they fail before the fix
- [x] 1.5 Test the named-stage scenario: `NameCollisionError` naming both entries; verify it fails with the `AssertionError` before the fix (the probe in design.md's Context used the single-metric query, which is refused correctly today)
- [x] 1.6 Probe each caller of the producer builder with a colliding name or a twice-spelled value (order key the query does not return, `cumsum` plus a second dataset's aggregate, spine rows, operand cells, an outer re-aggregation) and add a twin test for each reachable shape; record in the test's id which already pass before the fix

## 2. Implementation

- [x] 2.1 Make the producer builder assign every grain name itself: declared names claim in grain order, a later collision is suffixed, synthesized names come after (design Decision 6); verify 1.1, 1.3 and 1.4 pass
- [x] 2.2 Drop a repeated grain key once at the builder's entry so the returned key order matches the emitted columns (Decision 7); verify the twice-spelled tests pass
- [x] 2.3 Remove the builder's distinct-names assert; verify no test relies on it
- [x] 2.4 Make every reader of a producer's grain column by name read the builder-assigned name (Decision 8), and fix any by-name lookup over a consumer's declared names the twin tests expose (Decision 9); verify the tests of 1.6 pass

## 3. Gates

- [ ] 3.1 Run the local test scope (`la-affected-tests --base main` plus the SQL goldens); verify no golden SQL changed
- [x] 3.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check`; verify all pass
- [x] 3.3 Run `openspec validate dev-2703-slayer-sql-two-output-columns-with-the-same --strict`; verify it passes
