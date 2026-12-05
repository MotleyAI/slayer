## 1. Population inference reads the query's extensions

- [x] 1.1 Unit tests (generic fixture, not the demo) for every scenario of `queries/extensions` › An extension
      relationship takes part in population inference: tie refused (reason tie, both candidates) and resolved by
      naming either; extension edge makes a candidate the anchor; another stage's extension ignored; extension to a
      sibling stage; INNER extension still restricts. Verify they fail on `main`.
- [x] 1.2 `infer_rows` derives its dataset view through the binder's extension application (one code path, no
      re-loading). Verify 1.1 passes and the extensions, population and documented-queries suites stay green.

## 2. Demo extension

- [x] 2.1 Schema: `loyalty_accounts` and `promotions` in `JAFFLE_SCHEMA_SQL`; `LOAD_ORDER`, `TABLE_NAMES`,
      `DATE_FIELDS`, `DEMO_ENRICHMENT` (discount as a fraction with the percent format); `DEMO_SEED_RECIPE` = 2.
      Verify the eight-table-rebuild test.
- [x] 2.2 Deterministic seed statements per design decision 8, whole static statements or sqlglot builders. Verify the
      determinism test and the promotion-dates test at one and three years.
- [x] 2.3 `verify()` row counts and orphan checks for `customer_id`, `referrer_id`, `home_store_id`, `product_type`.
      Verify the zero-orphan test.
- [x] 2.4 Demo setup adds, when absent, the many-to-many `products → promotions` relationship and
      `customers.loyalty_tier = customer.tier`, after ingestion. Verify the jaffle ingestion integration tests (exact
      field and relationship sets, names `customer` / `referrer`, no home-store edge, survival of a second setup).
- [x] 2.5 Many-to-many unit test: accepted on save and in queries (`count(promotions.*)` by `products.name`), the
      cross-hop sum refused with `UnsafeRelationshipInputError`, and the Ossie export drops it with the exporter's
      lossy report.
- [x] 2.6 Bare documented references unchanged: the documented-queries suite green, plus the scenario's four queries.

## 3. Pins on the table set

- [x] 3.1 Repo-wide search for every listing of the demo's eight tables and every "8 datasets"/table count (docs,
      tests, examples, notebook outputs); update each. `docs/getting-started/cli.md` lists ten tables. Verify by
      re-running the search.
- [x] 3.2 Re-execute every notebook whose stored output lists the demo's datasets (at least `03_auto_ingest`,
      `08_mcp_introspect`, `09_lightning_talk`) and save the outputs.

## 4. Part 2 notebook

- [x] 4.1 After the shares cell in "Aggregate with aggregate": example A by `customers.id`, `products.sku`, asserting
      the row count equals the hand-SQL count of distinct (customer, sku) pairs in items.
- [x] 4.2 Example B by `orders.id`, `supplies.id` with no population, asserting the row set equals the hand-SQL
      (order, supply) pairs connected through items and products. Fails until DEV-2574 is on `main`; merge
      `origin/main` once it lands. If the run is too slow, stop and ask.
- [x] 4.3 Re-execute; every pre-existing cell's output is unchanged.

## 5. Part 3 notebook

- [x] 5.1 `docs/examples/18_first_principles/3_joins_nb.ipynb` with the part 1/2 preamble, in the post's order:
      join graph (tier by `loyalty_accounts.tier`, `count(orders.*)` by store, many-to-many refusal), homes (tax-rate
      sum with/without `count(items.*)` vs hand SQL; orders and tweets by `customers.loyalty_tier`; tier equal on the
      shared customers of populations `orders` and `tweets`), chasm trap (design decision 17; naive SQL, SLayer query,
      generated SQL), routes (`regions.name` vs `orders.stores.regions.name`), ambiguity cases 1–3 each with error and
      fix (design decisions 3–5). Every claim of DEV-2577 › Asserted claims is an `assert`.
- [x] 5.2 `NAV_EXEMPT` gains the notebook; verify `tests/test_docs_guards.py`.
- [x] 5.3 All three first-principles notebooks green in `tests/integration/test_notebooks.py`, outputs saved; part 1
      outputs unchanged.

## 6. Finish

- [x] 6.1 Lint, type-check ratchet and `la-arch-check` green.
- [x] 6.2 Post the notebook outputs DEV-2575's tables need (error texts, counts, generated SQL) as a comment on
      DEV-2575.
