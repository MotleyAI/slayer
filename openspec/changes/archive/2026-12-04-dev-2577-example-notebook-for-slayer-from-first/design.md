## Context

See proposal.md for motivation. The probe ran on a scratch 1-year demo extended as this change specifies, at `main`
`09a0c5a33`. Facts it established:

- Ingestion names the two FKs from `loyalty_accounts` to `customers` after their columns: `customer` (one-to-one,
  primary key = foreign key) and `referrer` (many-to-one). A single FK stays unnamed.
- A stored field `loyalty_accounts.tier` on `customers` is refused at save (`DerivedFieldAmbiguousError`): inside a row
  definition a path is explicit hops, and the hop to `loyalty_accounts` has two edges. `customer.tier` saves.
- The query dimension `loyalty_accounts.tier` read from `customers` resolves (its only to-one path is `customer`).
- `infer_rows` (`slayer/engine/population/inference.py`) builds its dataset view from storage alone; the binder applies
  `query.extensions` through `extend_datasets` (`slayer/engine/extensions.py`). With a query-scoped
  `loyalty_accounts.home_store → stores` edge, dimensions `customers.name`, `stores.name` tie `customers` and `orders`
  (2 hops each; `loyalty_accounts` is ambiguous towards `customers`), yet the real query is never refused.
- With that edge alone, a bare `stores.name` from `orders` is not refused: `orders.stores` is the sole Ossie path
  (semantics Axiom 1, Ossie precedence). Adding a query-scoped `orders → loyalty_accounts` edge gives
  `UnresolvableDimensionRelationshipError` listing three routes.
- Bare `customers.name` from `loyalty_accounts` raises `UnresolvableDimensionRelationshipError`; the spelled hop
  `loyalty_accounts.customers.name` raises `AmbiguousRelationshipPathError`.
- `count(items.*, partition_by=orders.id) * sum(supplies.cost, partition_by=supplies.id)` by `orders.id`, `supplies.id`
  without a population raises `PopulationInferenceError` until DEV-2574.

Principles that apply: system §3.4 (SQL built as sqlglot AST — seed statements are whole static statements or
sqlglot builders, never concatenated fragments), §3.6 (Pydantic, no dataclasses), §3.11 (fail at save time — the
`loyalty_tier` spelling is checked at save); semantics Axiom 1 (routing order, canonical paths) and Axiom 12.2 (the
dimension anchor; ties leave it undefined); engine principle 3 (storage consulted once — the inference view is
derived, not re-loaded); Ossie superset (Principle 4 — the many-to-many edge is a SLayer extension the Ossie export
reports as dropped).

## Goals / Non-Goals

**Goals:**
- One code path applies a query's extensions, for binding and for population inference alike.
- Every claim of the part-3 post, and part 2's two new combined-aggregate examples, is asserted by an executed notebook.

**Non-Goals:**
- No change to routing precedence, to the tie rule, or to how extensions bind.
- No Ossie-export support for many-to-many: it stays a reported drop.
- The demo gains no stored relationship for the home store; it exists only as a query-scoped relationship in examples.

## Decisions

1. The query-scoped relationship enters population inference, fixed in this change through the binder's own
   extension application. Options: fix here / separate issue / narrow the scenario. (user)
2. Part 2's second new example runs without a population; this change merges only after DEV-2574. Options: wait /
   `population: items` / `items` now and switch later. (user)
3. The two-relationships case shows both forms: the spelled hop (`AmbiguousRelationshipPathError`) and the bare
   reference (`UnresolvableDimensionRelationshipError`), then the fix `loyalty_accounts.referrer.name`. Extends the
   issue's single query. (user)
4. The equally-close tie is `customers` / `orders`, not `orders` / `loyalty_accounts`: the `referrer` edge makes
   `loyalty_accounts` ambiguous towards `customers`. The issue allows switching shapes. (default)
5. The two-routes case adds a second query-scoped edge `orders → loyalty_accounts` (`loyalty`, on `customer_id`,
   many-to-one): with the home-store edge alone Ossie precedence picks `orders.stores`. (default)
6. `customers.loyalty_tier` is `DatasetField(name="loyalty_tier", expression="customer.tier", datatype=String)` with a
   label and description, added by demo setup when absent, after the ingest that creates the edges. It is the only
   spelling that saves. (default)
7. Part 2's first new example lists `customers.id` and `products.sku` as dimensions: a partition key must be a query
   dimension (`PartitionKeyError` otherwise). (default)
8. Seeding: members are customers with an order whose `md5(id)` bucket is below 33; tier from a second md5 bucket;
   `joined_at` and `home_store_id` from the member's first order; a referrer for about a quarter of members, another
   customer chosen by md5 order; promotion dates derived from `MIN/MAX(orders.ordered_at)` before the date shift;
   `DEMO_SEED_RECIPE` = 2. (default; promotion dates (codex))
9. The many-to-many edge is unnamed, like every other demo edge. (default)
10. `NAV_EXEMPT` in `tests/test_docs_guards.py` gains the part-3 notebook. (default)
11. Inference reuses the binder's view construction, including sibling-stage targets, shadowing and aliases; a test
    covers an extension targeting a sibling stage. (codex)
12. INNER extension restrictions keep feeding inference as today; a test pins it. (codex)
13. `discount` is a fraction shown with the percent format, like `stores.tax_rate`. (codex)
14. The demo spec gains the added requirement on the loyalty programme and promotions. (codex)
15. One test rebuilds an eight-table demo database to ten tables; edit survival stays covered by the existing healing
    requirement. (codex, partly)
16. The `loyalty_tier` comparison across populations `orders` and `tweets` runs on their shared customers, asserted
    non-empty. (codex)
17. The chasm-trap customers are the five with the most tweets among those with orders, ties by id, read from the
    DuckDB; each is asserted to have both. (codex)
18. A repo-wide search for every listing of the demo's tables and every "8 datasets" drives the pin updates.
    (codex, partly)
19. Rejected (codex): "ingestion leaves the FK edges unnamed" — the probe shows parallel FKs are named `customer` and
    `referrer`.
20. Rejected (codex): a test failing on any remaining eight-dataset literal — brittle prose guard.

## Risks / Trade-offs

- [Existing queries with extensions may now be refused or anchored differently] → they now match what the binder
  reads; the documented-queries and extensions suites run in scope.
- [Part 2's second example returns ~1.5M rows at 3 years] → if the notebook run is too slow, stop and ask; never
  narrow the query on your own.
- [Blocked on DEV-2574] → its cell and assertions are written now and fail until it lands; merge `origin/main` when it
  does.
- [Part 1 and part 2 outputs must stay unchanged] → re-execute and diff the stored outputs; any change other than the
  new cells is a finding.
