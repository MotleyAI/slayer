## MODIFIED Requirements

### Requirement: FK cycles ingest verbatim
Ingestion SHALL emit one join per FK constraint between two distinct objects ingested in the same pass, in one
schema or in two schemas of a multi-schema pass, whatever directed or undirected cycles the FK graph contains. A
cycle MUST NOT suppress, drop or re-key any join. Self-referencing FKs, and FKs to a schema outside the pass, emit
no join: the ingest result SHALL list each under `skipped_foreign_keys` with its table, columns, referred table and
a reason naming the remedy (add the schema to the scope; add an alias dataset for a self FK), and the CLI and MCP
ingest output SHALL print them.

#### Scenario: A 2-cycle keeps both FKs
- **WHEN** `transactions.coupon_usage_id → coupon_usages.id` and `coupon_usages.transaction_id →
  transactions.id` exist and the datasource is ingested
- **THEN** both joins are ingested, and every other FK join in the schema is ingested too

#### Scenario: A 3-cycle keeps every edge
- **WHEN** `employees → depts → offices → employees` FKs exist
- **THEN** all three joins are ingested and `employees.depts.offices.<field>` resolves

#### Scenario: Latest-child pointer keeps the main FK
- **WHEN** `orders.customer_id → customers.id` and `customers.last_order_id → orders.id` exist and a
  query rooted at `orders` selects `customer.name` (the edge name of the `customer_id` edge)
- **THEN** every order row carries the name of the customer its `customer_id` references

#### Scenario: An FK between two ingested schemas is a join
- **WHEN** `sales.orders.customer_id → crm.customers.id` exists and `sales,crm` are ingested in one pass
- **THEN** `orders` has a relationship to `customers` on `customer_id` = `id`

#### Scenario: An FK out of scope is reported
- **WHEN** only `sales` is ingested, and `sales.employees.manager_id → sales.employees.id` exists
- **THEN** `orders` has no relationship, and `skipped_foreign_keys` lists `sales.orders(customer_id) → crm.customers`
  with a reason naming `--schema`, and `sales.employees(manager_id)` as self-referential
