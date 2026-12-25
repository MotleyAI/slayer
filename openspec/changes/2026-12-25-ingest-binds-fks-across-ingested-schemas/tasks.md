## 1. Tests

- [x] 1.1 `tests/test_ingest_newcomer_postgres.py::TestCrossSchemaForeignKeys` on a throwaway Postgres.

## 2. Implementation

- [x] 2.1 Bind cross-schema FKs to objects of the pass's other schemas; collect skipped FKs.
- [x] 2.2 Report them through the scan report, the idempotent result, the CLI and MCP renderers.
- [x] 2.3 Docs.
