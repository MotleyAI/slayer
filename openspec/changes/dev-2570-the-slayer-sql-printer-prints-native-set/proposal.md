## Why

The SLayer SQL printer (`slayer.lang.to_slayer_sql`) refuses every stage list holding a native set query, the largest
family the round-trip harvest still reports (DEV-2952). The converter has no reading under which a set operation's
input is an existing stage, so no printed text could convert back to the same stages.

## What Changes

- The printer writes a stage list holding set queries as one statement: every stage a CTE, a set query as
  `SELECT * FROM <input>` operands joined by `UNION`, `INTERSECT` or `EXCEPT` (with `ALL`), then `ORDER BY`, `LIMIT`
  and `OFFSET`; a final set query's `name` as the trailing setting `WITH (name = '…')`.
- The converter reads, in every statement: a set operand that reads the whole of one stage as that stage; a chain of
  one operator as one set query over all its operands; a CTE whose body is a set operation as a set query stage named
  by the CTE; the setting `name` after a set operation.
- A statement of those shapes converts to fewer stages than before, with the same rows. A dataset saved earlier from
  such a statement gets the existing "stored statement converts to a different query" warning until it is saved again.
- `lang/printer` names no query the printer refuses: the set query was the last, once DEV-2961 prints every fill.
- On a SQL-flavour MCP server a dataset backed by a set query is shown as a statement, and the fallback that
  showed a query the printer refused as JSON is removed.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `lang/printer`: set queries print and round-trip; no refusal is left.
- `lang/set-operations`: a set operation converts to a native set query over the stages it names.
- `mcp/flavours`: every stored query with no stored text is shown as a statement; no fallback to JSON.

## Impact

- `slayer/lang/printer.py`, `slayer/lang/lower.py`, `slayer/engine/slayer_sql.py` (`printed_statement`),
  `slayer/inspect/learnings.py`.
- Tests: `tests/test_slayer_sql_printer.py`, `tests/test_slayer_sql_round_trip.py`, `tests/test_set_query.py`,
  `tests/test_slayer_sql_set_operations.py`, `tests/test_mcp_stored_query_printing.py`, and goldens pinning the SQL
  emitted for a set-operation statement over CTEs.
- Merges after DEV-2841 and DEV-2961 (both block it in Linear): the first modifies the same `lang/printer`
  requirements, the second removes the printer's other refusal, which the removed fallback still serves.
