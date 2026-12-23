## Why

The MCP tool list costs 80.8k characters (about 20k tokens) on SLayer 2.5.0, and about 18.5k of that is schema
noise no agent reads: Pydantic titles, null wrappers, null defaults, 28 identical output schemas. Removing it
first, with no rewording, keeps the saving attributable before the per-flavour rewrite. Making the size a measured,
budgeted quantity keeps it from growing back.

## What Changes

- Every tool's listed input schema is compacted by one generic transform: no `title` keywords; a parameter whose
  default is null lists neither the default nor a null branch; no `additionalProperties: true`.
  `additionalProperties: false` stays, and null branches that carry meaning (null clears a value, or opens a
  `date_range` bound) stay.
- **BREAKING (MCP clients):** tools advertise no `outputSchema`, and results carry no `structuredContent`, only the
  text content they already carry.
- `inspect.entity_type`, every `format` parameter and `search.kinds` advertise their values as `enum`s, while the
  server still accepts the deprecated and differently cased spellings it accepts today.
- The internal `population_inferred` and `load_warning` fields and the `CustomGranularity` class docstring are no
  longer advertised. Input carrying the fields is still accepted.
- A dev script, `scripts/mcp_surface_report.py`, prints chars and estimated tokens per tool, per tool group and in
  total, for the surface `slayer mcp` would serve under any of its tool-config flags. Those flags get one shared
  registration that `slayer mcp`, `slayer serve` and the report all use.
- A CI test holds the total surface under a budget, replacing the single `query`-schema budget.
- No tool description, parameter description or help text is reworded.

## Capabilities

### New Capabilities

### Modified Capabilities
- `mcp/tool-surface`: adds the schema-compaction, enum, hidden-internals, no-output-schema, total-budget and
  surface-report requirements, and removes "Tool output schemas stay the wrapped result string".

## Impact

- `slayer/mcp/server.py` (registrar: compaction, `structured_output=False`, enums); a new compaction module in
  `slayer/mcp/`.
- `slayer/cli.py`: the shared tool-config flag registration and mapping, used by `mcp` and `serve`. Flags, help text
  and env vars are unchanged.
- `slayer/core/query.py`, `slayer/core/models.py`, `slayer/core/granularity.py`: schema-hiding hooks, which also
  apply to the REST OpenAPI schema.
- `scripts/mcp_surface_report.py` (new) and `scripts/gen_mcp_reference.py`, which share one tool-group table.
- `tests/test_mcp_surface_budget.py`, `tests/test_mcp_tool_metadata.py` and other tests reading the listed schema
  shape.
- MCP clients that read `structuredContent` or `outputSchema` must read the text content instead.
