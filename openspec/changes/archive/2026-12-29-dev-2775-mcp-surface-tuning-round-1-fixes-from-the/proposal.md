## Why

The first flavoured eval run of the SQL-flavour MCP surface (slayer-evals run `20261229-113128`, Haiku, tune split)
shows agents losing calls to errors that give no usable fix in SQL: list refusals and warnings that name the native
`<list>.value` spelling, `UNNEST` called as a function, a dotted date part answered with an unrelated guess. It also
shows results too large for the client to read and `search` hits padded with empty fields. This round fixes them in the
SQL flavour and adds the two switches the evals need for the function-list and capability-list ablations.

## What Changes

- A refusal or warning over a list field in a statement gives its fix as `CROSS JOIN UNNEST(<field>)` in `FROM`; the
  list refusals carry typed remedies, and the order-key refusal names the list field itself.
- A dotted name in a statement whose head is a field fails naming the field's fix by its type (a list: `UNNEST`; a time
  field: `date_trunc` / `date_part`), never a fuzzy guess over the whole dotted name; `FROM <relation>.<list field>`
  names the `UNNEST` form.
- `UNNEST(...)` called as a function fails pointing at the `FROM` item form, without the known-function list.
- MCP `search` hits leave out their null and empty fields.
- MCP `query` responses are capped at 20,000 characters even with an explicit limit, cut by whole rows with the
  truncation notice.
- `slayer mcp` and `slayer serve` take `--function-names/--no-function-names` and
  `--capability-list/--no-capability-list`, SQL flavour only.

## Capabilities

### New Capabilities

### Modified Capabilities
- `lang/entry-point`: a statement's list refusals and list warnings give the `UNNEST` fix.
- `lang/relations`: a dotted name headed by a field, and a list field read as a relation, name the field's fix.
- `lang/statements`: `UNNEST` called as a function is refused pointing at the `FROM` item.
- `mcp/response-row-cap`: the 20,000-character ceiling; an explicit limit is trusted for the row count only.
- `mcp/flavours`: the two ablation switches; the SQL flavour lists function names when `--function-names` is on.
- `mcp/tool-surface`: `search` hits without empty fields; the capability-list line in the SQL instructions.

## Impact

`slayer/engine/elaborate_env.py`, `slayer/engine/binding.py` (list refusals), `slayer/core/errors.py` (remedy kinds),
`slayer/lang/remedies.py`, `slayer/lang/scope.py`, `slayer/lang/lower.py`, `slayer/core/warnings.py`
(`ResponseTruncationWarning.total_rows`), `slayer/mcp/server.py`, `slayer/mcp/texts.py`, `slayer/cli.py`,
`slayer/api/server.py`, the surface-size report, `tests/test_law_errors_speak_query_language.py`, docs for the CLI flags
and the row cap. REST responses are unchanged.
