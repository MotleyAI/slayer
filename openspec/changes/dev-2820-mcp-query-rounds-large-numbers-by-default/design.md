## Context

`SlayerResponse.to_markdown()` (`slayer/engine/query_engine.py`) renders each numeric cell whose column carries a
number format through `format_number` (`slayer/core/format.py`); MCP `query` markdown and `inspect`'s Data Profile
both call it, and the CLI table calls `formatted_rows()` directly. Every other cell already goes through the
codec's text form (`encode_text`). `results/value-encoding` already requires that text form on MCP markdown and the
CLI table; `cli/commands` › "Query table output applies number formats" contradicts it.

Structural cause: a lossy display format is the default rendering of an output an agent computes from. K/M
shortening is one instance; a `float` format without precision keeps 3 significant figures, `currency` at most 2
decimals after scaling. The fix makes the codec form the one default on every path and the display format an
explicit opt-in on surfaces people read.

Principles that apply: `system.arc42.md` §3.9 *One writer of result values* — every default cell comes from the
codec; the opt-in display text comes from `core.format`'s `format_number`, so no surface encodes a value itself.
§3.6 Pydantic v2 only. No arc42 or `.c4` edit; the deltas stay in the existing cross-cutting spec groups `results`
and `cli` (`architecture/index.yaml`).

## Goals / Non-Goals

**Goals:**
- MCP `query` markdown and `inspect`'s Data Profile carry exact values, identical to the csv cells.
- `slayer query` table output is exact by default; `--formatted` opts in to display formats, in table and JSON
  output.
- `SlayerResponse.to_markdown(*, formatted: bool = False)`: exact by default, today's rendering with `formatted=True`.

**Non-Goals:**
- An MCP opt-in for display formats.
- Dressing exact values with `$`, `%` or thousands separators.
- Changing how `--explain` behaves under `--format json`.
- Changing the MCP `format` field description or the `query` tool docstring.

## Decisions

1. Scope is every lossy display format, not only K/M: one bug class, one structural fix. (default)
2. An exact markdown cell is the codec text form, identical to the csv cell; the format stays in the attributes
   notes. Rejected: exact digits dressed with `$`, `%` and separators — a second value writer, float artifacts on
   percent ×100. (user)
3. No MCP opt-in; display formats stay only on surfaces people read. Rejected: an MCP `format="display"` — rounded
   values back into agents, a larger tool surface. (user)
4. Every default is exact, the CLI table included, as `results/value-encoding` already requires; the opt-in is
   `slayer query --formatted` plus `to_markdown(formatted=True)`. Rejected: carving the CLI table out of the spec
   as formatted by default — not explicit, and it keeps the trap for people. (user)
5. `--formatted --format json` is honoured: each formatted numeric cell becomes a JSON string of its display text,
   in the object and the positional (`--result-binding sql`) shapes. Rejected: refusing the combination (overrules
   an explicit request) and ignoring it with a warning. (user)
6. The MCP `format` description and the `query` tool docstring stay unchanged: nothing is rounded any more.
   (default)
7. Docs show exact values: every regenerated result table, the MCP reference examples; "Get exact numbers" becomes
   "Get rows as JSON" (no inbound anchor links); the "markdown rounds big numbers" bullet goes. (default)
8. The lightning-talk notebook keeps the exact default: it shows what an agent gets. (default)
9. `--explain` under `--format json` stays as is: out of scope. (default)
10. Names: the flag `--formatted`, the keyword `formatted`. (default)
11. No new capability: the deltas go into the existing `results/value-encoding` and `cli/commands`. (default)
12. `results/value-encoding` › "One encoding of each result value" is MODIFIED to hold unless the caller opts in to
    display formats, and its "Same value on every path" scenario to state no opt-in; the ADDED requirement defines
    the opt-in. (codex)
13. Scenarios and tests cover `--formatted` on the `--sql` form and in both JSON shapes. (codex)
14. Formatted columns holding a decimal, a very large integer, NaN / Infinity and NULL are covered on every path, as
    formatted-column cases of `tests/test_dev2172_value_codec.py::test_same_text_on_every_text_path` and its JSON
    twin. (codex)
15. Rejected (codex): refusing `--formatted --format json` — that is decision 5.
16. Rejected (codex): editing `system.arc42.md` §3.9 — the display formatter lives in `core.format`, so no surface
    encodes a value itself; the principle forbids per-surface encoding, which the opt-in does not do.
17. Rejected (codex): updating `docs/reference/python-client.md` and `rest-api.md` — neither mentions markdown
    number formatting or `to_markdown`.

## Risks / Trade-offs

- **BREAKING** for Python callers of `to_markdown()` and terminal users of `slayer query` who relied on the shortened
  look → `to_markdown(formatted=True)` and `--formatted` restore it.
- Docs result tables grow wider (`2731474.66` instead of `$2.73M`) → accepted: they show what an agent gets.
