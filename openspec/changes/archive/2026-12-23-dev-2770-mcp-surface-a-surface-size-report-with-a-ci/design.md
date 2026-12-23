## Context

See proposal.md for the motivation. The baseline, measured on the full server before this change, is 80,827 chars:
Σ over the 28 tools of `len(description) + len(json.dumps(inputSchema)) + len(json.dumps(outputSchema))`, which is
the issue's 80.7k.

- SLayer runs on the official `mcp` SDK's `MCPServer` (mcp 2.x), not FastMCP. Every tool registers through
  `_tool_registrar` (`slayer/mcp/server.py`), which already enforces a title and four hints. The SDK builds
  `Tool.parameters` from the tool's Pydantic argument model and validates calls against that model, never against
  `parameters`. `parameters` is read by `list_tools`, by `_tool_input_schema` (which the Streamable HTTP transport
  uses to validate `Mcp-Param-*` headers) and by SLayer's `_refuse_undeclared`, which reads top-level property names.
- Null carries meaning on nodes without a null default: `edit_dataset.ai_context` / `meta`,
  `edit_datasource.time_zone` and `edit_semantic_model.ai_context` (null clears the value), and the `date_range`
  bounds (null makes the range one-sided). Null also carries meaning on `refine`'s `limit`, `offset`, `order`,
  `main_time_dimension` and `time_zone`: null clears the saved value, omission keeps it. Their schemas publish no
  null default, so their null branch is kept.
- `inspect` accepts the deprecated `entity_type` spellings `model` / `column` / `measure` with a deprecation warning,
  and normalises `format` with `.lower().strip()`.
- `raw_expression` is already hidden from the query schema by a model-level `json_schema_extra` hook in
  `slayer/core/query.py`, and `query`'s `conformance` already advertises an `enum` over a `str` type.
- `slayer mcp` and `slayer serve` each add `--always-load-query` and `--read-only-storage` by hand
  (`slayer/cli.py`), mapped by `_server_flags`.
- `YAMLStorage(read_only=True)` refuses a store directory that does not exist yet.

Architecture: the code sits in `slayer.mcp` and `slayer.cli` (the `surfaces` virtual bucket, which owns the `mcp`
spec group), plus schema hooks in `slayer.core`, and in `scripts/` and `tests/`, which are outside the model. No new
cross-node import, and no model, view or `index.yaml` change. Principles that apply: `system.arc42.md` §3.1 (new
modules stay inside `slayer.mcp`), §3.2 model truth (no new edges) and §3.6 (Pydantic v2, never dataclasses).
`python.core` §3 principle 8 ("input refuses what it does not read") is unaffected, because the hidden fields stay
declared and read. No arc42 contradiction, and no harness edit.

## Goals / Non-Goals

**Goals:**
- One generic compaction, applied to every tool present and future, so no per-tool cleanup can be forgotten.
- One schema per tool across every SDK path.
- A size measure that the report and the CI test share, so they can never disagree.
- A report that follows every tool-config option of `slayer mcp`, including options added later.

**Non-Goals:**
- Any rewording of tool descriptions, parameter descriptions or help text (DEV-2771).
- Inlining single-use `$defs`, dropping non-null defaults, or unpublishing the other `$defs` class docstrings in the
  `query` schema (see decision 5).
- Advertising deprecated spellings.
- A fixed budget number in this plan (decision 4).
- A real tokenizer: tokens are estimated.

## Decisions

1. **Report command = `scripts/mcp_surface_report.py`, a dev script; the CI test imports it** (user). Rejected: a
   `slayer` CLI subcommand, which adds a developer metric to the public CLI, with docs and support, for almost no end
   users.
2. **The report takes every tool-config flag `slayer mcp` accepts, through one shared registration** (user: "let it
   go with any tool config flag"). One public helper in `slayer/cli.py` registers the tool-config flags
   (`--always-load-query` and `--read-only-storage` today) on a parser. One function maps parsed args plus env vars
   to `create_mcp_server` keyword arguments. `mcp`, `serve` and the report all use both, so DEV-2771's `--toolset`
   and `--flavor` reach the report with no change of their own. Flag names, help texts and env vars are unchanged,
   so `docs/reference/cli.md` does not change.
3. **CustomGranularity: its class docstring is no longer published in its JSON schema; the docstring stays in the
   code** (user). Sharing one definition between `create_datasource` and `edit_datasource` is impossible, because
   each tool's input schema is standalone. Rejected: generic compaction only, which keeps leaked developer text
   (it names the internal `definition_error`) twice. After compaction each copy drops from 653 to about 256 chars.
4. **No budget target in the plan** (user). Compact as far as is reasonable without losing too much information,
   then measure the total and a per-step breakdown, and the user chooses the budget constant at implement time.
   Rejected: 62,000 fixed now; measured +10%.
5. **Beyond the issue's list, drop `additionalProperties: true`**: 31 sites, ~930 chars, no information lost (user).
   Rejected: inlining single-use `$defs` (~400 chars; it loses the definition name, or one of two clashing
   descriptions); dropping non-null defaults (~580 chars of real information); unpublishing the other leaked
   `$defs` docstrings in `query` (~1,100 chars, but sorting them is wording judgement, which is DEV-2771's job)
   (user).
6. **Null collapse only on nodes with `default: null`** (default). Null branches without a null default are kept,
   because there null clears a value or opens a bound. Taking the issue's "162 wrappers" literally would hide those
   capabilities. On a node with `default: null`, drop the default and the null branch, and replace a one-branch
   `anyOf` by its branch merged with the node's own keys. On a key clash, keep the one-branch `anyOf` so no text
   is lost. A multi-branch `anyOf` keeps its non-null branches.
7. **Enums advertised via `json_schema_extra`, validation staying `str`** (default). A `Literal` would reject the
   deprecated `entity_type` spellings and `format` values not yet normalised, breaking "validate the same inputs".
   The enum values come from the same constants the tools validate against.
8. **Compaction is one pure function, applied once per tool at registration by replacing the registered SDK tool's
   `parameters`** (codex). `tools/list` and the HTTP transport's header-validation lookup then see one schema.
   This replaces an earlier `list_tools`-override default, which left `_tool_input_schema` uncompacted. The walk
   never treats a key inside a `properties` or `$defs` map as a keyword, so a property named `title` or `default`
   survives.
9. **Output schemas dropped with `structured_output=False`, so results carry no `structuredContent`, as MCP
   requires without an output schema** (default). The spec requirement is REMOVED. This reverses DEV-2509
   decision 6, as the DEV-2769 umbrella decided ("Agent cost wins over directory scoring: output schemas are
   dropped"). `_with_deprecations` loses its now-dead `structured_content` branch.
10. **Hidden internal fields are hidden at the model, so on every JSON schema, REST OpenAPI included, as with
    `raw_expression`** (default).
11. **Size formula = description + `json.dumps` input schema + `json.dumps` output schema, with default
    separators** (default). It reproduces the issue's 80.7k baseline, so the numbers stay comparable. Tokens are
    estimated as ceil(chars / 4), with no tokenizer dependency.
12. **Tool groups = `gen_mcp_reference.py`'s table, made public (`TOOL_GROUPS`) and shared by both scripts**
    (default). The issue's breakdown put `validate_datasets` with dataset authoring; the shared table puts it with
    datasources.
13. **The budget test measures the full server, a superset of the read-only one, with `always_load_query` off**,
    which adds only `_meta`, not counted (default).
14. **"Validate the same inputs" is a server-side guarantee, stated as such in the spec; the listed schema
    advertises omission where null equals omission** (codex). Rejected (codex): keeping null branches where null
    equals omission, since that undoes the issue's collapse and the agent loses nothing by omitting.
15. **Canonical enums only. Deprecated spellings and other casings are not advertised, but are still accepted, with
    a test** (codex). Rejected (codex): advertising the deprecated spellings, which would defeat their deprecation.
16. **REST/OpenAPI tests pin that the hidden fields and the docstring are absent there too, and that input carrying
    the fields is still accepted; the model-level hiding stays** (codex).
17. **The report's read-only mode creates its scratch store writable, then reopens it read-only** (codex).
18. **`structured_output=False` is set inside `_tool_registrar`, the only registration path; a wire test of
    `tools/call` through a client session pins that no `structuredContent` is returned** (codex).
19. **`refine` fields whose null clears the saved value publish no `default`, so compaction keeps their null branch;
    the compaction is unchanged** (CodeRabbit). Rejected: a marker keyword the compaction reads and strips, a second
    mechanism for the same rule.

## Risks / Trade-offs

- [A client that reads `structuredContent` loses it] → the text content is unchanged; the proposal marks the change
  BREAKING and the spec's REMOVED entry gives the migration.
- [A strict client validating arguments against the listed schema refuses an explicit null or a deprecated
  spelling] → omission and canonical spellings work; the server still accepts both (decisions 14 and 15).
- [Replacing the SDK tool's `parameters` relies on the private `_tool_manager`] → `_refuse_undeclared` already
  relies on it, and the one-schema test fails loudly if an SDK upgrade moves it.
- [The budget is tight and parallel MCP-surface PRs hit it] → the user sets it at implement time, knowing the
  breakdown; DEV-2771 replaces it with per-flavour budgets.
