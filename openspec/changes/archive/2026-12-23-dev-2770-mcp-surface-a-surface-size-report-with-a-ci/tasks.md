## 1. Tests (pr-tests)

- [x] 1.1 Inventory every existing test that reads the listed MCP schema shape (`anyOf` / `title` / `default` /
  `outputSchema` / `structured_content`). Known: `test_output_schema_is_the_wrapped_result_string`
  (`tests/test_mcp_tool_metadata.py`), `test_query_schema_within_size_budget` and
  `test_metric_expression_points_to_the_metrics_field` (reads `DatasetExtension.metrics["anyOf"]`, which collapses)
  in `tests/test_mcp_surface_budget.py`. Candidates: `test_dev1858_mcp_query_tidy.py`,
  `test_time_dimension_string_surfaces.py`, `test_dev2217_surfaces.py`, `test_mcp_slayer_sql.py`,
  `test_dev1922_source_model_union.py`, `test_dev2501_joined_relations.py`, `test_ossie_l3_binding_surfaces.py`,
  `test_inspect_surfaces.py`, `test_memory_description.py`. Ask the user's approval for each alignment, naming the
  file and the change, before editing. Verify: the approved list is recorded here.
  Approved: `tests/test_mcp_tool_metadata.py` drops `test_output_schema_is_the_wrapped_result_string`;
  `tests/test_mcp_surface_budget.py` replaces `QUERY_SCHEMA_BUDGET` / `test_query_schema_within_size_budget` with
  `TOTAL_SURFACE_BUDGET` / `test_total_surface_within_budget`, and `test_metric_expression_points_to_the_metrics_field`
  reads `extension["items"]`. No other test reads the changed shape.
- [x] 1.2 Compaction unit tests on hand-written schemas: `title` dropped but a property named `title` kept; a
  `default: null` node collapsed; a multi-branch `anyOf` keeping its non-null branches; a node without a null
  default keeping its null branch; a key clash keeping a one-branch `anyOf`; `additionalProperties: true` dropped
  and `false` kept; the input not mutated. Verify: the tests fail before implementation.
- [x] 1.3 Listed-surface tests: no `title` keyword, no `default: null` and no `additionalProperties: true` in any
  listed input schema; the four null-clears parameters and the `date_range` bounds still admit null; the
  `descriptions_max_chars` scenario; `additionalProperties: false` kept; explicit null for `descriptions_max_chars`
  accepted through `call_tool`; the registered tool's schema equals the listed one, with `tools/list` read through a
  real client session (in-memory transport). Verify: they fail before implementation.
- [x] 1.4 Output-schema tests: no tool lists `outputSchema`; `tools/call` through a client session returns text
  content and no `structuredContent`, for a current spelling and for a deprecated one (warning line intact).
  Verify: they fail before implementation.
- [x] 1.5 Enum tests: the listed enums of `inspect.entity_type`, every `format` parameter and `search.kinds` items
  equal the validating constants; `entity_type="model"` runs as `dataset` with a deprecation warning;
  `format="JSON"` returns JSON. Verify: the enum tests fail before implementation, and the acceptance ones pass.
- [x] 1.6 Internals tests: no `population_inferred` or `load_warning` anywhere in the `query` input schema, or in the
  REST OpenAPI query and dataset schemas; the custom-granularity definition has no `description` in both datasource
  tools and in OpenAPI, while each `granularities` parameter keeps its description; a stored query carrying
  `population_inferred` loads and returns the same rows; REST input carrying the fields is accepted. Verify: the
  absence tests fail before implementation.
- [x] 1.7 Report tests (`scripts/mcp_surface_report.py`, imported as `scripts.mcp_surface_report`): every served
  tool once; group subtotals sum to the total; tokens = ceil(chars / 4); the total equals the budget test's figure;
  `--read-only-storage` lists exactly the read-only tools; a served tool missing from `TOOL_GROUPS` fails; the
  report's parser accepts exactly the shared tool-config flags; `slayer mcp` and `slayer serve` take their
  tool-config flags from the shared registration, with help text and env vars unchanged. Verify: they fail before
  implementation.
- [x] 1.8 Replace `QUERY_SCHEMA_BUDGET` and `test_query_schema_within_size_budget` with one total-surface budget
  test for the full server that computes the total with the report's own function. Its constant is a placeholder
  until 2.8 (approval per 1.1). Verify: the test exists and reads the shared function.

## 2. Implementation (pr-implement)

- [x] 2.1 Compaction module in `slayer/mcp/` (one pure function, per design decisions 6 and 8). Verify: 1.2 passes.
- [x] 2.2 `_tool_registrar`: register with `structured_output=False`, then replace the registered SDK tool's
  `parameters` with the compacted schema; remove `_with_deprecations`' `structured_content` branch. Verify: 1.3 and
  1.4 pass.
- [x] 2.3 Advertise the enums via `json_schema_extra` from the validating constants (`VALID_ENTITY_TYPES`, the format
  sets, the search kinds); Python types stay `str`. Verify: 1.5 passes.
- [x] 2.4 Model-level schema hooks hiding `population_inferred`, both `load_warning` fields and the
  `CustomGranularity` docstring, following the `raw_expression` precedent in `slayer/core/query.py`. Verify: 1.6
  passes.
- [x] 2.5 `slayer/cli.py`: one public helper registering the tool-config flags and one function mapping args plus
  env vars to `create_mcp_server` keyword arguments; `mcp` and `serve` use both. DEV-2771's `--toolset` /
  `--flavor` belong in this helper. Verify: the 1.7 CLI tests pass and `docs/reference/cli.md` regenerates unchanged.
- [x] 2.6 Make `gen_mcp_reference.py`'s `_GROUPS` public as `TOOL_GROUPS`; write `scripts/mcp_surface_report.py`
  (scratch store over the shared flags, created writable then reopened read-only under `--read-only-storage`).
  Verify: 1.7 passes and `poetry run python scripts/gen_mcp_reference.py` still runs.
- [x] 2.7 Confirm that no tool description, parameter description or help text changed: diff every `description`
  string of the listed tools before and after this change (the CustomGranularity docstring is the one approved
  removal). Verify: the diff is empty.
- [x] 2.8 Measure and STOP: run the report and give the user the total, plus a per-step breakdown (titles; null
  defaults and branches; `additionalProperties: true`; output schemas; enums; CustomGranularity; internal fields)
  against the 80,827 baseline. The user chooses the budget constant; set it in the 1.8 test with a comment that it
  is the total after compaction. Verify: the budget test passes with the user's value.
- [x] 2.9 Run the local test scope, ruff, basedpyright and the enforcement bundle (`la-arch-check`, likec4
  validate). Verify: all green.

## 3. Review fixes (pr-review)

- [x] 3.1 `refine`'s `limit`, `offset`, `order`, `main_time_dimension` and `time_zone` publish no null default, so
  their listed schemas admit null; `whole_periods_only` and `distinct_dimension_values` stay null-free. Verify: a
  listed-surface test that fails before the fix, and an explicit-null `refine` through `call_tool` clears a saved
  `limit`.
