"""What the MCP server advertises fits Claude Code's view: ≤2048-char descriptions, full input schemas."""

from __future__ import annotations

import asyncio
import inspect
import re
import tempfile
import warnings
from functools import cache
from typing import Annotated, Any

import pytest
from mcp.server.mcpserver import MCPServer
from pydantic import BaseModel, Field
from pydantic.json_schema import PydanticJsonSchemaWarning

import slayer.mcp.server as server_mod
from scripts.mcp_surface_report import build_parser, report, served_tools
from slayer.mcp.server import create_mcp_server
from slayer.memories.help_seed import load_help_topics
from slayer.storage.yaml_storage import YAMLStorage

from tests._mcp_idiom_fixtures import (
    CROSS_DATASET_RATIO,
    EXAMPLE_OWNERS,
    FAN_OUT,
    ONE_QUERY,
    SECOND_CHILD,
    STAGE_NEEDED,
    STAGE_NOT_NEEDED,
    UNRELATED_DATASET,
)

DESCRIPTION_BUDGET = 2048
#: The full server's tool-list size in chars: the total after compaction (61,293) plus a little headroom.
TOTAL_SURFACE_BUDGET = 62_000
_TOOL_CONFIG_ENV = ("SLAYER_READ_ONLY_STORAGE", "SLAYER_MCP_ALWAYS_LOAD_QUERY")
FIVE_TOPICS = {"aggregations", "transforms", "time", "relationships", "queries"}

#: Distinctive guidance phrase → its one owning ($defs model, field) in the query schema.
MARKER_OWNERS: dict[str, tuple[str, str]] = {
    "partition_by=[]": ("SlayerQuery", "metrics"),
    "window='90d'": ("SlayerQuery", "metrics"),
    "'3m'": ("SlayerQuery", "metrics"),
    "change_pct(": ("SlayerQuery", "metrics"),
    "lag(": ("SlayerQuery", "metrics"),
    "lead(": ("SlayerQuery", "metrics"),
    "dense_rank(": ("SlayerQuery", "metrics"),
    "ntile(": ("SlayerQuery", "metrics"),
    "consecutive_periods(": ("SlayerQuery", "metrics"),
    "rows before the range": ("TimeDimension", "date_range"),
    "range start": ("TimeDimension", "date_range"),
    "time_spine.timestamp": ("SlayerQuery", "time_dimensions"),
    "an order with no customer": ("SlayerQuery", "metrics"),
    "only the columns the question asks for": ("SlayerQuery", "order"),
    "where the facts are": ("SlayerQuery", "population"),
    UNRELATED_DATASET: ("SlayerQuery", "metrics"),
    "FILTER (WHERE": ("SlayerQuery", "metrics"),
    "IS DISTINCT FROM": ("SlayerQuery", "filters"),
    "contains_any": ("SlayerQuery", "filters"),
    "contains_all(": ("SlayerQuery", "filters"),
    "IS [NOT] TRUE": ("SlayerQuery", "filters"),
    "name position": ("SlayerQuery", "variables"),
    "list-function argument": ("SlayerQuery", "variables"),
    **EXAMPLE_OWNERS,
}

_INSTRUCTIONS = ("<instructions>",)
_TOOL_DESCRIPTION = ("<tool description>",)


def _field_path(dataset: str, field: str) -> tuple[str, ...]:
    return ("$defs", dataset, "properties", field)


#: Moved guidance → its only owners among the query texts, the instructions and every help topic.
SOLE_OWNER_MARKERS: dict[str, frozenset[tuple[str, ...]]] = {
    **{
        marker: frozenset({_field_path(*MARKER_OWNERS[marker])})
        for marker in (
            "time_spine.timestamp", "an order with no customer", "only the columns the question asks for",
            "where the facts are", SECOND_CHILD, CROSS_DATASET_RATIO, STAGE_NOT_NEEDED, STAGE_NEEDED,
            UNRELATED_DATASET,
        )
    },
    ONE_QUERY: frozenset({_INSTRUCTIONS, _TOOL_DESCRIPTION}),
    FAN_OUT: frozenset({_INSTRUCTIONS}),
}
#: Help-topic copies the moved guidance replaced.
RETIRED_HELP_PHRASES = ("Project exactly the columns", "Fill time gaps", "## Gaps")
#: Retired stage and one-query wording, absent from every surface text.
RETIRED_PHRASES = (
    "filter after a window or rank", "filter after a rank or window", "re-query a whole result",
    "accumulate in an inner stage", "Answer with one query whenever", "## One query first", "Typical uses",
    "filter the time in an outer stage", "A row-level condition applies before transforms",
)
#: A dotted or ``__``-flattened path in a ``"dimensions"`` list, or a ``partition_by=`` key, ending in ``_id``.
_ID_GROUPING = re.compile(
    r'"dimensions":\s*\[[^\]]*?\b[A-Za-z]\w*?(?:\.|__)\w*_id\b|partition_by=\[?(?:[\w.]+,\s*)*[\w.]*_id\b')


_STORE = tempfile.TemporaryDirectory()


@cache
def _server_and_tools() -> tuple[Any, dict[str, Any]]:
    server = create_mcp_server(storage=YAMLStorage(base_dir=_STORE.name), _seed_help=False)
    return server, {t.name: t for t in asyncio.run(server.list_tools())}


def _tools() -> dict[str, Any]:
    return _server_and_tools()[1]


TOOL_NAMES = sorted(_tools())


def _descriptions(node: Any, path: tuple[str, ...] = ()) -> list[tuple[tuple[str, ...], str]]:
    """Every string ``description`` in a JSON schema, with its path."""
    out: list[tuple[tuple[str, ...], str]] = []
    if isinstance(node, dict):
        for key, child in node.items():
            if key == "description" and isinstance(child, str):
                out.append((path, child))
            else:
                out.extend(_descriptions(child, (*path, key)))
    elif isinstance(node, list):
        for i, child in enumerate(node):
            out.extend(_descriptions(child, (*path, str(i))))
    return out


def _query_texts() -> dict[tuple[str, ...], str]:
    query = _tools()["query"]
    texts = dict(_descriptions(query.input_schema))
    texts[_TOOL_DESCRIPTION] = query.description or ""
    return texts


def _inspect_call_refs(text: str) -> list[set[str]]:
    """The ``help:<topic>`` ids inside each ``inspect(..., entity_type='help')`` call in ``text``."""
    return [
        set(re.findall(r"help:(\w+(?:\.\w+)*)", call))
        for call in re.findall(r"inspect\((.*?)\)", text, re.S)
        if re.search(r"""entity_type=['"]help['"]""", call)
    ]


# --------------------------------------------------------------------------- #
# Tool descriptions
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("name", TOOL_NAMES)
def test_description_within_budget(name: str) -> None:
    assert len(_tools()[name].description or "") <= DESCRIPTION_BUDGET


@pytest.mark.parametrize("name", TOOL_NAMES)
def test_description_is_dedented(name: str) -> None:
    description = _tools()[name].description or ""
    assert description == inspect.cleandoc(description)


@pytest.mark.parametrize("name", TOOL_NAMES)
def test_description_has_no_args_section(name: str) -> None:
    assert not re.search(r"^\s*Args:\s*$", _tools()[name].description or "", re.M)


def test_server_builds_without_json_schema_warnings(tmp_path) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", PydanticJsonSchemaWarning)
        server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)), _seed_help=False)
        asyncio.run(server.list_tools())


def test_edit_dataset_unset_parameters_are_optional_without_default() -> None:
    schema = _tools()["edit_dataset"].input_schema
    for param in ("query_variables", "meta"):
        assert "default" not in schema["properties"][param], param
        assert param not in schema.get("required", []), param


@pytest.mark.parametrize("name", TOOL_NAMES)
def test_every_parameter_described(name: str) -> None:
    props = _tools()[name].input_schema.get("properties", {})
    undescribed = [p for p, schema in props.items() if not (schema.get("description") or "").strip()]
    assert undescribed == []


def test_budget_constant_is_the_claude_code_default() -> None:
    assert server_mod.MAX_TOOL_DESCRIPTION_CHARS == DESCRIPTION_BUDGET


def test_over_budget_description_fails() -> None:
    def too_long() -> None:
        pass

    too_long.__doc__ = "x" * (DESCRIPTION_BUDGET + 1)
    with pytest.raises(ValueError) as ei:
        server_mod._agent_description(too_long)
    assert "too_long" in str(ei.value)
    assert str(DESCRIPTION_BUDGET + 1) in str(ei.value)


def test_agent_description_dedents_the_docstring() -> None:
    def tool() -> None:
        """First line.

        Indented body.
        """

    assert server_mod._agent_description(tool) == "First line.\n\nIndented body."


# --------------------------------------------------------------------------- #
# Server instructions
# --------------------------------------------------------------------------- #
def test_instructions_within_budget_and_carry_the_help_call() -> None:
    instructions = _server_and_tools()[0].instructions or ""
    assert len(instructions) <= DESCRIPTION_BUDGET
    assert any(FIVE_TOPICS <= refs for refs in _inspect_call_refs(instructions))
    lowered = instructions.lower()
    for stem in ("share", "rank", "window", "period"):
        assert stem in lowered, stem
    assert "joined" in lowered or "cross-model" in lowered


def test_instructions_come_from_the_module_constant() -> None:
    assert _server_and_tools()[0].instructions == server_mod.SERVER_INSTRUCTIONS


def test_instructions_give_the_fan_out_reason() -> None:
    assert server_mod.SERVER_INSTRUCTIONS.splitlines()[1] == (
        "ONE QUESTION = ONE QUERY. Build the whole answer in a single `query` call. Do NOT split it into "
        "several queries, do NOT combine or recompute query results yourself (by hand or in Python), and do "
        "NOT add stages for what one stage can do. One SLayer query computes all of these together: totals at "
        "any coarser grain and shares of them, ranks and top N per group, period-over-period changes, running "
        "totals, trailing windows, aggregates of aggregates, and aggregates over several joined datasets. Each "
        "aggregate runs over its own dataset's rows, so one query NEVER fans out or double counts. Explore the "
        "data first if you need to; then write the one query."
    )


def test_over_budget_instructions_fail_the_build(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    monkeypatch.setattr(server_mod, "SERVER_INSTRUCTIONS", "x" * (DESCRIPTION_BUDGET + 1))
    storage = YAMLStorage(base_dir=str(tmp_path))
    with pytest.raises(ValueError, match="instructions"):
        create_mcp_server(storage=storage, _seed_help=False)


# --------------------------------------------------------------------------- #
# Description mechanism
# --------------------------------------------------------------------------- #
class _Payload(BaseModel):
    x: int = 0


async def test_mcpserver_description_kwarg_and_annotated_field_description() -> None:
    mcp = MCPServer("probe")

    @mcp.tool(description="replaced")
    async def probe(p: Annotated[_Payload | None, Field(description="param text")] = None) -> str:
        """Docstring text."""
        return ""

    tool = next(t for t in await mcp.list_tools() if t.name == "probe")
    assert tool.description == "replaced"
    prop = tool.input_schema["properties"]["p"]
    assert prop["description"] == "param text"
    assert "anyOf" in prop or "$ref" in prop


def test_refine_property_carries_its_own_description() -> None:
    prop = _tools()["query"].input_schema["properties"]["refine"]
    assert (prop.get("description") or "").strip()
    assert "anyOf" in prop or "$ref" in prop


# --------------------------------------------------------------------------- #
# The query tool description is a capability map
# --------------------------------------------------------------------------- #
def test_query_description_points_to_fields_help_refine_and_cap() -> None:
    description = _tools()["query"].description or ""
    for field in ("metrics", "filter", "order", "time_dimensions[].date_range", "population", "dimensions"):
        assert field in description, field
    assert any(FIVE_TOPICS <= refs for refs in _inspect_call_refs(description))
    assert "refine" in description
    assert "20 rows" in description
    lowered = description.lower()
    for stem in (
        "join", "share", "grand total", "rank", "top", "display", "period-over-period",
        "running total", "trailing window", "double counting", "nest", "stage", "list",
    ):
        assert stem in lowered, stem


def test_query_description_opens_with_the_one_query_rule() -> None:
    assert (_tools()["query"].description or "").startswith(
        "ONE QUESTION = ONE QUERY. Build the whole answer in a single `query` call. Describe the result you "
        "want (metrics, dimensions, filters, order) and SLayer writes the SQL, including the joins. "
        "A single query can:\n- "
    )


def test_query_description_credits_look_back_to_changes_and_windows_only() -> None:
    lines = (_tools()["query"].description or "").splitlines()
    assert [line for line in lines if "look back" in line] == [
        "- compute period-over-period changes and trailing windows (90 days, 3 months), which look back "
        "before date_range by themselves, and running totals;"
    ]


def test_name_describes_when_a_stage_is_needed() -> None:
    assert _query_texts()[_field_path("SlayerQuery", "name")] == (
        "Stage name. In a list of query objects every entry but the last carries a name, and later stages "
        "use it as their population. A STAGE IS NOT NEEDED for top N per group (filter on `rank(...)` in "
        "the same stage), for averaging or bucketing per-entity totals (a nested aggregate, or a computed "
        "dimension with `partition_by`), or for shares and totals (`partition_by`). A filter on a "
        "transform's value (`rank(...) <= 3`, `cumsum(...) > 100`) applies after it, which is computed over "
        "every row the other filters keep. Stages ARE needed only to drop rows by a dimension or time "
        "condition that a cross-row value must still see, or to join or reuse a whole result: a row filter "
        "or date_range applies before a running total, lag / lead, rank, ntile, consecutive_periods or "
        "`partition_by` total (change, change_pct, time_shift and "
        "window= still read past date_range or a filter on their own time dimension, but not past other "
        "filters). Compute the value in an inner stage and filter in the outer one. An outer stage sees the "
        "inner result's columns with dotted paths flattened to __: an inner dimension customers.regions.name "
        "is customers__regions__name outside; a metric keeps its name. More: "
        'inspect(reference=["help:queries"], entity_type="help").'
    )


def test_dimensions_require_a_readable_label() -> None:
    assert _query_texts()[_field_path("SlayerQuery", "dimensions")].endswith(
        "Group by naturally readable labels: a name (customers.regions.name), never by an id alone unless "
        "ids are asked for; when a name may repeat (people, products), by its dataset's rows (customers.*) and the "
        "name."
    )


def test_total_surface_within_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _TOOL_CONFIG_ENV:
        monkeypatch.delenv(name, raising=False)
    total = report(tools=served_tools(build_parser().parse_args([]))).chars
    assert total <= TOTAL_SURFACE_BUDGET, f"the MCP tool list is {total} chars"


# --------------------------------------------------------------------------- #
# Query-language guidance lives on its owning field, once
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("marker", sorted(MARKER_OWNERS))
def test_guidance_marker_has_one_owner(marker: str) -> None:
    owner = _field_path(*MARKER_OWNERS[marker])
    texts = _query_texts()
    assert marker in texts.get(owner, ""), f"{marker!r} missing from {owner}"
    elsewhere = [path for path, text in texts.items() if path != owner and marker in text]
    assert elsewhere == []


def _surface_texts() -> dict[tuple[str, ...], str]:
    """The query description and schema descriptions, the instructions, and every help topic body."""
    texts = _query_texts()
    texts[_INSTRUCTIONS] = server_mod.SERVER_INSTRUCTIONS
    texts.update({(f"<{t.id}>",): t.learning for t in load_help_topics()})
    return texts


@pytest.mark.parametrize("marker", sorted(SOLE_OWNER_MARKERS))
def test_moved_guidance_has_no_second_copy(marker: str) -> None:
    owners = SOLE_OWNER_MARKERS[marker]
    texts = _surface_texts()
    for owner in owners:
        assert marker in texts.get(owner, ""), f"{marker!r} missing from {owner}"
    elsewhere = [path for path, text in texts.items() if path not in owners and marker in text]
    assert elsewhere == []


@pytest.mark.parametrize("phrase", RETIRED_HELP_PHRASES)
def test_retired_help_copies_are_gone(phrase: str) -> None:
    assert [t.id for t in load_help_topics() if phrase in t.learning] == []


@pytest.mark.parametrize("phrase", RETIRED_PHRASES)
def test_retired_stage_and_one_query_wording_is_gone(phrase: str) -> None:
    assert [path for path, text in _surface_texts().items() if phrase in text] == []


@pytest.mark.parametrize(("topic", "sentence"), [
    ("help.queries", "`customers.regions.name` is `running.customers__regions__name`"),
    ("help.transforms", "Whether a filter needs a stage around a transform: the query object's `name` field."),
    ("help.time", "A running total since the first row, in two stages:"),
])
def test_help_topics_point_to_the_stage_rule(topic: str, sentence: str) -> None:
    body = next(t.learning for t in load_help_topics() if t.id == topic)
    assert sentence in " ".join(body.split())


def test_no_query_text_advises_an_extension_column_for_a_per_query_column() -> None:
    advice = [
        (path, sentence)
        for path, text in _query_texts().items()
        for sentence in re.split(r"(?<=[.;])\s+(?=[A-Z])", text)
        if re.search(r"per-query|one-off", sentence, re.I) and re.search(r'extension|"fields"', sentence)
    ]
    assert advice == []


def test_date_range_drops_the_stage_recipe() -> None:
    text = _query_texts()[_field_path("TimeDimension", "date_range")]
    assert text.endswith("cumsum starts at the range start.")


def test_no_example_groups_by_an_id() -> None:
    hits = {path: _ID_GROUPING.findall(text) for path, text in _surface_texts().items()}
    assert {path: found for path, found in hits.items() if found} == {}


def test_intro_time_deep_dive_line_drops_gaps() -> None:
    intro = next(t.learning for t in load_help_topics() if t.id == "help.intro")
    line = re.search(r"^- \[help:time\]\(help:time\).*?(?=^- |\Z)", intro, re.M | re.S)
    assert line is not None
    assert "gaps" not in line.group(0)


def test_time_preview_drops_gaps() -> None:
    assert "gaps" not in next(t.description for t in load_help_topics() if t.id == "help.time")


def test_refinement_clauses_point_to_the_query_fields() -> None:
    defs = _tools()["query"].input_schema["$defs"]
    query_props = defs["SlayerQuery"]["properties"]
    for field, schema in defs["QueryRefinement"]["properties"].items():
        text = schema.get("description") or ""
        assert field in text, field
        assert len(text) <= 120, (field, text)
        assert text != query_props[field].get("description"), field


def test_metric_expression_points_to_the_metrics_field() -> None:
    extension = _tools()["query"].input_schema["$defs"]["DatasetExtension"]["properties"]["metrics"]
    metric = extension["items"]
    text = metric["properties"]["expression"].get("description") or ""
    assert "metrics" in text
    assert len(text) <= 200, text


def test_unrelated_aggregate_varies_per_spine_bucket() -> None:
    text = _tools()["query"].input_schema["$defs"]["SlayerQuery"]["properties"]["metrics"].get("description") or ""
    assert "repeated on every row (per bucket of a time_spine time dimension)" in text


def test_date_range_is_described() -> None:
    text = _tools()["query"].input_schema["$defs"]["TimeDimension"]["properties"]["date_range"].get("description") or ""
    for needle in ("change,", "change_pct", "time_shift", "window=", "cumsum"):
        assert needle in text, needle
