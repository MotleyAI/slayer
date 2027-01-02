"""MCP server for SLayer."""

import asyncio
import base64
import functools
import json
import logging
import sys
import weakref
from contextvars import ContextVar
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from collections.abc import AsyncGenerator, Callable, Coroutine, Mapping, Sequence
from contextlib import asynccontextmanager
from inspect import cleandoc
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal, get_args

import anyio
import anyio.to_thread
from packaging.specifiers import SpecifierSet
from packaging.version import InvalidVersion, Version
from pydantic import (
    BaseModel, ConfigDict, Discriminator, Field, Tag, TypeAdapter, ValidationError, WrapValidator,
)
from pydantic.json_schema import SkipJsonSchema
from sqlalchemy.exc import DatabaseError

from slayer import __version__, usage_reporting
from slayer import otel
from slayer.usage_reporting.payload import USAGE_KEYS
from slayer.api.query_runner import cap_leaf, cap_rows, run_statement
from slayer.core.enums import Conformance, McpFlavor, McpToolset, strict_choice
from slayer.demo.jaffle_shop import DemoSetupError
from slayer.core.errors import (
    SpellingConflictError,
    AmbiguousDatasetError,
    HiddenContentConflictError,
    MemoryNotFoundError,
    SlayerError,
    StoredDependentBreakError,
    UnresolvedEnvironmentVariableError,
)
from slayer.core.models import (
    AUTHORED_ATTRIBUTES,
    GENERATED_ATTRIBUTES,
    Aggregation,
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    DatasetMetric,
    SlayerDataset,
    dropped_keys,
    keys_without,
    checked_ai_context,
    refuse_document_index_data,
    refuse_document_index_input,
)
from slayer.core.format import encode_json, encode_text, read_parameters
from slayer.core.ossie_conformance import NATIVE_OSSIE, STATEMENT_OSSIE, read_conformance
from slayer.core.granularity import CustomGranularity
from slayer.core.relationship_edges import RelationshipEdgeRef, edge_reference, resolve_relationship_refs, without_relationships
from slayer.core.query import (
    QueryListEntry, QueryRefinement, SetQuery, SlayerQuery, deprecated_inputs_of, query_list_entry,
)
from slayer.core.recommend import render_recommendation_markdown
from slayer.core import vocabulary
from slayer.core.vocabulary import DATASET_KEYS, Spellings, converted_document, current_spellings, deprecated_spelling, renamed_arguments
from slayer.core.warnings import (
    DeprecatedInputWarning, IgnoredArgumentWarning, ResponseTruncationWarning, SlayerWarning,
)
from slayer.live_schema import ingestion as engine_ingestion
from slayer.live_schema.ingestion import (
    _empty_ingest_message as _shared_empty_ingest_message,
    _friendly_db_error,
    _get_schemas,
    _hidden_internal_line,
    _unhide_hint,
    _updated_detail_lines,
    IngestableObject,
    key_read_failure_line,
    key_read_failures_header,
    list_ingestable_objects,
)
from slayer.live_schema.schema_drift import IdempotentIngestResult, IngestionError, DatasetAddition, ToDeleteEntry
from slayer.live_schema.schema_scope import split_spelling_list, validate_scope_args
from slayer.search.service import handle_edit_refresh
from slayer.engine.query_engine import ClientFactory, SaveWarningProvider, SlayerQueryEngine, SlayerResponse
from slayer.engine.slayer_sql import statement_queries
from slayer.engine.response_meta import FieldMetadata, ResponseAttributes
from slayer.database.client import SqlClient, SqlClientError
from slayer.help import HelpCatalog, surface_catalog
from slayer.memories.help_rows import without_help_rows
from slayer.ontology.documents import content_text, document_name
from slayer.inspect.dataset_render import (  # noqa: F401 — re-exported for backward-compat (tests + other modules import these names from slayer.mcp.server)
    _build_sample_query_args,
    _escape_md_cell,
    _format_meta,
    _get_row_count,
    _markdown_table,
    _md_code_span,
    _render_inspect_footer,
    _resolve_inspect_sections,
    _source_type_for,
    _strip_dataset_prefix,
    render_dataset_inspection,
)
from slayer.inspect.collection_render import (
    render_datasource_list,
    render_datasource_summary,
    with_relationships_as_read,
)
from slayer.inspect.learnings import printed_hits
from slayer.inspect.service import VALID_ENTITY_TYPES, VALID_FORMATS, InspectService
from slayer.mcp.schema_compaction import advertised_schema, compact_schema, described_schema
from slayer.mcp.texts import (
    ADVERTISED_QUERY_ARGUMENTS, DATASET_QUERY_ARGUMENT, LINKED_ENTITIES_ARGUMENT, QUERY_ARGUMENT, QUERY_DESCRIPTION,
    RECOMMEND_DESCRIPTION, REFINE_ARGUMENT, SAVE_MEMORY_DESCRIPTION, SEARCH_QUERY_ARGUMENT, SOURCE_QUERIES_ARGUMENT,
    FUNCTION_NAMES_ARGUMENT, SQL_ARGUMENT, SQL_ARGUMENT_DESCRIPTIONS, SQL_LISTED, SQL_TOOL_DESCRIPTIONS,
    check_ablation_switches, served, server_description,
    server_instructions,
)
from slayer.memories.service import MemoryService
from slayer.search.service import SEARCH_KINDS, SearchService
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures

if TYPE_CHECKING:
    from mcp.server.mcpserver import Context, MCPServer
    from mcp.server.mcpserver.exceptions import ToolError
    from mcp.shared.exceptions import MCPError
    from mcp.types import CallToolResult, Icon, InputRequiredResult, ToolAnnotations

logger = logging.getLogger(__name__)

VALID_DIMENSION_TYPES = {"string", "time", "date", "boolean", "number"}
_UNSET: Any = object()  # Sentinel to distinguish "not provided" from "explicitly set to None"
_AI_CONTEXT_DESCRIPTION = 'Agent context: a string, or {"instructions", "synonyms": [...], "examples": [...]}.'


def _unset() -> Any:
    """``_UNSET`` as a default factory: JSON schemas skip factory defaults."""
    return _UNSET

# Response row cap when the caller passes no limit; an explicit limit is trusted verbatim.
_MCP_ROW_CAP = 20
#: The longest ``query`` reply, in characters, rows cut to fit.
_MCP_MAX_CHARS = 20_000
_SIZE_HINT = "aggregate, bucket the time, select fewer columns, or page with {}"
_CAP_HINT = "pass a higher 'limit' to get more rows"
_DS_LOAD_FAILED = "Failed to load datasource '%s': %s"
_NESTED_CAP_HINT = "pass a higher 'limit' on the root query to get more rows"
#: A definition and its deprecated twin: an upsert spelling one replaces the other.
_DEFINITION_TWINS = (frozenset({"sql", "expression"}), frozenset({"formula", "expression"}))


def _takes_none(entity_cls: type, key: str) -> bool:
    """Whether ``entity_cls``'s field ``key`` may hold ``None``; an unknown key is left to validation."""
    field = getattr(entity_cls, "model_fields", {}).get(key)
    return field is None or field.annotation is Any or type(None) in get_args(field.annotation)

#: The mcp releases SLayer runs on.
_MCP_RANGE = ">=2.3,<3"
# Shared remedy for every mcp-import failure below.
_MCP_REMEDY = (
    f"Install a supported version: pip install 'mcp{_MCP_RANGE}' "
    "(or upgrade SLayer: pip install -U motley-slayer)."
)

# Claude Code's default cap on each tool description.
MAX_TOOL_DESCRIPTION_CHARS = 2048
#: The server instructions stay under this many characters.
MAX_INSTRUCTIONS_CHARS = 1000

SERVER_TITLE = "SLayer semantic layer"
SERVER_WEBSITE = "https://docs.motley.ai/slayer/"
_ICONS_DIR = Path(__file__).parent / "icons"
#: Icon file -> theme, light first: a client ignoring ``theme`` most likely renders on light.
_ICON_THEMES: tuple[tuple[str, Literal["light", "dark"]], ...] = (
    ("slayer-light.png", "light"), ("slayer-dark.png", "dark"),
)
_ICON_SIZES = ["180x160"]
_HINT_FIELDS = ("read_only_hint", "destructive_hint", "idempotent_hint", "open_world_hint")

_ALWAYS_LOAD_META = {"anthropic/alwaysLoad": True}
_DESCRIBE_READ_ONLY = (
    "Show datasource details: connection status, available schemas, and (by default) the tables in the given or "
    "default schema."
)


def _query_form(value: Any) -> str:
    """The ``query`` argument's form, chosen by its JSON type."""
    if isinstance(value, str):
        return "name"
    return "stages" if isinstance(value, list) else "object"


class _SubmittedQuery(BaseModel):
    """The ``query`` argument as submitted, beside its native reading or why it has none."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    raw: Any
    parsed: Any = None
    error: ValidationError | TypeError | None = None

    def native(self) -> Any:
        """The native reading; raises the native validation error when there is none."""
        if self.error is not None:
            raise self.error
        return self.parsed


def _keep_submitted(value: Any, handler: Callable[[Any], Any]) -> _SubmittedQuery:
    """The strict binding judges the input as submitted, so native validation is recorded, never raised here."""
    try:
        return _SubmittedQuery(raw=value, parsed=handler(value))
    except (ValidationError, TypeError) as exc:
        return _SubmittedQuery(raw=value, error=exc)


#: Validates only the chosen form, so an error never lists the other forms' mismatches.
_QUERY_FORMS = Annotated[
    Annotated[str, Tag("name")] | Annotated[SlayerQuery, Tag("object")] | Annotated[list[QueryListEntry], Tag("stages")],
    Discriminator(_query_form),
]
_QUERY_ADAPTER: TypeAdapter[Any] = TypeAdapter(_QUERY_FORMS)
QueryArgument = Annotated[_QUERY_FORMS, WrapValidator(_keep_submitted)]


def _submitted(query: Any) -> _SubmittedQuery:
    """``query`` as the tool receives it: already wrapped by its validator, else (a direct call) wrapped here."""
    return query if isinstance(query, _SubmittedQuery) else _keep_submitted(query, _QUERY_ADAPTER.validate_python)


def _check_budget(*, what: str, text: str) -> None:
    if len(text) > MAX_TOOL_DESCRIPTION_CHARS:
        raise ValueError(f"{what} is {len(text)} chars, over the {MAX_TOOL_DESCRIPTION_CHARS}-char budget.")


def check_opened_read_only(storage: StorageBackend) -> None:
    """Refuse serving ``read_only_storage`` over a store that can still write."""
    if storage.opened_read_only() is None:
        raise ValueError("read_only_storage needs a store opened read-only: resolve_storage(path, read_only=True).")


def _agent_description(fn: Callable[..., Any], *, text: str | None = None) -> str:
    """``text`` (default ``fn``'s docstring) dedented, checked against the description budget."""
    text = cleandoc((fn.__doc__ if text is None else text) or "")
    _check_budget(what=f"MCP tool {fn.__name__!r} description", text=text)
    return text


def _mcp_supported(version_str: str) -> bool:
    """Whether ``version_str`` is a PEP 440 version in ``_MCP_RANGE``; pre-releases and unparseable versions are not."""
    try:
        return Version(version_str) in SpecifierSet(_MCP_RANGE)
    except InvalidVersion:
        return False


def _import_mcp_sdk() -> (
    "tuple[type[MCPServer], type[ToolError], type[MCPError], type[Icon], type[ToolAnnotations]]"
):
    """mcp 2.x's ``MCPServer``, ``ToolError``, ``MCPError``, ``Icon`` and ``ToolAnnotations``, or an actionable
    ImportError."""
    try:
        installed = _pkg_version("mcp")
    except PackageNotFoundError as exc:
        raise ImportError(f"MCP package not found. {_MCP_REMEDY}") from exc
    if not _mcp_supported(installed):
        raise ImportError(f"mcp {installed} is installed, but SLayer requires mcp{_MCP_RANGE}. {_MCP_REMEDY}")
    try:
        from mcp.server.mcpserver import MCPServer  # ALLOW(import-not-top): SDK probe — at build time, so an out-of-range install gets the remedy, not a raw import error
        from mcp.server.mcpserver.exceptions import ToolError  # ALLOW(import-not-top): SDK probe, as above
        from mcp.shared.exceptions import MCPError  # ALLOW(import-not-top): SDK probe, as above
        from mcp.types import Icon, ToolAnnotations  # ALLOW(import-not-top): SDK probe, as above
    except ImportError as exc:
        raise ImportError(
            f"mcp {installed} is installed, but 'mcp.server.mcpserver' could not be imported: {exc} {_MCP_REMEDY}"
        ) from exc
    return MCPServer, ToolError, MCPError, Icon, ToolAnnotations


def _server_icons(icon_cls: "type[Icon]") -> "list[Icon]":
    """SLayer's themed PNG icons as embedded data URIs."""
    return [
        icon_cls(
            src="data:image/png;base64," + base64.b64encode((_ICONS_DIR / file).read_bytes()).decode("ascii"),
            mime_type="image/png", sizes=_ICON_SIZES, theme=theme,
        )
        for file, theme in _ICON_THEMES
    ]


def _tool_registrar(
    server: "MCPServer", *, tool_error: "type[ToolError]", mcp_error: "type[MCPError]", read_only: bool = False,
    toolset: McpToolset = McpToolset.ALL,
) -> "Callable[..., Callable[[Callable[..., Any]], Callable[..., Any]]]":
    """``server.tool`` requiring a title and all four hints, with the budgeted docstring (or ``description``) as the
    description, a compacted input schema listing ``advertised`` parameters (default all), no output schema and every
    failure's text kept; it registers only the tools ``toolset`` and ``read_only`` serve."""

    def tool(
        *, title: str, hints: "ToolAnnotations", description: str | None = None,
        advertised: frozenset[str] | None = None, listed_descriptions: Mapping[str, str | None] | None = None,
        required: frozenset[str] = frozenset(), **kwargs: Any,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        if not title:
            raise ValueError("A tool needs a non-empty title.")
        unset = [name for name in _HINT_FIELDS if getattr(hints, name) is None]
        if unset:
            raise ValueError(f"A tool's hints must set all four; unset: {', '.join(unset)}.")

        def register(fn: Callable[..., Any]) -> Callable[..., Any]:
            name = kwargs.get("name") or fn.__name__
            if not served(name, toolset=toolset, read_only_hint=bool(hints.read_only_hint), read_only=read_only):
                return fn
            text = _agent_description(fn, text=description)
            registered = server.tool(
                description=text, title=title, annotations=hints, structured_output=False, **kwargs,
            )(_keeping_failure_text(fn, tool_error=tool_error, mcp_error=mcp_error))
            _list_schema(server, name=name, advertised=advertised, descriptions=listed_descriptions or {},
                         required=required)
            return registered

        return register

    return tool


def _list_schema(server: "MCPServer", *, name: str, advertised: frozenset[str] | None,
                 descriptions: Mapping[str, str | None], required: frozenset[str]) -> None:
    """Tool ``name``'s listed schema compacted, narrowed to ``advertised``, with ``descriptions`` and ``required``;
    every compacted parameter is recorded as accepted."""
    sdk_tool = server._tool_manager.get_tool(name)  # pyright: ignore[reportPrivateUsage] -- the one place the SDK keeps the listed schema
    if sdk_tool is None:
        raise RuntimeError(f"The MCP SDK did not register the tool {name!r}.")
    schema = compact_schema(sdk_tool.parameters)
    accepted = getattr(server, "accepted_arguments", None)
    if accepted is not None:
        accepted[name] = frozenset(schema.get("properties", {}))
    listed = schema if advertised is None else advertised_schema(schema, properties=advertised)
    sdk_tool.parameters = (described_schema(listed, descriptions=descriptions, required=required)
                           if descriptions or required else listed)


def _keeping_failure_text(
    fn: Callable[..., Any], *, tool_error: "type[ToolError]", mcp_error: "type[MCPError]",
) -> Callable[..., Any]:
    """``fn`` raising any failure but an MCP one as a ``tool_error`` with its message, which the SDK shows the agent."""

    @functools.wraps(fn)
    async def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return await fn(*args, **kwargs)
        except (tool_error, mcp_error):
            raise
        except Exception as exc:
            raise tool_error(str(exc)) from exc

    return wrapper


def _tool_operation(bound: Any) -> dict[str, str]:
    name = bound.arguments["name"]
    tool = name if f"mcp:{name}" in USAGE_KEYS else "other"
    return {
        "operation": tool,
        "mcp.method.name": "tools/call",
        "gen_ai.operation.name": "execute_tool",
        "gen_ai.tool.name": tool,
    }


#: Pre-2.0 tool arguments, by tool.
_OLD_ARGUMENTS: dict[str, dict[str, str]] = {
    "create_dataset": DATASET_KEYS,
    "edit_dataset": {"model_name": "dataset_name", **DATASET_KEYS},
}
_OLD_REMOVE_KEYS = {**DATASET_KEYS, "join_edges": "relationship_edges"}

_SOURCE_DOC = ('A table name ("public.orders"; quote a part to read it exactly: "\\"Sales\\".orders") or a SQL query '
               "the dataset reads.")
_COMPOSITE_DOC = "See help:datasets."
_PRIMARY_KEY_DOC = "The fields identifying each row, e.g. [\"order_id\", \"line_no\"]; [] clears it."
_UNIQUE_KEYS_DOC = 'Further field sets unique on each row, e.g. [["email"], ["first_name", "last_name"]]; [] clears them.'
_EXTENSIONS_DOC = "Other vendors' entries, [{vendor_name, data}], kept as written."
_RANGE_KEYS_DOC = "Disjoint ranges per key; see help:datasets. [] clears them."
_QUERY_FORMATS: tuple[str, ...] = ("markdown", "json", "csv")
_Variables = Annotated[dict[str, Any] | None, Field(
    description="Values for {name} placeholders; they override a stage's own and a saved dataset's defaults.",
)]
_Parameters = Annotated[list[Any] | None, Field(
    description='Values of a statement\'s $1, $2, … (or ?), in order: JSON scalars or {"type", "value"}.',
)]
_DataSource = Annotated[str | None, Field(description="The datasource names resolve in.")]
_ShowSql = Annotated[bool, Field(description="Include the generated SQL in the response.")]
_DryRun = Annotated[bool, Field(description="Return the generated SQL without executing it.")]
_Explain = Annotated[bool, Field(description="Run the database's EXPLAIN and return the query plan.")]
_QueryFormat = Annotated[str, Field(
    description='"markdown" (default), "json" or "csv".', json_schema_extra={"enum": list(_QUERY_FORMATS)},
)]
_Conformance = Annotated[str, Field(
    description='"slayer" (default) or "ossie": help:sql_queries#conformance.',
    json_schema_extra={"enum": [c.value for c in Conformance]},
)]
_TextFormat = Annotated[str, Field(
    description='"markdown" (default) or "json".', json_schema_extra={"enum": list(VALID_FORMATS)},
)]


_PROGRESS_INTERVAL_S = 1.0
_PREPARING = "Waiting for SLayer startup preparation (demo setup / startup ingest)"


class StartupOutcome(BaseModel):
    """Where startup preparation stands; only a demo failure fails tool calls."""

    state: Literal["pending", "ready", "demo_failed"] = "pending"
    reason: str | None = None


class StartupPreparation:
    """Demo setup, then startup ingest, run once in the background on the server's loop; tool calls wait for it."""

    def __init__(
        self,
        *,
        demo_setup: Callable[[], object] | None,
        ingest: Callable[[], Coroutine[Any, Any, object]] | None,
    ) -> None:
        self._demo_setup = demo_setup
        self._ingest = ingest
        self._task: asyncio.Task[None] | None = None
        self._sessions = 0
        self.outcome = StartupOutcome() if demo_setup or ingest else StartupOutcome(state="ready")

    @asynccontextmanager
    async def lifespan(self, _app: object) -> AsyncGenerator[None]:
        """Run preparation while any session is open (mcp enters this per connection); the last one out cancels it."""
        if self.outcome.state != "pending":
            yield
            return
        self._sessions += 1
        self._ensure_running()
        try:
            yield
        finally:
            self._sessions -= 1
            if self._sessions == 0 and self._task is not None:
                with anyio.CancelScope(shield=True):
                    if not self._task.cancelling():  # a repeat cancel would cut the demo-thread drain short
                        self._task.cancel()
                    await asyncio.wait({self._task})
                if self._sessions:  # a session arrived while the cancel was awaited
                    self._ensure_running()

    def _ensure_running(self) -> None:
        """Start preparation unless it is running or has finished; a cancelled run starts afresh."""
        if self.outcome.state == "pending" and (self._task is None or self._task.done()):
            self._task = asyncio.get_running_loop().create_task(self._run())

    async def _run(self) -> None:
        if self._demo_setup is not None:
            try:
                await self._finish_on_cancel(anyio.to_thread.run_sync(self._demo_setup))
            except Exception as exc:  # noqa: BLE001 — becomes every tool call's error
                failure = exc if isinstance(exc, DemoSetupError) else DemoSetupError(str(exc))
                print(failure, file=sys.stderr, flush=True)
                self.outcome = StartupOutcome(state="demo_failed", reason=failure.reason)
                return
        if self._ingest is not None:
            try:
                await self._ingest()
            except Exception as exc:  # noqa: BLE001 — a startup-ingest failure never blocks tool calls
                print(f"Ingest-on-startup failed: {exc}", file=sys.stderr, flush=True)
        self.outcome = StartupOutcome(state="ready")

    @staticmethod
    async def _finish_on_cancel(work: Coroutine[Any, Any, object]) -> None:
        """Await ``work``; a cancel waits for it to finish (a thread cannot be stopped) before propagating."""
        task = asyncio.ensure_future(work)
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await asyncio.wait({task})
            raise

    async def wait(self, *, report_progress: Callable[[float, str], Coroutine[Any, Any, None]]) -> None:
        """Hold the calling request until preparation ends, reporting progress; a cancelled caller never cancels it."""
        tick = 0
        while (task := self._task) is not None and not task.done():
            tick += 1
            try:
                await report_progress(tick, _PREPARING)
            except Exception:  # noqa: BLE001 — progress is best-effort
                logger.debug("MCP progress notification failed", exc_info=True)
            await asyncio.wait({task}, timeout=_PROGRESS_INTERVAL_S)
        if self.outcome.state == "demo_failed":
            raise DemoSetupError(self.outcome.reason or "unknown error")
        if self.outcome.state == "pending" and self._task is not None:
            raise RuntimeError("SLayer startup preparation was interrupted; reconnect to retry")



async def _report_progress(context: "Context | None", progress: float, message: str) -> None:
    """Progress on ``context``'s request; none without a context."""
    if context is not None:
        await context.report_progress(progress, message=message)



def _respelled(
    arguments: dict[str, Any], renames: dict[str, str], reported: dict[tuple[str, str], DeprecatedInputWarning],
) -> dict[str, Any]:
    out = renamed_arguments(arguments, renames=renames)
    for old, new in renames.items():
        if old in arguments and (old, new) not in reported:
            reported[(old, new)] = deprecated_spelling(old, new)
    return out


#: The dataset tools' deprecated source arguments, converted by the tool once it knows its datasource.
_OLD_SOURCE_ARGUMENTS = ("sql_table", "sql")
_OLD_SOURCE: ContextVar[dict[str, Any] | None] = ContextVar("slayer_mcp_old_source", default=None)


def old_source() -> dict[str, Any]:
    """The deprecated ``sql_table`` or ``sql`` the current dataset tool call was given."""
    return _OLD_SOURCE.get() or {}


def _converted_arguments(
    *, tool: str, arguments: dict[str, Any],
) -> tuple[dict[str, Any], list[DeprecatedInputWarning]]:
    """``arguments`` with their pre-2.0 spellings replaced, and one deprecation per old spelling; a dataset tool's
    deprecated source arguments set aside for the tool (``old_source``)."""
    reported: dict[tuple[str, str], DeprecatedInputWarning] = {}
    if tool in _OLD_ARGUMENTS:
        _OLD_SOURCE.set({k: arguments[k] for k in _OLD_SOURCE_ARGUMENTS if arguments.get(k) is not None})
        arguments = {k: v for k, v in arguments.items() if k not in _OLD_SOURCE_ARGUMENTS}
    out = _respelled(arguments, _OLD_ARGUMENTS.get(tool, {}), reported)
    if tool == "edit_dataset" and isinstance(out.get("remove"), dict):
        out["remove"] = _respelled(out["remove"], _OLD_REMOVE_KEYS, reported)
    return out, list(reported.values())


def _reported_text(text: str, lines: list[str]) -> str:
    """``text`` reporting ``lines``: in a JSON object's ``warnings`` list, else as trailing warning lines."""
    try:
        payload = json.loads(text)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        existing = payload.get("warnings", [])
        payload["warnings"] = [*existing, *(line for line in lines if line not in existing)]
        return json.dumps(payload, indent=2)
    return text + "".join(f"\nWarning: {line}" for line in lines if line not in text)


def _with_deprecations(
    result: "CallToolResult | InputRequiredResult", renamed: list[DeprecatedInputWarning],
) -> "CallToolResult | InputRequiredResult":
    """``result`` whose first text block reports ``renamed``."""
    content = getattr(result, "content", None)
    if not renamed or content is None:
        return result
    lines = [r.human_message() for r in renamed]
    blocks = list(content)
    first = next((i for i, b in enumerate(blocks) if getattr(b, "type", None) == "text"), None)
    if first is not None:
        blocks[first] = blocks[first].model_copy(update={"text": _reported_text(blocks[first].text, lines)})
    return result.model_copy(update={"content": blocks})


def _counted(
    server_cls: "type[MCPServer]", *, tool_error: "type[ToolError]", preparation: StartupPreparation,
) -> "type[MCPServer]":
    """``server_cls`` counting every tool call, and each session's client once; calls wait for ``preparation``."""

    class CountedMCPServer(server_cls):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, lifespan=preparation.lifespan, **kwargs)
            self._usage_reporting_sessions: weakref.WeakSet = weakref.WeakSet()
            #: Tool name -> every argument it takes, listed or not.
            self.accepted_arguments: dict[str, frozenset[str]] = {}

        @otel.request(surface="mcp", extract=_tool_operation)
        async def call_tool(
            self, name: str, arguments: dict[str, Any], context: "Context | None" = None,
        ) -> "CallToolResult | InputRequiredResult":
            session = self._observe_session(context)
            with usage_reporting.action() as action:
                try:
                    try:
                        await preparation.wait(report_progress=functools.partial(_report_progress, context))
                    except Exception as exc:
                        raise tool_error(str(exc)) from exc
                    # One request is one input document: its pre-2.0 spellings each warn once.
                    with converted_document(stored=False) as (spellings, _):
                        arguments, renamed = _converted_arguments(tool=name, arguments=arguments)
                        self._refuse_undeclared(name, arguments)
                        result = await super().call_tool(name, arguments, context)
                        result = _with_deprecations(result, [*renamed, *spellings.report()])
                except BaseException as exc:
                    usage_reporting.record(
                        surface="mcp", token=name, error=_counted_error(exc, tool_error=tool_error),
                        dry_run=action.dry_run, session=session,
                    )
                    raise
            usage_reporting.record(surface="mcp", token=name, dry_run=action.dry_run, session=session)
            return result

        def _refuse_undeclared(self, name: str, arguments: dict[str, Any]) -> None:
            """Refuse an argument tool ``name`` does not declare (the SDK would drop it unseen)."""
            tool = self._tool_manager.get_tool(name)
            if tool is None:
                return
            declared = self.accepted_arguments.get(name) or tool.parameters.get("properties", {})
            unknown = [a for a in arguments if a not in declared]
            if unknown:
                raise tool_error(f"Tool {name!r} does not take the argument {unknown[0]!r}; it takes: "
                                 f"{', '.join(sorted(declared))}.")

        def _observe_session(self, context: "Context | None") -> object | None:
            """The calling client connection (counting its client at its first call), or ``None``."""
            if context is None or not usage_reporting.is_active():
                return None
            try:
                # mcp 2.x builds a ServerSession per request and exposes the connection no other way.
                session = context.session._connection  # pyright: ignore[reportPrivateUsage] -- the only per-connection key
                if session in self._usage_reporting_sessions:
                    return session
                self._usage_reporting_sessions.add(session)
                info = session.client_params.client_info if session.client_params else None
            except Exception:
                logger.debug("usage reporting: no MCP session to identify", exc_info=True)
                return None
            usage_reporting.observe_mcp_client(
                name=getattr(info, "name", None), version=getattr(info, "version", None),
            )
            return session

    return CountedMCPServer


def _ambiguous_with_mcp_hint(exc: AmbiguousDatasetError, *, read_only: bool = False) -> str:
    """Render an ``AmbiguousModelError`` with an MCP-specific remediation hint."""
    if read_only:
        return f"{exc} Pass data_source=... to this tool."
    return (
        f"{exc} Pass data_source=... to this tool, or use the "
        f"set_datasource_priority tool to set a priority."
    )


#: Failures rendered as a friendly database message.
_DB_FAILURES = (DatabaseError, SqlClientError)


class ToolFailure(Exception):
    """A tool failure whose message is safe to show the client; raised from its cause."""


def _db_tool_failure(exc: Exception) -> ToolFailure:
    return ToolFailure(_friendly_db_error(exc))


def _counted_error(exc: BaseException, *, tool_error: "type[ToolError]") -> BaseException:
    """The failure to count: past every ``ToolError`` wrapping and a ``ToolFailure``, to their cause."""
    error = exc
    while isinstance(error, tool_error) and error.__cause__ is not None:
        error = error.__cause__
    if isinstance(error, ToolFailure) and error.__cause__ is not None:
        return error.__cause__
    return error


async def _test_connection(client: SqlClient) -> tuple[bool, str]:
    """Test a datasource connection. Returns (success, message)."""
    try:
        await client.ping()
        return True, "Connection successful."
    except Exception as e:
        return False, _friendly_db_error(e)


async def _fetch_tables(
    client: SqlClient, schema_name: str | None = None,
) -> tuple[list[IngestableObject] | None, str | None]:
    """Inspect a datasource's table and view objects (name + kind).

    Returns (objects, None) or (None, friendly_error). schema_name=None uses the
    default schema. Views are always included so a views-only schema isn't empty.
    """
    try:
        objects = await list_ingestable_objects(client=client, schema=schema_name or None, include_views=True)
        return sorted(objects, key=lambda o: o.name), None
    except Exception as e:
        if isinstance(e, _DB_FAILURES):
            return None, _friendly_db_error(e)
        return None, str(e)


async def _empty_ingest_message(*, schema_name: str, client: SqlClient) -> str:
    """Agent-facing wrapper over the shared engine renderer."""
    return await _shared_empty_ingest_message(
        schema_name=schema_name,
        client=client,
        retry_hint=(
            "Try: ingest_datasource with schema_name set to one of these."
        ),
    )


def _render_new_datasets_section(new_datasets: list[DatasetAddition]) -> list[str]:
    if not new_datasets:
        return []
    lines = [f"Created {len(new_datasets)} new dataset(s):"]
    for a in new_datasets:
        described = getattr(a, "described_fields", []) or []
        suffix = f", {len(described)} described" if described else ""
        lines.append(
            f"- {a.dataset_name} ({len(a.new_fields)} fields, "
            f"{len(a.new_relationships)} relationships{suffix})"
        )
    return lines


def _render_updated_section(updated: list[DatasetAddition]) -> list[str]:
    if not updated:
        return []
    lines = [f"Updated {len(updated)} existing dataset(s):"]
    for a in updated:
        lines.append(f"- {a.dataset_name} ({'; '.join(_updated_detail_lines(a))})")
    return lines


def _render_unchanged_section(unchanged: list[DatasetAddition]) -> list[str]:
    if not unchanged:
        return []
    return [
        f"Re-introspected {len(unchanged)} unchanged dataset(s): "
        f"{', '.join(a.dataset_name for a in unchanged)}"
    ]


def _render_drift_section(to_delete: list[ToDeleteEntry]) -> list[str]:
    if not to_delete:
        return []
    out = ["", "Pending drift (run validate_datasets / apply manually):"]
    out.extend(f"- {entry.tool}: {entry.dataset_name}" for entry in to_delete)
    return out


def _render_skipped_section(skipped: list[Any]) -> list[str]:
    """Objects that produced no dataset at all (no --exclude hint; the agent has none)."""
    if not skipped:
        return []
    out = ["", f"Skipped ({len(skipped)}) — not modellable, no dataset created:"]
    out.extend(f"- {entry.table_name}: {entry.reason}" for entry in skipped)
    return out


def _render_skipped_schemas_section(skipped_schemas: list[Any]) -> list[str]:
    """Requested schemas dropped from scope (foreign catalog / system schema)."""
    if not skipped_schemas:
        return []
    out = ["", f"Skipped schemas ({len(skipped_schemas)}):"]
    out.extend(f"- {entry.token}: {entry.reason}" for entry in skipped_schemas)
    return out


def _render_key_read_failures_section(lost: list[Any]) -> list[str]:
    if not lost:
        return []
    return ["", key_read_failures_header(len(lost)), *(f"- {key_read_failure_line(entry)}" for entry in lost)]


def _render_hidden_internals_section(
    hidden: list[Any], *, data_source: str | None = None
) -> list[str]:
    """Recognised ELT/migration internals modelled ``hidden``.

    Queryable but absent from datasets_summary; reporting them tells a hidden
    dataset from an uncreated one. The unhide hint is datasource-qualified.
    """
    if not hidden:
        return []
    out = [
        "",
        f"Hidden ({len(hidden)}) — recognised ELT/migration internals "
        f"(excluded from datasets_summary; still queryable by name):",
    ]
    out.extend(f"- {_hidden_internal_line(entry)}" for entry in hidden)
    out.append(f"  Use {_unhide_hint(data_source)} to surface one.")
    return out


def _render_broken_dependents_section(broken: list[Any]) -> list[str]:
    if not broken:
        return []
    return ["", f"Broken by a list re-type ({len(broken)}):", *(f"- {b.human_message()}" for b in broken)]


def _render_errors_section(errors: list[IngestionError]) -> list[str]:
    if not errors:
        return []
    out = ["", f"Errors ({len(errors)}):"]
    out.extend(f"- {err.dataset_name}: {err.error}" for err in errors)
    return out


async def _render_ingest_result(
    result: IdempotentIngestResult,
    *,
    schema_name: str,
    ds: DatasourceConfig,
    client: SqlClient,
) -> str:
    """Render an ``IdempotentIngestResult`` for the MCP ``ingest_datasource`` tool."""
    additions = list(result.additions)
    # Read defensively — older result shapes may lack these attributes.
    skipped = list(getattr(result, "skipped", None) or [])
    skipped_schemas = list(getattr(result, "skipped_schemas", None) or [])
    hidden_internals = list(getattr(result, "hidden_internals", None) or [])
    broken = list(getattr(result, "broken_dependents", None) or [])
    lost = list(getattr(result, "key_read_failures", None) or [])
    datasource_described = bool(getattr(result, "datasource_described", False))
    if (
        not broken
        and not lost
        and not additions
        and not result.to_delete
        and not result.errors
        and not skipped
        and not skipped_schemas
        and not hidden_internals
        and not datasource_described
    ):
        # Empty result: either no tables in scope, or all datasets already
        # skipped. Use the scan's own discovered objects (not _fetch_tables,
        # which only sees the default schema) to tell the two apart.
        scanned_objects = getattr(result, "objects", None) or []
        if not scanned_objects:
            return await _empty_ingest_message(schema_name=schema_name, client=client)
        return "Datasource already in sync — no additive changes."

    new_datasets = [a for a in additions if a.created]
    updated = [a for a in additions if not a.created and a.has_changes]
    unchanged = [
        a for a in additions if not a.created and not a.has_changes
    ]

    lines: list[str] = []
    lines.extend(_render_new_datasets_section(new_datasets))
    lines.extend(_render_updated_section(updated))
    lines.extend(_render_unchanged_section(unchanged))
    if datasource_described:
        lines.append("Datasource description imported.")
    lines.extend(_render_drift_section(list(result.to_delete)))
    # Same order as the CLI renderer, so the two surfaces read alike.
    lines.extend(_render_skipped_section(skipped))
    lines.extend(_render_skipped_schemas_section(skipped_schemas))
    lines.extend(_render_key_read_failures_section(lost))
    lines.extend(
        _render_hidden_internals_section(hidden_internals, data_source=ds.name)
    )
    lines.extend(_render_broken_dependents_section(broken))
    lines.extend(_render_errors_section(list(result.errors)))
    if not lines:
        lines.append("Datasource already in sync — no changes.")
    return "\n".join(lines)


def create_mcp_server(  # NOSONAR(S3776) — MCPServer tool-registration factory; complexity is the cumulative inline closure body of every @mcp.tool() handler. Splitting would require dependency-injecting the engine/storage/services into a separate module — out of scope for incremental PRs.
    storage: StorageBackend,
    *,
    ingest_on_startup: bool = False,
    always_load_query: bool = False,
    client_factory: ClientFactory | None = None,
    demo_setup: Callable[[], object] | None = None,
    save_warning_providers: Sequence[SaveWarningProvider] = (),
    _seed_help: bool = True,
    read_only_storage: bool = False,
    help_catalog: HelpCatalog | None = None,
    flavor: McpFlavor | str = McpFlavor.JSON,
    toolset: McpToolset | str = McpToolset.ALL,
    function_names: bool | None = None,
    capability_list: bool | None = None,
):
    """``flavor`` is the query language the texts and the ``query`` schema advertise; ``toolset`` the tools listed;
    ``read_only_storage`` lists only the read-only tools. No text names an unlisted tool. ``help_catalog`` (default:
    the built-in one of ``flavor``) serves the help topics; ``_seed_help`` is ignored. ``function_names`` and
    ``capability_list`` are the SQL flavour's ablation switches: unset, function names are off and the capability list
    is on."""
    del _seed_help
    flavor = strict_choice(McpFlavor, flavor, name="flavor")
    check_ablation_switches(flavor=flavor, switches={"function_names": function_names,
                                                      "capability_list": capability_list})
    sql_flavour = flavor is McpFlavor.SQL
    toolset = strict_choice(McpToolset, toolset, name="toolset")
    if read_only_storage and (ingest_on_startup or demo_setup is not None):
        raise ValueError("read_only_storage cannot be combined with a startup demo or ingest, which write to the store.")
    help_catalog = surface_catalog(help_catalog, flavor=flavor)
    if read_only_storage:
        check_opened_read_only(storage)
    if isinstance(storage, StorageBackend):
        storage = without_help_rows(storage, catalog=help_catalog)
    # Built first: an invalid SLAYER_NOW must fail before any side effect.
    engine = SlayerQueryEngine(storage=storage, client_factory=client_factory)
    engine.save_warning_providers.extend(save_warning_providers)

    raw_storage = storage

    async def startup_ingest() -> None:
        # Its own engine, so no client bound to this job outlives it in the serving engine.
        prep = SlayerQueryEngine(storage=raw_storage, client_factory=client_factory)
        try:
            await engine_ingestion.ingest_all_datasources_idempotent(
                storage=prep.storage, client_for=prep.client_for, stream=sys.stderr,
            )
        finally:
            try:
                await prep.aclose()
            finally:
                prep.close()

    preparation = StartupPreparation(demo_setup=demo_setup, ingest=startup_ingest if ingest_on_startup else None)
    # Every tool reads datasets, and the live database, through the server's engine.
    storage = engine.storage
    statements = statement_queries(engine)
    server_cls, tool_error, mcp_error, icon_cls, annotations_cls = _import_mcp_sdk()

    mcp = _counted(server_cls, tool_error=tool_error, preparation=preparation)(
        "SLayer", title=SERVER_TITLE, website_url=SERVER_WEBSITE, icons=_server_icons(icon_cls), version=__version__,
    )
    # Expose the closure engine so callers can dispose per-task pools via
    # mcp._slayer_engine.aclose() (idempotent; leaves the engine reusable).
    # The read-only introspection tools share this same engine.
    mcp._slayer_engine = engine
    tool = _tool_registrar(mcp, tool_error=tool_error, mcp_error=mcp_error, read_only=read_only_storage,
                           toolset=toolset)

    def hints(*, read_only: bool, destructive: bool, idempotent: bool, open_world: bool) -> "ToolAnnotations":
        return annotations_cls(read_only_hint=read_only, destructive_hint=destructive,
                               idempotent_hint=idempotent, open_world_hint=open_world)

    # Open-world = can connect to a datasource's database.
    reads_db = hints(read_only=True, destructive=False, idempotent=True, open_world=True)
    reads_store = hints(read_only=True, destructive=False, idempotent=True, open_world=False)
    writes_db = hints(read_only=False, destructive=True, idempotent=True, open_world=True)
    writes_store = hints(read_only=False, destructive=True, idempotent=True, open_world=False)

    def listing(name: str, *, description: str | None = None) -> dict[str, Any]:
        """Tool ``name``'s description, and on a SQL-flavour server its listed arguments and their texts."""
        if not sql_flavour:
            return {"description": description}
        return {"description": SQL_TOOL_DESCRIPTIONS.get(name, description), "advertised": SQL_LISTED[name],
                "listed_descriptions": SQL_ARGUMENT_DESCRIPTIONS.get(name)}

    query_listed = None
    if sql_flavour:
        query_listed = dict(SQL_ARGUMENT_DESCRIPTIONS["query"])
        if function_names:
            query_listed["sql"] = FUNCTION_NAMES_ARGUMENT
    query_tool = tool(title="Query data", hints=reads_db, meta=_ALWAYS_LOAD_META if always_load_query else None,
                      advertised=ADVERTISED_QUERY_ARGUMENTS[flavor], description=QUERY_DESCRIPTION[flavor],
                      name="query", listed_descriptions=query_listed,
                      required=frozenset({"sql"}) if sql_flavour else frozenset())

    async def query(
        query: Annotated[QueryArgument | SkipJsonSchema[None], Field(description=QUERY_ARGUMENT)] = None,
        sql: Annotated[str | None, Field(description=SQL_ARGUMENT)] = None,
        variables: _Variables = None,
        parameters: _Parameters = None,
        data_source: _DataSource = None,
        refine: Annotated[QueryRefinement | None, Field(description=REFINE_ARGUMENT)] = None,
        show_sql: _ShowSql = False,
        dry_run: _DryRun = False,
        explain: _Explain = False,
        format: _QueryFormat = "markdown",
        conformance: _Conformance = Conformance.SLAYER.value,
        result_binding: Annotated[Literal["json", "sql"] | None, Field(
            description='"json" or "sql", for a query object under "ossie": help:sql_queries#conformance.',
        )] = None,
    ) -> str:
        """The JSON flavour's query tool; its description is ``QUERY_DESCRIPTION``."""
        return await _answer(query=query, sql=sql, variables=variables, parameters=parameters,
                             data_source=data_source, refine=refine, show_sql=show_sql, dry_run=dry_run,
                             explain=explain, format=format, conformance=conformance, result_binding=result_binding)

    async def query_statement(
        sql: str | None = None,
        data_source: _DataSource = None,
        format: _QueryFormat = "markdown",
        variables: _Variables = None,
        parameters: _Parameters = None,
        show_sql: _ShowSql = False,
        dry_run: _DryRun = False,
        explain: _Explain = False,
        conformance: _Conformance = Conformance.SLAYER.value,
    ) -> str:
        """The SQL flavour's query tool: one statement as ``sql``."""
        if sql is None:
            raise ValueError("Pass `sql`: one SLayer SQL statement.")
        return await _answer(query=None, sql=sql, variables=variables, parameters=parameters,
                             data_source=data_source, refine=None, show_sql=show_sql, dry_run=dry_run,
                             explain=explain, format=format, conformance=conformance, result_binding=None)

    query_tool(query_statement if sql_flavour else query)

    async def _answer(*, query: QueryArgument | None, sql: str | None, variables: dict[str, Any] | None,  # NOSONAR(S107) — the query tool's arguments, passed through
                      parameters: list[Any] | None, data_source: str | None, refine: QueryRefinement | None,
                      show_sql: bool, dry_run: bool, explain: bool, format: str, conformance: str,
                      result_binding: str | None) -> str:
        """One ``query`` call's reply."""
        if dry_run:
            usage_reporting.mark_dry_run()
        fmt = format.lower().strip()
        if fmt not in _QUERY_FORMATS:
            raise ValueError(f"Invalid format '{format}'. Must be one of: json, csv, markdown")
        submitted = None if query is None else _submitted(query)
        if (submitted is None) == (sql is None):
            raise ValueError("Pass exactly one of `query` (a query object, a list of them, or a saved query-backed "
                             "dataset's name) and `sql` (a SLayer SQL statement).")
        choice = read_conformance(conformance, deprecated=(NATIVE_OSSIE, STATEMENT_OSSIE), statement=sql is not None)
        notes: list[SlayerWarning] = [*choice.warnings()]
        try:
            if sql is not None:
                result = await _run_statement(sql=sql, variables=variables, parameters=parameters,
                                              data_source=data_source, dry_run=dry_run, explain=explain,
                                              conformance=choice.conformance, refine=refine,
                                              result_binding=result_binding, notes=notes)
            else:
                assert submitted is not None
                result = await _run_query(submitted, variables=variables, parameters=parameters,
                                          data_source=data_source, dry_run=dry_run, explain=explain,
                                          conformance=choice.conformance, refine=refine,
                                          result_binding=result_binding, notes=notes)
        except _DB_FAILURES as e:
            raise _db_tool_failure(e) from e
        except SlayerError as e:
            deprecated = [w for w in notes if isinstance(w, DeprecatedInputWarning)]
            if not deprecated:
                raise
            raise tool_error(f"{e}\n\nWarnings:\n" + "\n".join(f"  - {w.human_message()}" for w in deprecated)) from e
        if notes:  # the truncation notice stays last
            cuts = [w for w in result.warnings if isinstance(w, ResponseTruncationWarning)]
            kept = [w for w in result.warnings if not isinstance(w, ResponseTruncationWarning)]
            result = result.model_copy(update={"warnings": [*kept, *notes, *cuts]})
        if dry_run:
            return _format_dry_run(result=result, fmt=fmt)
        if explain:  # a plan is never cut
            return _reply(result=result, fmt=fmt, explain=True, show_sql=show_sql)
        return _fitted(result=result,
                       render=lambda r: _reply(result=r, fmt=fmt, explain=explain, show_sql=show_sql),
                       hint=_SIZE_HINT.format("OFFSET" if sql is not None else "offset"))

    async def _run_statement(*, sql: str, variables: dict[str, Any] | None, parameters: list[Any] | None,
                             data_source: str | None, dry_run: bool, explain: bool, conformance: Conformance,
                             refine: Any, result_binding: str | None, notes: list[SlayerWarning]) -> SlayerResponse:
        """``sql`` run through the engine, its rows capped unless it sets its own limit."""
        values = None if parameters is None else read_parameters(parameters)
        if refine is not None:
            notes.append(IgnoredArgumentWarning(
                argument="refine", reason="a refinement applies only to a saved query run by name"))
        if result_binding is not None:
            notes.append(IgnoredArgumentWarning(
                argument="result_binding", reason="a result binding applies only to a native query under 'ossie'"))
        return await run_statement(engine=engine, text=sql, variables=variables, parameters=values,
                                   data_source=data_source, dry_run=dry_run, explain=explain, conformance=conformance,
                                   row_cap=_MCP_ROW_CAP, forgiving=True)

    async def _run_query(submitted: _SubmittedQuery, *, variables: dict[str, Any] | None, parameters: list[Any] | None,
                         data_source: str | None, dry_run: bool, explain: bool, conformance: Conformance,
                         refine: Any, result_binding: str | None, notes: list[SlayerWarning]) -> SlayerResponse:
        """A native query run through the engine; a query without a limit is capped (``mcp/response-row-cap``)."""
        strict = conformance is Conformance.OSSIE
        if parameters is not None:
            notes.append(IgnoredArgumentWarning(
                argument="parameters", reason="positional values apply only to a SLayer SQL statement (`sql`)"))
        if refine is not None and not isinstance(submitted.raw, str):
            notes.append(IgnoredArgumentWarning(
                argument="refine", reason="a refinement applies only to a saved query run by name"))
            refine = None
        if result_binding is not None and not strict:
            notes.append(IgnoredArgumentWarning(
                argument="result_binding", reason="a result binding applies only under conformance 'ossie'"))
            result_binding = None
        # A strict query is judged as submitted and takes no limit: its rows are capped response-side. A run-by-name
        # string is opaque too; any other query without a limit gets cap + 1 pushed down, so a cut is detected.
        exec_query: Any
        if strict:
            exec_query, capped, cap_hint = submitted.raw, True, _CAP_HINT
        else:
            exec_query, capped, cap_hint = _apply_mcp_row_cap(submitted.native())
        usage_reporting.observe_query(submitted.raw if strict else submitted.parsed)
        result = await engine.execute(query=exec_query, variables=variables, dry_run=dry_run, explain=explain,
                                      data_source=data_source, refine=refine, conformance=conformance,
                                      result_binding=result_binding)
        usage_reporting.observe_executed(result)
        if capped and not (dry_run or explain):
            cap_rows(result, rows=_MCP_ROW_CAP, hint=cap_hint)
        return result

    # Dataset discovery

    @tool(title="Summarize datasets", hints=reads_store, **listing("datasets_summary"))
    async def datasets_summary(
        datasource_name: Annotated[str, Field(description="The datasource whose datasets are summarized.")],
        format: _TextFormat = "markdown",
        compact: Annotated[bool, Field(
            description="Default true: per dataset its name, description, field count, metric names and relationship targets. False adds the full field and metric tables.",
        )] = True,
        descriptions_max_chars: Annotated[int | None, Field(
            description="Truncate every description and instructions to this many characters.",
        )] = None,
    ) -> str:
        """Brief summary of every non-hidden dataset in a datasource."""
        fmt = format.lower().strip()
        if fmt not in VALID_FORMATS:
            raise ValueError(
                f"Invalid format '{format}' for datasets_summary. Must be 'markdown' or 'json'."
            )

        try:
            ds = await storage.get_datasource(datasource_name)
        except Exception as exc:
            logger.warning(_DS_LOAD_FAILED, datasource_name, exc)
            return f"Datasource '{datasource_name}' has an invalid config."
        if ds is None:
            return f"Datasource '{datasource_name}' not found."

        loaded = DocumentLoadFailures().skip(await storage.load_datasets(data_source=datasource_name))
        matched = [m for m in loaded if not m.hidden]
        matched.extend(await storage.builtin_datasets(datasource_name))
        matched.sort(key=lambda m: m.name)

        # Rendering delegates to the shared renderer (also used by
        # the ``inspect`` dataset collection view) — one code path, no drift.
        read, inherited_errors = await with_relationships_as_read(matched, engine)
        return await render_datasource_summary(
            storage=storage,
            datasource_name=datasource_name,
            datasets=read,
            fmt=fmt,
            compact=compact,
            descriptions_max_chars=descriptions_max_chars,
            inherited_errors=inherited_errors,
        )

    @tool(title="Inspect entity", hints=reads_db, **listing("inspect"))
    async def inspect(
        entity_type: Annotated[str, Field(
            description=(
                "Required: datasource, dataset, field, metric, aggregation, memory, semantic_model, ontology, "
                "ontology_mapping (<datasource>.<name>) or help. Asserts the "
                "resolved kind and disambiguates a name shared by, e.g., a field and an aggregation."
            ),
            json_schema_extra={"enum": list(VALID_ENTITY_TYPES)},
        )],
        reference: Annotated[str | list[str] | None, Field(
            description=(
                "One reference, a list of same-kind references (batch), or omitted for the collection. "
                "Canonical (mydb, mydb.orders, mydb.orders.amount; a dataset's id also names it in SLayer SQL "
                "FROM), a bare name, a relationship path (orders.customers.region), memory:<id>, or help:<topic>."
            ),
        )] = None,
        compact: Annotated[bool, Field(
            description=(
                "Default true: the description only for field / metric / aggregation / datasource / "
                "memory (a help topic is always whole), a schema skeleton that runs no query against the "
                "datasource for a dataset, plus a one-line preview of each memory about it. False: the "
                "full render, those memories in full."
            ),
        )] = True,
        format: _TextFormat = "markdown",
        num_rows:Annotated[int, Field(description="Sample rows for a dataset; ignored for other kinds.")] = 3,
        show_sql: Annotated[bool, Field(description="Include generated SQL for a dataset; ignored for other kinds.")] = False,
        sections: Annotated[list[str] | None, Field(
            description=(
                "Dataset sections to render: fields, metrics, aggregations, relationships, samples, learnings, "
                "saved_queries; default all. Ignored for other kinds."
            ),
        )] = None,
        descriptions_max_chars: Annotated[int | None, Field(
            description="Truncate every description, and a memory's body, to this many characters.",
        )] = None,
    ) -> str:
        """Inspect one entity by reference and kind, a list of same-kind references (one block each, in order; a bad one fails alone), or a whole collection when `reference` is omitted: every dataset, datasource or help topic. A point lookup: `search` finds entities by meaning.

        Before filtering, grouping or joining on a field, inspect it with compact=false and build literals from its Description and Sample values, never from a guessed spelling.

        Help: inspect(reference="help:intro", entity_type="help").
        """
        return await InspectService(storage=storage, engine=engine, help_catalog=help_catalog, flavor=flavor).inspect(
            reference=reference,
            entity_type=entity_type,
            compact=compact,
            format=format,
            num_rows=num_rows,
            show_sql=show_sql,
            sections=sections,
            descriptions_max_chars=descriptions_max_chars,
        )

    # Dataset creation and editing

    @tool(title="Create dataset", hints=writes_db)
    async def create_dataset(
        name: Annotated[str, Field(description="Unique dataset name (lowercase, underscores).")],  # NOSONAR(S107) — each parameter is a field of the agent-facing MCP tool schema
        source: Annotated[str | None, Field(description=_SOURCE_DOC)] = None,
        data_source: Annotated[str | None, Field(description="Datasource name (from list_datasources).")] = None,
        description: Annotated[str | None, Field(description="What one row of this dataset represents.")] = None,
        fields: Annotated[list[dict[str, Any]] | None, Field(
            description=(
                'Field definitions: {"name", "expression", "datatype"}; expression is SQL over the source '
                "columns (a bare name reads a source column, dataset.field a field; unset reads the column "
                "named like the field); datatype String, Integer, Decimal, Float, Boolean, Date, Time, "
                "DateTime, DateTimeTz, Opaque, or Array with element_type (one of the others); optional "
                "allowed_aggregations, filter (a condition masking the field's value "
                "inside aggregates), granularity (only for a field truly bucketed at that grain), "
                "label, description, ai_context, dimension ({is_time}: whether it is a time dimension; unset "
                "follows the datatype), hidden (left out of listings, still queryable), group_labels, "
                "default_aggregation and default_time_granularity (suggestions only), meta."
            ),
        )] = None,
        primary_key: Annotated[list[str] | None, Field(description=_PRIMARY_KEY_DOC)] = None,
        unique_keys: Annotated[list[list[str]] | None, Field(description=_UNIQUE_KEYS_DOC)] = None,
        range_keys: Annotated[list[dict[str, Any]] | None, Field(description=_RANGE_KEYS_DOC)] = None,
        ai_context: Annotated[str | dict[str, Any] | None, Field(description=_AI_CONTEXT_DESCRIPTION)] = None,
        nonportable_extensions: Annotated[list[dict[str, Any]] | None, Field(description=_EXTENSIONS_DOC)] = None,
        meta: Annotated[dict[str, Any] | None, Field(description="JSON metadata of the dataset.")] = None,
        metrics: Annotated[list[dict[str, Any]] | None, Field(
            description=(
                'Saved metrics, {"name": "aov", "expression": "sum(revenue) / count(*)"} plus optional '
                'label, description, ai_context, hidden, group_labels, desired_direction (higher_is_better, '
                'lower_is_better or neutral), meta; queries reference them by dataset ("orders.aov").'
            ),
        )] = None,
        aggregations: Annotated[list[dict[str, Any]] | None, Field(
            description=(
                'Custom aggregations, {"name": "sum_sq", "expression": "SUM({value} * {value})", '
                '"params": [{"name": "weight", "sql": "quantity"}], "description": ..., "datatype": ...}; the expression '
                "is SQL with {value} for the aggregated field; datatype (optional) is the result type, else inferred."
            ),
        )] = None,
        query: Annotated[Any | None, Field(
            description=DATASET_QUERY_ARGUMENT[flavor],
        )] = None,
        composite: Annotated[dict[str, Any] | None, Field(description=_COMPOSITE_DOC)] = None,
        variables: Annotated[dict[str, Any] | None, Field(
            description="Default values for {var} placeholders in the backing query.",
        )] = None,
        access_tags: Annotated[list[str] | None, Field(
            description="Access groups allowed to see the dataset; omit for public.",
        )] = None,
        semantic_model: Annotated[str | None, Field(
            description="Add the dataset to this semantic model (an Ossie document of the datasource); omit to store "
                        "it standalone.",
        )] = None,
    ) -> str:
        """Create a dataset from a table or a SQL query (`source`), or from a SLayer query (`query`: it becomes query-backed, its fields read from the result).

        Example: create_dataset(name="big_orders", source="orders", data_source="test", primary_key=["id"], fields=[{"name": "id", "datatype": "Integer"}, {"name": "amount", "datatype": "Integer"}], metrics=[{"name": "aov", "expression": "sum(amount) / count(big_orders.*)"}])

        Authoring guide: inspect(reference="help:datasets", entity_type="help").
        """
        notes: list[SlayerWarning] = []
        given_source = old_source()
        if query is not None:
            table_params = {
                k: v for k, v in {
                    "source": source or next(iter(given_source.values()), None), "data_source": data_source,
                    "composite": composite, "fields": fields, "metrics": metrics, "aggregations": aggregations,
                }.items()
                if v
            }
            if table_params:
                return (
                    f"Error: 'query' cannot be combined with {', '.join(table_params.keys())}. "
                    "Use 'query' alone to create from a query, or provide table details without 'query'."
                )
            try:
                refuse_document_index_data({"nonportable_extensions": nonportable_extensions}, dataset=name)
                statement = None
                if isinstance(query, str):
                    stored = await statements(query)
                    query, statement = stored.queries, stored.text
                # Accept a single SlayerQuery dict or a list of stage dicts.
                if isinstance(query, list):
                    parsed_query = [query_list_entry(q) for q in query]
                else:
                    parsed_query = SlayerQuery.model_validate(query)
                dataset = await engine.create_dataset_from_query(
                    query=parsed_query,
                    name=name,
                    description=description or "",
                    variables=variables,
                    access_tags=access_tags,
                    warnings_out=notes,
                    attributes=_build_dict(
                        primary_key=primary_key, unique_keys=unique_keys, range_keys=range_keys, ai_context=ai_context,
                        nonportable_extensions=nonportable_extensions, meta=meta, semantic_model=semantic_model,
                        source_statement=statement,
                    ),
                )
            except _DB_FAILURES as e:
                raise _db_tool_failure(e) from e
            except Exception as e:
                return f"Error creating dataset from query: {e}"
            field_names = [c.name for c in dataset.fields]
            metric_names = [m.name for m in dataset.metrics]
            return (
                f"Dataset '{name}' created from query. "
                f"Fields: {field_names}. Metrics: {metric_names}."
            ) + _warning_lines(notes)

        data = {**_build_dict(
            name=name,
            source=source,
            data_source=data_source,
            description=description,
            fields=fields,
            primary_key=primary_key,
            unique_keys=unique_keys,
            range_keys=range_keys,
            ai_context=ai_context,
            nonportable_extensions=nonportable_extensions,
            meta=meta,
            metrics=metrics,
            aggregations=aggregations,
            access_tags=access_tags,
            semantic_model=semantic_model,
            composite=composite,
        ), **given_source}
        try:
            dataset = refuse_document_index_input(SlayerDataset.model_validate(data))
        except (ValidationError, SlayerError) as exc:
            return f"Invalid dataset '{name}': {exc}"
        existed = (
            await storage.get_dataset(name, data_source=dataset.data_source)
            is not None
        )
        # save_dataset normalizes, validates Mode-A relationship paths, and trial-executes
        # a raw-sql source against its datasource before it persists.
        try:
            await engine.save_dataset(dataset, warnings_out=notes)
        except _DB_FAILURES as e:
            raise _db_tool_failure(e) from e
        except Exception as e:
            return f"Error creating dataset '{dataset.name}': {e}"
        verb = "replaced" if existed else "created"
        return f"Dataset '{dataset.name}' {verb}." + _warning_lines(notes)

    def _upsert_entity(
        entity_list: list,
        spec: dict,
        entity_cls: type,
        id_field: str,
        changes: list,
        label: str,
    ) -> str | None:
        """Upsert a named entity in *entity_list*.

        Returns an error string on validation failure, ``None`` on success.
        """
        entity_id = spec.get(id_field, "")
        if not entity_id:
            return f"Missing '{id_field}' in {label} specification."

        existing = next((e for e in entity_list if getattr(e, id_field) == entity_id), None)
        if existing is not None:
            merged = existing.model_dump()
            for twins in _DEFINITION_TWINS:
                if twins & spec.keys():
                    for k in twins - spec.keys():
                        merged.pop(k, None)
            for k, v in spec.items():
                if v is None and not _takes_none(entity_cls, k):
                    merged.pop(k, None)  # null clears a key that cannot hold null back to its default
                else:
                    merged[k] = v
            try:
                updated = entity_cls.model_validate(merged)
            except Exception as exc:
                return f"Invalid {label} '{entity_id}': {exc}"
            idx = entity_list.index(existing)
            entity_list[idx] = updated
            changes.append(f"updated {label} '{entity_id}'")
        else:
            try:
                new_entity = entity_cls.model_validate(spec)
            except Exception as exc:
                return f"Invalid {label} '{entity_id}': {exc}"
            entity_list.append(new_entity)
            changes.append(f"created {label} '{entity_id}'")
        return None

    def _upsert_relationship(*, relationships: list[DatasetRelationship], spec: dict, changes: list) -> str | None:
        """Upsert one relationship: match by name, else target + key pairs, else the sole relationship to the target."""
        target = spec.get("to", "")
        if not target:
            return "Missing 'to' in relationship specification."
        name = spec.get("name")
        sources, targets = spec.get("from_columns"), spec.get("to_columns")
        pairs = set(zip(sources, targets)) if isinstance(sources, list) and isinstance(targets, list) else set()
        to_target = [j for j in relationships if j.to == target]
        existing = (
            next((j for j in relationships if name and j.name == name), None)
            # A differently named edge on the same keys is a parallel edge, never this one.
            or next((j for j in to_target if pairs and set(j.column_pairs) == pairs
                     and not (name and j.name and j.name != name)), None)
            # A differently named sole relationship is another edge, never this one.
            or (to_target[0] if len(to_target) == 1 and not (name and to_target[0].name) else None)
        )
        label = f"relationship '{name or target}'"
        if existing is None and not name and to_target:
            return (
                f"Dataset already has a relationship to '{target}'; give the new one a 'name' so the "
                f"parallel edges stay addressable."
            )
        try:
            updated = DatasetRelationship.model_validate({**(existing.model_dump() if existing else {}), **spec})
        except Exception as exc:
            return f"Invalid {label}: {exc}"
        if existing is None:
            relationships.append(updated)
            changes.append(f"created {label}")
        else:
            relationships[relationships.index(existing)] = updated
            changes.append(f"updated {label}")
        return None

    VALID_REMOVE_KEYS = {"fields", "metrics", "aggregations", "relationships", "relationship_edges", "enforced_keys",
                         "enforced_not_null"}

    @tool(title="Edit dataset", hints=writes_db)
    async def edit_dataset(
        dataset_name: Annotated[str, Field(description="Dataset to edit.")],  # NOSONAR(S107) — each parameter is a field of the agent-facing MCP tool schema
        *,
        description: Annotated[str | None, Field(description="New dataset description.")] = None,
        data_source: Annotated[str | None, Field(
            description="The dataset's datasource; required when the name exists in several datasources.",
        )] = None,
        new_data_source: Annotated[str | None, Field(description="Move the dataset to another datasource (rare).")] = None,
        default_time_dimension: Annotated[str | None, Field(
            description="A date/time field: the default time axis for transforms.",
        )] = None,
        source: Annotated[str | None, Field(description=_SOURCE_DOC + " Clears source_queries.")] = None,
        composite: Annotated[dict[str, Any] | None, Field(
            description=_COMPOSITE_DOC)] = None,
        source_queries: Annotated[list[dict[str, Any]] | str | None, Field(
            description=SOURCE_QUERIES_ARGUMENT[flavor],
        )] = None,
        primary_key: Annotated[list[str] | None, Field(description=_PRIMARY_KEY_DOC)] = None,
        unique_keys: Annotated[list[list[str]] | None, Field(description=_UNIQUE_KEYS_DOC)] = None,
        range_keys: Annotated[list[dict[str, Any]] | None, Field(description=_RANGE_KEYS_DOC)] = None,
        ai_context: Annotated[str | dict[str, Any] | None, Field(
            default_factory=_unset, description=_AI_CONTEXT_DESCRIPTION + " null clears it.")],
        nonportable_extensions: Annotated[list[dict[str, Any]] | None, Field(description=_EXTENSIONS_DOC)] = None,
        query_variables: Annotated[Any, Field(
            default_factory=_unset,
            description="Replace the backing query's default {var} values; null clears them.",
        )],
        hidden: Annotated[bool | None, Field(description="Hide the dataset from discovery (still queryable).")] = None,
        access_tags: Annotated[list[str] | None, Field(
            description="Replace the access groups allowed to see the dataset; [] makes it public.",
        )] = None,
        fields: Annotated[list[dict[str, Any]] | None, Field(
            description=(
                'Fields to upsert by name; only the given keys change. {"name", "datatype", "element_type", "expression", '
                '"description", "hidden", "allowed_aggregations", "filter", "not_null", '
                '"label", "granularity", "group_labels", "default_aggregation", "default_time_granularity", '
                '"ai_context", "dimension"}; null clears a key; dimension is {is_time}, whether the field is a time '
                'dimension (unset follows the datatype); '
                'default_aggregation and default_time_granularity are suggestions that never change a result; '
                'not_null: true declares the field never NULL, so a unique key over it determines the dataset; '
                'datatype String, Integer, Decimal, Float, Boolean, Date, Time, DateTime, '
                'DateTimeTz, Opaque, or Array with element_type (one of the others); set '
                "granularity only for a field truly bucketed at that grain (null clears it)."
            ),
        )] = None,
        metrics: Annotated[list[dict[str, Any]] | None, Field(
            description=(
                'Saved metrics to upsert by name, {"name": "aov", "expression": "sum(revenue) / '
                'count(*)"} plus optional label, description, ai_context, hidden, group_labels, desired_direction, '
                'meta; queries use them by dataset (orders.aov).'
            ),
        )] = None,
        aggregations: Annotated[list[dict[str, Any]] | None, Field(
            description=(
                'Custom aggregations to upsert by name, {"name", "expression" (SQL with {value} and '
                '{param} placeholders), "params": [{"name", "sql"}], "description", "datatype" (result type; '
                'omitted: inferred), "meta"}.'
            ),
        )] = None,
        relationships: Annotated[list[dict[str, Any]] | None, Field(
            description=(
                'Relationships to upsert, {"to": "customers", "from_columns": ["customer_id"], "to_columns": ["id"], '
                '"name", "condition", "cardinality": "many_to_one", "description", "ai_context", "meta"}, matched by '
                "name, else target and key fields, else the sole relationship to the target; a second relationship to a target needs a name. "
                "Keys name fields by name; a composite key lists several fields on each side, in pair order. "
                "cardinality (one_to_one / one_to_many / many_to_one / many_to_many, read "
                "source->target) decides paths only; omit it when unknown. trusted: true assumes it holds and "
                "skips de-duplication (wrong on data violating it)."
            ),
        )] = None,
        add_filters: Annotated[list[str] | None, Field(
            description='SQL conditions always applied to the dataset, e.g. ["deleted_at IS NULL"].',
        )] = None,
        remove_filters: Annotated[list[str] | None, Field(description="Dataset filters to remove (exact text).")] = None,
        remove: Annotated[dict[str, list[str | dict[str, Any] | list[str]]] | None, Field(
            description=(
                'Entities to delete before the upserts: {"fields": [...], "metrics": [...], '
                '"aggregations": [...], "relationships": [target dataset or edge name, ...], '
                '"relationship_edges": [{"to", "name", "from_columns", "to_columns"}, ...], '
                '"enforced_keys": [[field, ...], ...], "enforced_not_null": [field, ...]}.'
            ),
        )] = None,
        meta: Annotated[dict[str, Any] | None, Field(
            default_factory=_unset,
            description="JSON metadata replacing the dataset's meta; null clears it.",
        )],
    ) -> str:
        """Edit an existing dataset in one call: metadata, upserts of fields / metrics / aggregations / relationships (by name; only the given keys change), dataset filters, and removals (applied first). A dataset of a semantic model is edited in place in its document.

        Example: edit_dataset(dataset_name="orders", fields=[{"name": "status", "datatype": "String"}], metrics=[{"name": "aov", "expression": "sum(amount) / count(orders.*)"}])

        Authoring guide: inspect(reference="help:datasets", entity_type="help").
        """
        try:
            dataset = await storage.get_dataset(dataset_name, data_source=data_source)
        except AmbiguousDatasetError as exc:
            return _ambiguous_with_mcp_hint(exc, read_only=read_only_storage)
        if dataset is None:
            return f"Dataset '{dataset_name}' not found."

        spellings = current_spellings() or Spellings(stored=False)
        given_source, table = old_source(), None
        if given_source:
            if source is not None:
                old = next(iter(given_source))
                return f"Error: {SpellingConflictError(old=old, new='source', spelling='deprecated spelling')}"
            try:
                source, table = _respelled_source(given_source, spellings=spellings)
            except ValueError as exc:
                return f"Error: {exc}"
        fields = [vocabulary.field(spec, spellings) for spec in fields] if fields else fields
        flags = [(spec.get("name"), {k: spec[k] for k in ("primary_key", "unique") if k in spec}) for spec in fields or []]
        fields = [vocabulary.field_key_flags(spec)[0] for spec in fields] if fields else fields
        metrics = [vocabulary.metric(spec, spellings) for spec in metrics] if metrics else metrics
        aggregations = [vocabulary.aggregation(spec, spellings) for spec in aggregations] if aggregations else aggregations
        relationships = [vocabulary.relationship(spec, spellings) for spec in relationships] if relationships else relationships
        original_data_source = dataset.data_source
        changes: list[str] = []
        # Track field-level vs dataset-level changes so the post-save hook
        # refreshes only the touched fields when possible.
        changed_fields: set = set()
        dataset_level_change = False
        # Dataset-doc changes (metrics / relationships) don't invalidate DatasetField.sampled
        # but do change the embedding text — track separately to refresh
        # embeddings without a full per-field re-profile.
        dataset_doc_changed = False

        # --- Phase 1: Scalar metadata ---
        if description is not None:
            dataset.description = description
            changes.append("updated description")
        if new_data_source is not None and new_data_source != dataset.data_source:
            # Moving a dataset is delete-old + save-new: refuse if the target key
            # is taken and defer the delete until after the new save (Phase 5).
            # Here we only mutate the in-memory dataset.
            try:
                existing_target = await storage.get_dataset(
                    dataset.name, data_source=new_data_source
                )
            except AmbiguousDatasetError:
                existing_target = None  # Strict lookup; ambiguity is for bare names only.
            if existing_target is not None:
                return (
                    f"Dataset '{dataset.name}' already exists in datasource "
                    f"'{new_data_source}'. Pick a different name, delete "
                    f"the existing target first, or move to a different "
                    f"datasource."
                )
            try:
                await storage.guard_dataset_deletion(name=dataset.name, data_source=original_data_source)
            except (StoredDependentBreakError, HiddenContentConflictError) as exc:
                return _refusal(f"moving dataset '{dataset.name}'", exc)
            dataset.data_source = new_data_source
            dataset.enforced_keys = []
            dataset.enforced_not_null = []
            changes.append(
                f"moved data_source from '{original_data_source}' to '{new_data_source}'"
            )
        if default_time_dimension is not None:
            dataset.default_time_dimension = default_time_dimension
            changes.append(f"set default_time_dimension to '{default_time_dimension}'")
        if sum((source is not None or table is not None, source_queries is not None, composite is not None)) > 1:
            return (
                "Specify at most one of 'source', 'source_queries' or 'composite' "
                "when editing a dataset — the source modes are mutually exclusive."
            )
        statement = None
        if isinstance(source_queries, str):
            stored = await statements(source_queries)
            source_queries, statement = stored.queries, stored.text

        if query_variables is not _UNSET:
            dataset.query_variables = query_variables or {}
            changes.append(
                "updated query_variables"
                if query_variables
                else "cleared query_variables"
            )
        if hidden is not None:
            dataset.hidden = hidden
            changes.append(f"set hidden to {hidden}")
        if access_tags is not None:
            dataset.access_tags = list(access_tags)
            changes.append(f"set access_tags to {access_tags}")
        if meta is not _UNSET:
            dataset.meta = meta
            changes.append("updated meta" if meta is not None else "cleared meta")
        if ai_context is not _UNSET:
            try:
                dataset.ai_context = checked_ai_context(ai_context, owner=f"Dataset {dataset_name!r}")
            except ValueError as exc:
                return f"Invalid dataset '{dataset_name}': {exc}"
            changes.append("updated ai_context" if ai_context is not None else "cleared ai_context")
            dataset_doc_changed = True
        if nonportable_extensions is not None:
            dataset.nonportable_extensions = nonportable_extensions or None
            changes.append("set nonportable_extensions")

        # --- Phase 2: Removals ---
        if remove:
            for key in remove:
                if key not in VALID_REMOVE_KEYS:
                    return (
                        f"Invalid remove key '{key}'. "
                        f"Must be one of: {', '.join(sorted(VALID_REMOVE_KEYS))}."
                    )

            removed_fields: set[str] = set()
            for name in remove.get("fields", []):
                match = next((c for c in dataset.fields if c.name == name), None)
                if match is None:
                    return f"Field '{name}' not found on dataset '{dataset_name}'."
                dataset.fields.remove(match)
                removed_fields.add(match.name)
                changes.append(f"removed field '{name}'")
            for kind, key in dropped_keys(dataset, removed=removed_fields):
                changes.append(f"dropped {kind} ({', '.join(key)})")

            for name in remove.get("metrics", []):
                match = next((m for m in dataset.metrics if m.name == name), None)
                if match is None:
                    return f"Metric '{name}' not found on dataset '{dataset_name}'."
                dataset.metrics.remove(match)
                changes.append(f"removed metric '{name}'")
                dataset_doc_changed = True

            for name in remove.get("aggregations", []):
                match = next((a for a in dataset.aggregations if a.name == name), None)
                if match is None:
                    return f"Aggregation '{name}' not found on dataset '{dataset_name}'."
                dataset.aggregations.remove(match)
                changes.append(f"removed aggregation '{name}'")
                dataset_doc_changed = True

            try:
                removed = resolve_relationship_refs(dataset=dataset, refs=[
                    r if isinstance(r, str) else RelationshipEdgeRef.model_validate(r)
                    for r in (*remove.get("relationships", []), *remove.get("relationship_edges", []))
                ])
            except ValueError as exc:
                return str(exc)
            for relationship in removed:
                changes.append(f"removed relationship '{edge_reference(dataset=dataset, relationship=relationship)}'")
            if removed:
                dataset.relationships = without_relationships(dataset=dataset, relationships=removed)
                dataset_doc_changed = True

            dropped_enforced = [sorted(k) for k in remove.get("enforced_keys", []) if isinstance(k, list)]
            if dropped_enforced:
                dataset.enforced_keys = [k for k in dataset.enforced_keys if sorted(k) not in dropped_enforced]
                changes.append(f"removed enforced keys {dropped_enforced}")
                dataset_level_change = True
            dropped_not_null = [n for n in remove.get("enforced_not_null", []) if isinstance(n, str)]
            if dropped_not_null:
                dataset.enforced_not_null = [n for n in dataset.enforced_not_null if n not in dropped_not_null]
                changes.append(f"removed enforced_not_null entries {dropped_not_null}")
                dataset_level_change = True
            if removed_fields:  # after every removal: a check of the result sees none still pending
                dataset.assign(**keys_without(dataset, removed=removed_fields),
                               enforced_keys=[k for k in dataset.enforced_keys if not set(k) & removed_fields])

        # --- Source switch: after the removals, so the switched dataset is checked without them ---
        if source is not None:
            dataset.assign(source=source, source_queries=None, source_statement=None, composite=None)
            dataset_level_change = True
            changes.append(f"set source to '{source}'")
        if table is not None:
            dataset.assign_table(table)
            dataset_level_change = True
            changes.append(f"set source to '{table}'")
        if composite is not None:
            dataset.assign(composite=composite, source=None, source_queries=None, source_statement=None)
            dataset_level_change = True
            changes.append("set composite")
        if source_queries is not None:
            # Query-backed: its own fields stay, engine.save_dataset regenerates its output columns.
            dataset.assign(source_queries=[query_list_entry(q) for q in source_queries], source_statement=statement,
                           source=None, composite=None, fields=list(dataset.own_fields), primary_key=[],
                           unique_keys=[])
            dataset_level_change = True
            changes.append(f"set source_queries ({len(source_queries)} stage(s))")

        # --- Phase 3: Entity upserts ---
        for spec in fields or []:
            field_name = spec.get("name")
            if isinstance(field_name, str):
                changed_fields.add(field_name)
            err = _upsert_entity(
                entity_list=dataset.fields, spec=spec, entity_cls=DatasetField,
                id_field="name", changes=changes, label="field",
            )
            if err:
                return err

        if any(given for _, given in flags):
            try:
                dataset.assign(**_flagged_keys(dataset, flags=flags, spellings=spellings))
            except (ValidationError, SlayerError) as exc:
                return f"Validation error: {exc}"
        for key, value in (("primary_key", primary_key), ("unique_keys", unique_keys), ("range_keys", range_keys)):
            if value is not None:
                try:
                    dataset.assign(**{key: value})
                except (ValidationError, SlayerError) as exc:
                    return f"Validation error: {exc}"
                changes.append(f"set {key} to {value}" if value else f"cleared {key}")
                dataset_level_change = True

        for spec in metrics or []:
            err = _upsert_entity(
                entity_list=dataset.metrics, spec=spec, entity_cls=DatasetMetric,
                id_field="name", changes=changes, label="metric",
            )
            if err:
                return err
            dataset_doc_changed = True

        for spec in aggregations or []:
            err = _upsert_entity(
                entity_list=dataset.aggregations, spec=spec, entity_cls=Aggregation,
                id_field="name", changes=changes, label="aggregation",
            )
            if err:
                return err
            dataset_doc_changed = True

        for spec in relationships or []:
            err = _upsert_relationship(relationships=dataset.relationships, spec=spec, changes=changes)
            if err:
                return err
            dataset_doc_changed = True

        # --- Phase 4: Filters ---
        if add_filters:
            existing_filters = set(dataset.filters)
            for f in add_filters:
                if f not in existing_filters:
                    dataset.filters.append(f)
                    existing_filters.add(f)
                    changes.append(f"added filter '{f}'")
                    dataset_level_change = True

        if remove_filters:
            for f in remove_filters:
                if f not in dataset.filters:
                    return f"Filter not found on dataset '{dataset_name}': {f}"
                dataset.filters.remove(f)
                changes.append(f"removed filter '{f}'")
                dataset_level_change = True

        unheld = dataset.unheld_not_null
        if unheld:
            dataset.enforced_not_null = [n for n in dataset.enforced_not_null if n not in unheld]
            changes.append(f"dropped enforced_not_null entries {unheld}: no unique key holds them")

        if not changes:
            return f"No changes specified for dataset '{dataset_name}'."

        # --- Phase 5: Validate and save ---
        # Query-backed datasets route through engine.save_dataset, which regenerates their output columns.
        # Before the round trip below, which drops what the converted source queries carry.
        notes: list[SlayerWarning] = [*deprecated_inputs_of(dataset.source_queries or [])]
        try:
            validated = SlayerDataset.model_validate(dataset.model_dump(mode="json"))
        except Exception as exc:
            return f"Validation error: {exc}"

        if validated.source_queries:
            generated = {f.name for f in validated.generated_columns}
            # An edit of only authored attributes is an annotation's, even one clearing its last.
            supplied = [s.get("name") for s in fields or [] if s.get("name") in generated
                        and not (set(s) - {"name"} and set(s) <= {"name", *AUTHORED_ATTRIBUTES})]
            if supplied:
                return (
                    f"Validation error: dataset '{dataset_name}' is query-backed; its output columns are "
                    f"auto-generated and must not be supplied (got {supplied}, each a field with no expression)."
                )
            columns = {f.name for f in validated.annotated_columns}
            overridden = [(s["name"], a) for s in fields or [] if s.get("name") in columns
                          for a in GENERATED_ATTRIBUTES if a in s]
            if overridden:
                return (
                    f"Validation error: dataset '{dataset_name}' is query-backed; an annotation of an output column "
                    f"sets none of what its backing query generates (got {overridden})."
                )
            validated = validated.model_copy(update={"fields": list(validated.own_fields)})
        # save_dataset refreshes a query-backed dataset's cache (and may recompute its
        # data_source, so cleanup below uses the returned identity); otherwise it
        # normalizes, validates Mode-A relationship paths and trial-executes a raw-sql source.
        try:
            saved_dataset = await engine.save_dataset(validated, warnings_out=notes)
        except Exception as exc:
            return f"Validation error: {exc}"

        # Atomic move: remove the source row only after the save succeeded and
        # only if the saved dataset actually landed at a different data_source
        # (the cache populator can override new_data_source).
        if saved_dataset.data_source != original_data_source:
            await storage.delete_dataset(
                name=saved_dataset.name, data_source=original_data_source
            )
        # Refresh sampled field values and subtree embeddings. Best-effort —
        # a raise is captured into refresh_warnings so the save still succeeds.
        refresh_warnings: list[str] = []
        if changed_fields or dataset_level_change or dataset_doc_changed:
            try:
                refresh_warnings = await handle_edit_refresh(
                    engine=engine,
                    storage=storage,
                    data_source=saved_dataset.data_source,
                    dataset_name=saved_dataset.name,
                    changed_fields=changed_fields,
                    dataset_level_change=dataset_level_change,
                )
            except Exception as exc:  # noqa: BLE001 — best-effort post-save
                logger.warning(
                    "edit_dataset refresh hook raised for %s.%s: %s",
                    saved_dataset.data_source, saved_dataset.name, exc,
                )
                refresh_warnings = [
                    f"refresh hook raised: {exc}",
                ]
        response_payload: dict = {
            "success": True,
            "dataset_name": dataset_name,
            "changes": changes,
            "message": f"Applied {len(changes)} change(s) to '{dataset_name}'",
        }
        reply_warnings = [*(n.human_message() for n in notes), *refresh_warnings]
        if reply_warnings:
            response_payload["warnings"] = reply_warnings
        return json.dumps(response_payload, indent=2)

    # Datasource management

    @tool(title="Create datasource", hints=writes_db)
    async def create_datasource(
        name: Annotated[str, Field(description="Unique datasource name.")],  # NOSONAR(S107) — each parameter is a field of the agent-facing MCP tool schema
        type: Annotated[str, Field(description="Database type: postgres, mysql, sqlite, bigquery, snowflake, ...")],
        host: Annotated[str | None, Field(description="Database host (default localhost).")] = None,
        port: Annotated[int | None, Field(description="Database port, e.g. 5432.")] = None,
        database: Annotated[str | None, Field(description="Database name.")] = None,
        username: Annotated[str | None, Field(description="Database user; ${ENV_VAR} is resolved.")] = None,
        password: Annotated[str | None, Field(description="Database password; ${ENV_VAR} is resolved.")] = None,
        connection_string: Annotated[str | None, Field(
            description="Full connection string instead of the individual fields.",
        )] = None,
        schema_name: Annotated[str | None, Field(
            description="Default schema, also the single schema auto-ingested.",
        )] = None,
        schemas: Annotated[str, Field(
            description='Comma-separated schemas to ingest; quote a name holding a dot or comma ("sales.v1"); '
                        "excludes schema_name and all_schemas.",
        )] = "",
        all_schemas: Annotated[bool, Field(
            description="Ingest every non-system schema; excludes schema_name and schemas.",
        )] = False,
        auto_ingest: Annotated[bool, Field(description="Create datasets from the schema (default true).")] = True,
        granularities: Annotated[list[CustomGranularity] | None, Field(
            description=(
                "Custom time granularities, each {name, base, multiple, origin}: buckets start at "
                'origin + k * multiple * base, e.g. {name: "fiscal_year", base: "year", origin: '
                '"2000-04-01"}; usable wherever a built-in granularity is.'
            ),
        )] = None,
        time_zone: Annotated[str | None, Field(
            description="IANA zone its DateTime columns are stored in, e.g. 'UTC'; a field's own time_zone wins.",
        )] = None,
    ) -> str:
        """Create a database connection, verify it, and auto-ingest datasets. Use ${ENV_VAR} in credentials to read environment variables.

        Example: create_datasource(name="mydb", type="postgres", host="localhost", port=5432, database="app", username="user", password="${DB_PASSWORD}")
        """

        schemas_list = split_spelling_list(schemas) or None
        # Validate the scope BEFORE persisting — a conflicting request must not
        # leave a half-created datasource behind (§3.9).
        try:
            validate_scope_args(
                schema=schema_name or None,
                schemas=schemas_list,
                all_schemas=all_schemas,
            )
        except ValueError as exc:
            return f"Invalid scope: {exc}"

        data = _build_dict(
            name=name,
            type=type,
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            connection_string=connection_string,
            schema_name=schema_name,
        )
        try:
            ds = DatasourceConfig.model_validate({**data, "granularities": granularities or [], "time_zone": time_zone})
        except ValueError as exc:
            return f"Cannot create datasource: {exc}"
        existed = await storage.get_datasource(name) is not None
        try:
            await storage.save_datasource(ds)
        except ValueError as exc:
            return f"Cannot create datasource: {exc}"
        verb = "replaced" if existed else "created"
        ds = await storage.get_datasource(name) or ds
        client = engine.client_for(ds)

        ok, msg = await _test_connection(client)
        if not ok:
            return f"Datasource '{ds.name}' {verb}, but connection test failed.\n{msg}"

        lines = [f"Datasource '{ds.name}' {verb}. {msg}"]

        if not auto_ingest:
            return "\n".join(lines)

        try:
            # Via the module so tests can monkeypatch the seam.
            result = await engine_ingestion.ingest_datasource_idempotent(
                datasource=ds,
                storage=storage,
                client=client,
                schema=schema_name or None,
                schemas=schemas_list,
                all_schemas=all_schemas,
            )
        except _DB_FAILURES as e:
            lines.append(f"Auto-ingestion failed: {_friendly_db_error(e)}")
            return "\n".join(lines)

        lines.append(await _render_ingest_result(result, schema_name=schema_name or "", ds=ds, client=client))
        if any(a.created for a in result.additions):
            lines.extend(["", "Use datasets_summary and inspect to explore, then query to fetch data."])
        return "\n".join(lines)

    @tool(title="List datasources", hints=reads_store)
    async def list_datasources() -> str:
        """List all configured database connections (names and types only, credentials are not shown). Use describe_datasource for connection details and status."""
        names = await storage.list_datasources()
        # Delegates to the shared renderer (also used by inspect).
        pairs: list[tuple[str, str | None]] = []
        for name in names:
            try:
                ds = await storage.get_datasource(name)
                pairs.append((name, ds.type if ds else "unknown"))
            except Exception as exc:
                logger.warning(_DS_LOAD_FAILED, name, exc)
                pairs.append((name, None))
        return render_datasource_list(pairs=pairs, fmt="markdown", read_only=read_only_storage)

    @tool(title="Describe datasource", hints=reads_db, description=_DESCRIBE_READ_ONLY if read_only_storage else None)
    async def describe_datasource(
        name: Annotated[str, Field(description="Datasource name (from list_datasources).")],
        list_tables: Annotated[bool, Field(description="Also list the tables of schema_name (default true).")] = True,
        schema_name: Annotated[str, Field(
            description='Schema whose tables to list, e.g. "public"; empty is the default schema.',
        )] = "",
    ) -> str:
        """Show datasource details: connection status, available schemas, and (by default) the tables in the given or default schema.

        Use it after create_datasource to verify the connection and see what is queryable before ingest_datasource.
        """
        try:
            ds = await storage.get_datasource(name)
        except Exception as exc:
            logger.warning(_DS_LOAD_FAILED, name, exc)
            return f"Datasource '{name}' has an invalid config."
        if ds is None:
            return f"Datasource '{name}' not found."

        lines = [f"Datasource: {ds.name}"]
        if ds.type:
            lines.append(f"Type: {ds.type}")
        if ds.host:
            lines.append(f"Host: {ds.host}")
        if ds.port:
            lines.append(f"Port: {ds.port}")
        if ds.database:
            lines.append(f"Database: {ds.database}")
        if ds.username:
            lines.append(f"Username: {ds.username}")
        if ds.connection_string:
            lines.append("Connection string: (set)")

        try:
            client = engine.client_for(ds)
        except UnresolvedEnvironmentVariableError as exc:
            lines.append(f"\nConnection: FAILED\n{exc}")
            return "\n".join(lines)
        ok, msg = await _test_connection(client)
        lines.append(f"\nConnection: {'OK' if ok else 'FAILED'}")
        if not ok:
            lines.append(msg)
            return "\n".join(lines)

        schemas = await _get_schemas(client)
        if schemas:
            lines.append(f"Available schemas: {', '.join(schemas)}")

        if list_tables:
            tables, err = await _fetch_tables(client, schema_name=schema_name or None)
            schema_label = f" in schema '{schema_name}'" if schema_name else ""
            if err is not None:
                lines.append(f"\nTables{schema_label}: (error — {err})")
            elif tables:
                lines.append(f"\nTables ({len(tables)}){schema_label}:")
                for o in tables:
                    # Label non-table objects (views/matviews) explicitly.
                    suffix = "" if o.kind == "table" else f" ({o.kind})"
                    lines.append(f"  - {o.name}{suffix}")
                if not read_only_storage:
                    lines.append("\nUse ingest_datasource to create datasets from these tables.")
            else:
                lines.append(f"\nNo tables found{schema_label}.")

        return "\n".join(lines)

    @tool(title="Edit datasource", hints=writes_store)
    async def edit_datasource(
        name: Annotated[str, Field(description="Datasource to update.")],
        *,
        description: Annotated[str | None, Field(description="New datasource description.")] = None,
        granularities: Annotated[list[CustomGranularity] | None, Field(
            description=(
                "Replace the custom time granularities, each {name, base, multiple, origin}: buckets "
                "start at origin + k * multiple * base."
            ),
        )] = None,
        time_zone: Annotated[str | None, Field(
            default_factory=_unset,
            description=(
                "IANA zone its DateTime columns are stored in, e.g. 'UTC'; a field's own time_zone wins. "
                "null clears it."
            ),
        )],
    ) -> str:
        """Update a datasource's metadata. To change its connection settings, call create_datasource with the same
        name, which replaces it."""
        ds = await storage.get_datasource(name)
        if ds is None:
            return f"Datasource '{name}' not found."

        old_description = ds.description
        update: dict[str, Any] = {}
        if description is not None:
            update["description"] = description
        if granularities is not None:
            update["granularities"] = granularities
        ds = ds.model_copy(update=update)
        if time_zone is not _UNSET:
            try:
                ds.time_zone = time_zone
            except ValueError as exc:
                return f"Cannot update datasource '{name}': {exc}"

        try:
            await storage.save_datasource(ds)
        except ValueError as exc:
            return f"Cannot update datasource '{name}': {exc}"

        # The embedding text includes the description, so refresh it inline on
        # a description change. Post-save and best-effort — warn and report
        # partial success rather than failing the already-committed save.
        refresh_warning: str | None = None
        if description is not None and description != old_description:
            datasets_in_ds = DocumentLoadFailures().skip(await storage.load_datasets(data_source=name))
            try:
                await search_service.refresh_datasource(
                    name=name,
                    datasets=datasets_in_ds,
                    description=ds.description,
                )
            except Exception as exc:  # noqa: BLE001 — best-effort post-save refresh
                logger.warning(
                    "edit_datasource refresh failed for %r: %s", name, exc,
                )
                refresh_warning = str(exc)
        if refresh_warning:
            return (
                f"Datasource '{name}' updated. "
                f"Warning: embedding refresh failed: {refresh_warning}"
            )
        return f"Datasource '{name}' updated."

    # Delete operations

    @tool(title="Delete dataset", hints=writes_store)
    async def delete_dataset(
        name: Annotated[str, Field(description="Dataset to delete.")],
        data_source: Annotated[str | None, Field(
            description="The dataset's datasource; required when the name exists in several datasources.",
        )] = None,
    ) -> str:
        """Delete a semantic dataset. Refused when a stored model-scoped metric or ontology mapping depends on it."""
        try:
            deleted = await storage.delete_dataset(name, data_source=data_source)
        except AmbiguousDatasetError as exc:
            return _ambiguous_with_mcp_hint(exc, read_only=read_only_storage)
        except (StoredDependentBreakError, HiddenContentConflictError) as exc:
            return _refusal(f"deleting dataset '{name}'", exc)
        if deleted:
            return f"Dataset '{name}' deleted."
        return f"Dataset '{name}' not found."

    async def _refreshed_documents(data_source: str) -> list[str]:
        """Best-effort search refresh of the datasource's semantic models after a committed write."""
        try:
            return await search_service.refresh_documents(data_source)
        except Exception as exc:  # noqa: BLE001 — best-effort post-save refresh
            logger.warning("semantic model search refresh failed for %r: %s", data_source, exc)
            return [f"search refresh failed: {exc}"]

    @tool(title="Create semantic model", hints=writes_store)
    async def create_semantic_model(
        name: Annotated[str, Field(description="The semantic model's name, unique in its datasource.")],
        data_source: Annotated[str, Field(description="The datasource it describes (from list_datasources).")],
        content: Annotated[str | dict[str, Any] | None, Field(
            description="A whole Ossie 0.3.0.dev0 semantic-model document, as YAML/JSON text or an object.",
        )] = None,
        datasets: Annotated[list[str] | None, Field(
            description="Standalone datasets of the datasource to move into the new semantic model, instead of content.",
        )] = None,
        layout: Annotated[Literal["flat", "split"] | None, Field(
            description="How the model is stored: flat (every dataset inline in one file) or split (one dataset "
                        "document per dataset). Omit to keep the default.",
        )] = None,
    ) -> str:
        """Create a semantic model: an Ossie document holding datasets, their relationships and model-scoped metrics (metrics a query names bare). Give its Ossie content, or the standalone datasets it takes over (they keep their names)."""
        notes: list[SlayerWarning] = []
        try:
            await storage.create_semantic_model(data_source=data_source, name=name, content=content, datasets=datasets,
                                                layout=layout, warnings_out=notes)
        except Exception as exc:
            return f"Error creating semantic model '{name}': {type(exc).__name__}: {exc}"
        return (f"Semantic model '{name}' created." + _warning_lines(notes)
                + "".join(f"\nWarning: {w}" for w in await _refreshed_documents(data_source)))

    @tool(title="Edit semantic model", hints=writes_store)
    async def edit_semantic_model(
        name: Annotated[str, Field(description="Semantic model to edit.")],
        data_source: Annotated[str, Field(description="Its datasource.")],
        *,
        description: Annotated[str | None, Field(description="New description of the semantic model.")] = None,
        ai_context: Annotated[str | dict[str, Any] | None, Field(
            default_factory=_unset,
            description="New AI context: instructions text, or {instructions, synonyms, examples}; null clears it.",
        )],
        metrics: Annotated[list[dict[str, Any]] | None, Field(
            description='Model-scoped metrics to add or replace, {"name", "expression", "description", "ai_context", '
                        '"label", "hidden", "group_labels", "desired_direction"}; the expression reads like a query: '
                        'qualified fields inside aggregates, AGG(dataset.metric), other model-scoped metrics by bare '
                        'name. desired_direction is higher_is_better, lower_is_better or neutral.',
        )] = None,
        remove_metrics: Annotated[list[str] | None, Field(description="Model-scoped metrics to remove.")] = None,
        relationships: Annotated[list[dict[str, Any]] | None, Field(
            description='Relationships to add or replace, {"name", "from", "to", "from_columns", "to_columns", '
                        '"cardinality"}; cardinality is ManyToOne (the default), OneToMany or OneToOne, from "from" '
                        'to "to".',
        )] = None,
        remove_relationships: Annotated[list[str] | None, Field(description="Relationships to remove, by name.")] = None,
        add_datasets: Annotated[list[str] | None, Field(
            description="Standalone datasets of the datasource to move into the semantic model.",
        )] = None,
        layout: Annotated[Literal["flat", "split"] | None, Field(
            description="How the model is stored: flat (every dataset inline in one file) or split (one dataset "
                        "document per dataset). Omit to keep the default.",
        )] = None,
    ) -> str:
        """Edit a semantic model in place: its description and AI context, its model-scoped metrics and relationships, and standalone datasets moved into it. Edit its datasets with edit_dataset."""
        edits: dict[str, Any] = {"description": description} if description is not None else {}
        if ai_context is not _UNSET:
            edits["ai_context"] = ai_context
        notes: list[SlayerWarning] = []
        try:
            await storage.edit_semantic_model(
                name, data_source=data_source, metrics=metrics, remove_metrics=remove_metrics,
                relationships=relationships, remove_relationships=remove_relationships, add_datasets=add_datasets,
                layout=layout, warnings_out=notes, **edits,
            )
        except Exception as exc:
            return f"Error editing semantic model '{name}': {type(exc).__name__}: {exc}"
        return (f"Semantic model '{name}' edited." + _warning_lines(notes)
                + "".join(f"\nWarning: {w}" for w in await _refreshed_documents(data_source)))

    @tool(title="Delete semantic model", hints=writes_store)
    async def delete_semantic_model(
        name: Annotated[str, Field(description="Semantic model to delete.")],
        data_source: Annotated[str | None, Field(
            description="Its datasource; required when the name exists in several datasources.",
        )] = None,
    ) -> str:
        """Delete a semantic model together with all its datasets and model-scoped metrics."""
        try:
            deleted = await storage.delete_semantic_model(name, data_source=data_source)
        except AmbiguousDatasetError as exc:
            return _ambiguous_with_mcp_hint(exc, read_only=read_only_storage)
        except (StoredDependentBreakError, HiddenContentConflictError) as exc:
            return _refusal(f"deleting semantic model '{name}'", exc)
        return f"Semantic model '{name}' deleted." if deleted else f"Semantic model '{name}' not found."

    def _refusal(action: str, exc: Exception) -> str:
        return f"Error {action}: {type(exc).__name__}: {exc}"

    async def _refreshed_concepts(data_source: str | None = None) -> str:
        """Best-effort search refresh of the datasets whose concepts a mapping or ontology change touches."""
        return "".join(f"\nWarning: {w}" for w in await search_service.refresh_after_concept_change(data_source))

    @tool(title="Create ontology", hints=writes_store)
    async def create_ontology(
        content: Annotated[str | dict[str, Any], Field(
            description="A whole Ossie 0.3.0.dev0 ontology document, as YAML/JSON text or an object.",
        )],
    ) -> str:
        """Store an Ossie ontology (concepts, relationships, identifiers, rules) under its own name, replacing one of that name. Its mappings annotate inspect and search; validate_datasets checks the model and data against it."""
        notes: list[SlayerWarning] = []
        try:
            text = content_text(content)
            name = document_name(text)
            await storage.save_ontology_text(name=name, text=text, warnings_out=notes)
        except Exception as exc:
            return _refusal("creating ontology", exc)
        return f"Ontology '{name}' stored." + _warning_lines(notes) + await _refreshed_concepts()

    @tool(title="Edit ontology", hints=writes_store)
    async def edit_ontology(
        name: Annotated[str, Field(description="Ontology to edit.")],
        description: Annotated[str | None, Field(description="New description.")] = None,
        ai_context: Annotated[str | dict[str, Any] | None, Field(description="New document-level AI context.")] = None,
        prefixes: Annotated[dict[str, str] | None, Field(description="New QName prefixes, prefix to IRI.")] = None,
        requires: Annotated[list[str] | None, Field(description="New document-level rule expressions.")] = None,
        concepts: Annotated[list[dict[str, Any]] | None, Field(
            description='Whole concepts to add or replace by name, each an entry of the root `concepts` list '
                        '{"name", "type", ...}.',
        )] = None,
        remove_concepts: Annotated[list[str] | None, Field(description="Concepts to remove, by name.")] = None,
        relationships: Annotated[list[dict[str, Any]] | None, Field(
            description='Relationships to add or replace by name: {"concept", "relationship": {"name", "roles", '
                        '"verbalizes", ...}}, each pattern naming every role once as {Concept} or {Concept:<role>}.',
        )] = None,
        remove_relationships: Annotated[list[str] | None, Field(
            description="Relationships to remove, as Concept.name.",
        )] = None,
    ) -> str:
        """Edit an ontology in place; the rest of its text stays as written. Refused when the result is invalid or breaks a stored mapping."""
        edits = {k: v for k, v in {"description": description, "ai_context": ai_context, "prefixes": prefixes,
                                   "requires": requires}.items() if v is not None}
        notes: list[SlayerWarning] = []
        try:
            await storage.edit_ontology(name, concepts=concepts, remove_concepts=remove_concepts,
                                        relationships=relationships, remove_relationships=remove_relationships,
                                        warnings_out=notes, **edits)
        except Exception as exc:
            return _refusal(f"editing ontology '{name}'", exc)
        return f"Ontology '{name}' edited." + _warning_lines(notes) + await _refreshed_concepts()

    @tool(title="Delete ontology", hints=writes_store)
    async def delete_ontology(
        name: Annotated[str, Field(description="Ontology to delete.")],
    ) -> str:
        """Delete an ontology; refused while a stored mapping resolves against it."""
        try:
            deleted = await storage.delete_ontology(name)
        except Exception as exc:
            return _refusal(f"deleting ontology '{name}'", exc)
        return f"Ontology '{name}' deleted." + await _refreshed_concepts() if deleted else f"Ontology '{name}' not found."

    @tool(title="Create ontology mapping", hints=writes_store)
    async def create_ontology_mapping(
        data_source: Annotated[str, Field(description="The datasource whose datasets the mapping reads.")],
        content: Annotated[str | dict[str, Any], Field(
            description="A whole Ossie 0.3.0.dev0 mapping document, as YAML/JSON text or an object.",
        )],
    ) -> str:
        """Store an Ossie mapping of a datasource under its own name: it populates a stored ontology's concepts from one semantic model of the datasource (or the datasource itself). Refused unless it resolves, and when another mapping of the datasource already relates that ontology and semantic model."""
        warnings_out: list[SlayerWarning] = []
        try:
            text = content_text(content)
            name = document_name(text)
            notes = await storage.save_ontology_mapping_text(data_source=data_source, name=name, text=text,
                                                             warnings_out=warnings_out)
        except Exception as exc:
            return _refusal("creating mapping", exc)
        return (f"Mapping '{name}' stored in datasource '{data_source}'." + "".join(f"\nNote: {n}" for n in notes)
                + _warning_lines(warnings_out) + await _refreshed_concepts(data_source))

    @tool(title="Edit ontology mapping", hints=writes_store)
    async def edit_ontology_mapping(
        name: Annotated[str, Field(description="Mapping to edit.")],
        data_source: Annotated[str, Field(description="Its datasource.")],
        description: Annotated[str | None, Field(description="New description.")] = None,
        ontology_ref: Annotated[dict[str, str] | None, Field(description='New ontology reference {"name", "iri"}.')] = None,
        semantic_model_ref: Annotated[dict[str, str] | None, Field(
            description='New semantic model reference {"name", "iri"}: a semantic model of the datasource, or the '
                        "datasource's own name.",
        )] = None,
        concept_mappings: Annotated[list[dict[str, Any]] | None, Field(
            description='Concept mappings to add or replace by concept, each {"concept", "object_mappings", '
                        '"link_mappings"}.',
        )] = None,
        remove_concept_mappings: Annotated[list[str] | None, Field(
            description="Concept mappings to remove, by concept.",
        )] = None,
    ) -> str:
        """Edit a mapping in place; the rest of its text stays as written. Refused unless the result resolves."""
        edits = {k: v for k, v in {"description": description, "ontology_ref": ontology_ref,
                                   "semantic_model_ref": semantic_model_ref}.items() if v is not None}
        warnings_out: list[SlayerWarning] = []
        try:
            notes = await storage.edit_ontology_mapping(name, data_source=data_source,
                                                        concept_mappings=concept_mappings,
                                                        remove_concept_mappings=remove_concept_mappings,
                                                        warnings_out=warnings_out, **edits)
        except Exception as exc:
            return _refusal(f"editing mapping '{name}'", exc)
        return (f"Mapping '{name}' edited." + "".join(f"\nNote: {n}" for n in notes) + _warning_lines(warnings_out)
                + await _refreshed_concepts(data_source))

    @tool(title="Delete ontology mapping", hints=writes_store)
    async def delete_ontology_mapping(
        name: Annotated[str, Field(description="Mapping to delete.")],
        data_source: Annotated[str, Field(description="Its datasource.")],
    ) -> str:
        """Delete a mapping."""
        try:
            deleted = await storage.delete_ontology_mapping(name, data_source)
        except Exception as exc:
            return _refusal(f"deleting mapping '{name}'", exc)
        if not deleted:
            return f"Mapping '{name}' not found."
        return f"Mapping '{name}' deleted." + await _refreshed_concepts(data_source)

    @tool(title="Validate datasets", hints=reads_db)
    async def validate_datasets(
        data_source: Annotated[str | None, Field(description="Datasource to validate; omit for all.")] = None,
    ) -> str:
        """Diff stored datasets against the live database schemas, and check them and their data against the stored ontologies.

        Returns, as JSON, the deletes (fields, metrics, relationships, filters, whole datasets) needed to keep the stored datasets valid, source_not_checked findings, and report-only ontology findings: identifier (a concept's identifier vs the dataset's keys), multiplicity (vs a relationship's cardinality), constraint, required_link and rule (data violating a requires rule, with samples), and what is not checked (not_checked: each rule, position, check or mapping SLayer cannot check, with a typed reason and its detail). Read-only.
        """
        if data_source is not None:
            # Fail loudly on an unknown name — an empty result is otherwise
            # indistinguishable from "no drift".
            ds = await storage.get_datasource(data_source)
            if ds is None:
                return f"Datasource '{data_source}' not found."
        # Reuse the closure engine so its schema-drift SQL client is cached and
        # disposed at teardown.
        try:
            entries = await engine.validate_datasets(data_source=data_source)
        except _DB_FAILURES as exc:
            raise _db_tool_failure(exc) from exc
        return json.dumps([e.model_dump(mode="json") for e in entries], indent=2)

    @tool(title="Recommend population", hints=reads_store,
          **listing("recommend_population", description=RECOMMEND_DESCRIPTION))
    async def recommend_population(
        items: Annotated[list[str], Field(
            description="Entity references: orders.revenue, customers.name, sum(orders.revenue), a saved metric's bare name, ...",
        )],
        data_source: Annotated[str | None, Field(
            description="Datasource scope; omitted, names resolve via the datasource priority list.",
        )] = None,
        root_hint: Annotated[str | None, Field(
            description=(
                "Intended root (dataset or <data_source>.<dataset>); honoured when it reaches every item, "
                "else the automatic pick is used with a warning."
            ),
        )] = None,
        format: _TextFormat = "markdown",  # noqa: A002
    ) -> str:
        """Recommend a population; its description is ``RECOMMEND_DESCRIPTION``."""
        fmt = format.lower().strip()
        if fmt not in VALID_FORMATS:
            return (
                f"recommend_population failed: unknown format '{format}'. "
                f"Use 'markdown' or 'json'."
            )
        # Reuse the closure engine (see validate_datasets above).
        try:
            rec = await engine.recommend_population(
                items, data_source=data_source, root_hint=root_hint
            )
        except AmbiguousDatasetError as exc:
            return _ambiguous_with_mcp_hint(exc, read_only=read_only_storage)
        except ValueError as exc:
            return f"recommend_population failed: {exc}"
        if fmt == "json":
            return json.dumps(rec.model_dump(mode="json"), indent=2)
        return render_recommendation_markdown(rec, statement=sql_flavour)

    @tool(title="Delete datasource", hints=writes_store)
    async def delete_datasource(name: Annotated[str, Field(description="Datasource to delete.")]) -> str:
        """Delete a datasource configuration and its ontology mappings, and strip it from memories' linked entities.
        Its datasets are kept."""
        if await storage.delete_datasource(name):
            return f"Datasource '{name}' deleted."
        return f"Datasource '{name}' not found."

    # Ingestion

    @tool(title="Ingest datasource", hints=writes_db)
    async def ingest_datasource(
        datasource_name: Annotated[str, Field(description="An existing datasource (from list_datasources).")],
        include_tables: Annotated[str, Field(description="Comma-separated tables to ingest; empty for all.")] = "",
        schema_name: Annotated[str, Field(description='One schema, e.g. "public"; empty is the default schema.')] = "",
        schemas: Annotated[str, Field(
            description='Comma-separated schemas; quote a name holding a dot or comma ("sales.v1"); '
                        "excludes schema_name and all_schemas.",
        )] = "",
        all_schemas: Annotated[bool, Field(
            description="Every non-system schema; excludes schema_name and schemas.",
        )] = False,
    ) -> str:
        """Discover a database's tables and create or additively update datasets from them.

        Idempotent and additive: new fields and relationships are appended and nothing is deleted. Existing definitions are kept, except that an existing field may be re-typed to the type the database now reports; the result lists the stored definitions that re-type breaks. Also returns the pending validate_datasets deletes.
        """

        ds = await storage.get_datasource(datasource_name)
        if ds is None:
            return f"Datasource '{datasource_name}' not found."

        schemas_list = split_spelling_list(schemas) or None
        try:
            validate_scope_args(
                schema=schema_name or None,
                schemas=schemas_list,
                all_schemas=all_schemas,
            )
        except ValueError as e:
            return f"Invalid scope: {e}"

        client = engine.client_for(ds)
        try:
            include = [t.strip() for t in include_tables.split(",") if t.strip()] or None
            result = await engine_ingestion.ingest_datasource_idempotent(
                datasource=ds,
                storage=storage,
                client=client,
                include_tables=include,
                schema=schema_name or None,
                schemas=schemas_list,
                all_schemas=all_schemas,
            )
        except _DB_FAILURES as e:
            raise _db_tool_failure(e) from e

        return await _render_ingest_result(
            result, schema_name=schema_name, ds=ds, client=client,
        )

    @tool(title="Set datasource priority", hints=writes_store)
    async def set_datasource_priority(
        priority: Annotated[list[str], Field(
            description="Existing datasource names, most preferred first; an empty list clears it.",
        )],
    ) -> str:
        """Set how a bare dataset name that exists in several datasources resolves: the first datasource in this list that has it wins; otherwise the name is ambiguous and errors."""
        try:
            await storage.set_datasource_priority(list(priority))
        except ValueError as exc:
            return str(exc)
        if not priority:
            return "Datasource priority cleared."
        return f"Datasource priority set: {list(priority)}."

    @tool(title="Get datasource priority", hints=reads_store)
    async def get_datasource_priority() -> str:
        """Return the datasource priority list (most preferred first), or [] when none is set."""
        priority = await storage.get_datasource_priority()
        return f"Datasource priority: {priority}"

    # Unified Memory surface

    memory_service = MemoryService(storage=storage, help_catalog=help_catalog, statement_queries=statements)

    def _format_resolution_error(exc: Exception) -> str:
        """Convert a typed resolution / not-found / ambiguous error into
        a friendly text response (matches the existing convention of
        never raising back to the agent)."""
        if isinstance(exc, AmbiguousDatasetError):
            return _ambiguous_with_mcp_hint(exc, read_only=read_only_storage)
        prefix = f"{type(exc).__name__}: "
        return f"Error: {exc}" if str(exc).startswith(prefix) else f"Error: {prefix}{exc}"

    @tool(title="Save memory", hints=hints(read_only=False, destructive=True, idempotent=False, open_world=False),
          **listing("save_memory", description=SAVE_MEMORY_DESCRIPTION))
    async def save_memory(
        learning: Annotated[str, Field(description=(
            "The note text; required, non-empty. Markdown links such as [amount](orders.amount), "
            "[setup](memory:notes#setup) or [time](help:time) link entities and are stored canonical."))],
        linked_entities: Annotated[Any, Field(description=LINKED_ENTITIES_ARGUMENT[flavor])] = None,
        id: Annotated[str | None, Field(  # noqa: A002 — MCP arg name
            description=(
                'Stable memory id such as "kb.policy.42" (no : / ? # or whitespace); an existing id '
                "is overwritten. Omit to allocate one."
            ),
        )] = None,
        description: Annotated[str | None, Field(
            description="One-line preview (at most 500 chars) shown by search and compact inspect.",
        )] = None,
    ) -> str:
        """Save a memory; its description is ``SAVE_MEMORY_DESCRIPTION``."""
        try:
            response = await memory_service.save_memory(
                learning=learning,
                linked_entities=linked_entities,
                id=id,
                description=description,
            )
        except ValueError as exc:  # EntityResolutionError / AmbiguousDatasetError included
            return _format_resolution_error(exc)
        return response.model_dump_json(indent=2)

    @tool(title="Forget memory", hints=writes_store, **listing("forget_memory"))
    async def forget_memory(
        id: Annotated[Any, Field(description="The memory_id returned by save_memory (a legacy int is accepted).")],  # noqa: A002 — MCP arg name
    ) -> str:
        """Delete a memory by id; other memories' memory:<id> links to it are removed."""
        try:
            response = await memory_service.forget_memory(identifier=id)
        except (
            MemoryNotFoundError,
            ValueError,
        ) as exc:
            return _format_resolution_error(exc)
        return response.model_dump_json(indent=2)

    # Semantic search. Pass the engine so the search service's post-fusion
    # field-hit hook can auto-refresh stale categorical fields.
    search_service = SearchService(storage=storage, engine=engine, help_catalog=help_catalog,
                                   statement_queries=statements)

    @tool(title="Search memories and entities", hints=reads_db, **listing("search"))
    async def search(
        entities: Annotated[list[str] | None, Field(
            description=("Entity references; ranks memories tagged with overlapping entities. concept:<Concept> or "
                         "concept:<Ontology>.<Concept> selects every field and dataset mapped to that ontology concept "
                         "or a subtype."),
        )] = None,
        query: Annotated[Any, Field(description=SEARCH_QUERY_ARGUMENT[flavor])] = None,
        question: Annotated[str | None, Field(
            description="Free text, matched by full text (and by embeddings when configured) over memories and entities.",
        )] = None,
        datasource: Annotated[str | None, Field(description="Restrict every hit to this datasource.")] = None,
        max_results: Annotated[int, Field(description="Maximum hits returned (default 10).")] = 10,
        kinds: Annotated[list[Annotated[str, Field(json_schema_extra={"enum": list(SEARCH_KINDS)})]] | None, Field(
            description=("Return only hits of these kinds: datasource, dataset, field, metric, aggregation, "
                         "semantic_model, memory, help. Default: every kind but help."),
        )] = None,
        cypher_filter: Annotated[str | None, Field(description="Deprecated: use kinds.")] = None,
        compact: Annotated[bool, Field(
            description="Default true: one-line hits. False returns full renders; avoid it for broad searches.",
        )] = True,
    ) -> str:
        """Search saved memories, example queries and entities (datasets, fields, metrics, ...) by entity overlap and by meaning.

        Call it before `query` to surface notes and example queries saved against the entities you plan to use. Discovery, not detail: hits are one-line descriptions; read the ones you need with `inspect`, batching same-kind ids in one call.

        Hits from all channels are fused into one ranked list; `kinds` keeps only some kinds. Help topics are searched only when `kinds` includes "help"; list them with inspect(entity_type="help"). With no input it returns the newest memories, with a warning.
        """
        try:
            response = await search_service.search(
                entities=entities,
                query=query,
                question=question,
                datasource=datasource,
                max_results=max_results,
                cypher_filter=cypher_filter,
                kinds=kinds,
                compact=compact,
            )
        except (SlayerError, ValueError) as exc:
            return _format_resolution_error(exc)
        if flavor is McpFlavor.JSON:
            payload = response.model_copy(update={"results": [
                h.model_copy(update={"query_statement": None}) for h in response.results]}).model_dump(mode="json")
        else:
            payload = await printed_hits(response.model_dump(mode="json"), flavor=flavor, engine=engine)
        return json.dumps(_without_empty_fields(payload), indent=2, ensure_ascii=False)

    _describe_server(mcp, flavor=flavor, read_only=read_only_storage, capability_list=capability_list is not False)
    return mcp


def _empty(value: Any) -> bool:
    return value is None or (isinstance(value, (str, list, dict)) and not value)


def _without_empty_fields(payload: dict[str, Any]) -> dict[str, Any]:
    """A search reply whose hits leave out their null and empty top-level fields."""
    return {**payload, "results": [{k: v for k, v in hit.items() if not _empty(v)} for hit in payload["results"]]}


def _describe_server(mcp: "MCPServer", *, flavor: McpFlavor, read_only: bool, capability_list: bool) -> None:
    """Set the server's instructions and description from the tools it lists; over-long instructions fail."""
    tools = frozenset(t.name for t in mcp._tool_manager.list_tools())  # pyright: ignore[reportPrivateUsage] -- the registered tools
    instructions = server_instructions(flavor=flavor, tools=tools, read_only=read_only,
                                       capability_list=capability_list)
    if len(instructions) >= MAX_INSTRUCTIONS_CHARS:
        raise ValueError(f"The MCP server instructions are {len(instructions)} chars; they must stay under "
                         f"{MAX_INSTRUCTIONS_CHARS}.")
    lowlevel = mcp._lowlevel_server  # pyright: ignore[reportPrivateUsage] -- where the SDK keeps what initialize reports
    lowlevel.instructions = instructions
    lowlevel.description = server_description(tools=tools, read_only=read_only)


def _warning_lines(notes: list[SlayerWarning]) -> str:
    return "".join(f"\nWarning: {n.human_message()}" for n in notes)


def _respelled_source(given: dict[str, Any], *, spellings: Spellings) -> tuple[str | None, str | None]:
    """``(source, table)`` a dataset tool's deprecated ``sql`` or ``sql_table`` reads as (``table``: a SLayer table
    name, spelled at save); ``ValueError`` when both are given."""
    if len(given) > 1:
        raise ValueError("Give one of `sql_table` or `sql` (both deprecated: use `source`).")
    old, value = next(iter(given.items()))
    spellings.note(old, "source")
    return (vocabulary.query_source(str(value)), None) if old == "sql" else (None, str(value))


def _flagged_keys(dataset: SlayerDataset, *, flags: list[tuple[Any, dict[str, Any]]],
                  spellings: Spellings) -> dict[str, Any]:
    """``dataset``'s keys with the deprecated ``primary_key`` / ``unique`` flags of upserted fields applied."""
    primary, unique = list(dataset.primary_key), [list(k) for k in dataset.unique_keys]
    for name, given in flags:
        if "primary_key" in given:
            spellings.note(*vocabulary.PRIMARY_KEY_FLAG)
            primary = [n for n in primary if n != name] + ([name] if given["primary_key"] else [])
        if "unique" in given:
            spellings.note(*vocabulary.UNIQUE_FLAG)
            unique = [k for k in unique if k != [name]] + ([[name]] if given["unique"] else [])
    order = [f.name for f in dataset.fields]
    if all(n in order for n in primary):
        primary.sort(key=order.index)
    return {"primary_key": primary, "unique_keys": unique}


def _build_dict(**kwargs: Any) -> dict[str, Any]:
    """Build a dict from keyword arguments, excluding None values."""
    return {k: v for k, v in kwargs.items() if v is not None}


def _format_table(data: list[dict[str, Any]], columns: list[str], max_rows: int = 50) -> str:
    """Format data as a pipe-separated table (used for sample data display)."""
    if not data:
        return "No results."

    truncated = len(data) > max_rows
    rows = data[:max_rows]

    header = " | ".join(columns)
    separator = " | ".join("-" * len(c) for c in columns)
    body_lines = []
    for row in rows:
        body_lines.append(" | ".join(encode_text(row.get(c)) for c in columns))

    result = f"{header}\n{separator}\n" + "\n".join(body_lines)
    if truncated:
        result += f"\n... ({len(data)} total rows, showing first {max_rows})"
    return result


def _json_warning(warning: SlayerWarning) -> dict[str, Any]:
    """``warning`` for a json reply: its fields that hold a value, and its sentence as ``message``."""
    held = {k: v for k, v in warning.model_dump(mode="json").items() if v is not None and v != "" and v != [] and v != {}}
    return {**held, "message": warning.human_message()}


def _json_metadata(result: SlayerResponse) -> dict[str, Any]:
    """Warnings, attributes and inferred population as json payload keys, empty ones omitted."""
    meta: dict[str, Any] = {}
    if result.warnings:
        meta["warnings"] = [_json_warning(w) for w in result.warnings]
    attributes = _json_attributes(result.attributes)
    if attributes:
        meta["attributes"] = attributes
    if result.population_inferred:
        if result.population is not None:
            meta["population"] = result.population
        meta["population_inferred"] = True
        meta["row_sources"] = list(result.row_sources)
    if result.time_zone is not None:
        meta["time_zone"] = result.time_zone
    if result.result_columns:
        meta["result_columns"] = [c.model_dump(mode="json", exclude_none=True) for c in result.result_columns]
    return meta


def _text_envelope(result: SlayerResponse, fmt: str, body: str) -> str:
    """``body`` wrapped in the metadata: leading `#` lines for csv, footers for markdown."""
    population = _inferred_population(result)
    sources = result.row_sources if result.population_inferred else []
    if fmt == "csv":
        return (
            _population_comment(population)
            + ("" if not sources else f"# row sources: {', '.join(sources)}\n")
            + ("" if result.time_zone is None else f"# time zone: {result.time_zone}\n")
            + _csv_attribute_comments(result)
            + _csv_warning_comments(result)
            + body
        )
    return (
        body
        + _attributes_footer(result.attributes)
        + _population_footer(population)
        + _row_sources_footer(sources, after_population=population is not None)
        + ("" if result.time_zone is None else f"\n\nTime zone: {result.time_zone}")
        + _format_warnings(result)
    )


def _inferred_population(result: SlayerResponse) -> str | None:
    return result.population if result.population_inferred else None


def _format_csv(rows: list[list[Any]], columns: list[str]) -> str:
    """Format rows, their values in column order, as CSV."""
    if not rows:
        return ""
    lines = [",".join(columns)]
    for row in rows:
        values = []
        for cell in row:
            v = encode_text(cell)
            if "," in v or '"' in v or "\n" in v:
                v = '"' + v.replace('"', '""') + '"'
            values.append(v)
        lines.append(",".join(values))
    return "\n".join(lines)


def _apply_mcp_row_cap(
    query: "str | SlayerQuery | dict | Sequence[SlayerQuery | SetQuery | dict]",
) -> "tuple[str | SlayerQuery | SetQuery | dict | list[SlayerQuery | SetQuery | dict], bool, str]":
    """Push the default row cap into the root query when the caller set no limit.

    Returns ``(query_to_execute, capped, hint)``. A run-by-name string is opaque,
    so it can't be pushed down — cap response-side. A single query object or the
    root (last) stage of a multi-stage list gets ``limit = cap + 1`` so truncation
    is detectable; an explicit limit is trusted verbatim.
    """
    if isinstance(query, str):
        return query, True, _CAP_HINT
    if isinstance(query, (SlayerQuery, dict)):
        capped_query, capped = cap_leaf(query, rows=_MCP_ROW_CAP)
        return capped_query, capped, _CAP_HINT
    stages = list(query)
    if stages:
        capped_root, capped = cap_leaf(stages[-1], rows=_MCP_ROW_CAP)
        return [*stages[:-1], capped_root], capped, _NESTED_CAP_HINT
    return stages, False, _CAP_HINT


def _reply(*, result: SlayerResponse, fmt: str, explain: bool, show_sql: bool) -> str:
    """``result`` as a ``query`` reply: its plan or rows per ``fmt``, after its SQL when asked."""
    output = _format_output(result=result, fmt=fmt)
    if explain:
        return f"SQL:\n{result.sql}\n\nQuery Plan:\n{output}"
    return f"SQL:\n{result.sql}\n\n{output}" if show_sql and result.sql else output


def _fitted(*, result: SlayerResponse, render: Callable[[SlayerResponse], str], hint: str) -> str:
    """``render(result)`` within ``_MCP_MAX_CHARS``: else the most leading rows whose reply fits with one truncation
    notice, or none."""
    whole = render(result)
    if len(whole) <= _MCP_MAX_CHARS:
        return whole
    total = max(len(result.data), len(result.rows))
    capped = any(isinstance(w, ResponseTruncationWarning) for w in result.warnings)
    kept = [w for w in result.warnings if not isinstance(w, ResponseTruncationWarning)]

    def cut(rows: int) -> str:
        notice = ResponseTruncationWarning(returned_rows=rows, hint=hint, total_rows=None if capped else total,
                                           max_chars=_MCP_MAX_CHARS)
        return render(result.model_copy(update={"data": result.data[:rows], "rows": result.rows[:rows],
                                                "warnings": [*kept, notice]}))
    low, high, best = 0, total - 1, cut(0)
    while low < high:
        mid = (low + high + 1) // 2
        text = cut(mid)
        if len(text) <= _MCP_MAX_CHARS:
            low, best = mid, text
        else:
            high = mid - 1
    return best


def _csv_warning_comments(result: SlayerResponse) -> str:
    """Warnings as leading `#` comment lines for CSV output (uniform column count)."""
    lines = [f"# warning: {w.human_message()}" for w in (result.warnings or [])]
    return "" if not lines else "\n".join(lines) + "\n"


def _format_warnings(result: SlayerResponse) -> str:
    """Advisories appended to text output, rendered via each payload's human_message."""
    lines = [f"  - {w.human_message()}" for w in (result.warnings or [])]
    return "" if not lines else "\n\nWarnings:\n" + "\n".join(lines)


def _format_output(result: SlayerResponse, fmt: str) -> str:
    """Rows per ``fmt``; json is a bare array until metadata makes it {"data", ...}."""
    if fmt == "json":
        meta = _json_metadata(result)
        if result.rows:
            return encode_json({"columns": result.columns, "rows": result.rows, **meta})
        return encode_json({"data": result.data, **meta} if meta else result.data)
    body = (
        _format_csv(rows=result.positional_rows(), columns=result.columns)
        if fmt == "csv"
        else result.to_markdown()
    )
    return _text_envelope(result=result, fmt=fmt, body=body)


def _format_dry_run(result: SlayerResponse, fmt: str) -> str:
    """The generated SQL with the run's metadata, shaped per ``fmt``."""
    if fmt == "json":
        return encode_json({"sql": result.sql, **_json_metadata(result)})
    return _text_envelope(result=result, fmt=fmt, body=f"SQL:\n{result.sql}")


def _population_footer(population: str | None) -> str:
    """Trailing note naming the inferred population (markdown), or empty."""
    return "" if population is None else f"\n\nPopulation: {population} (inferred)"


def _row_sources_footer(sources: list[str], *, after_population: bool) -> str:
    """Trailing note listing the row sources (markdown), its own paragraph unless it follows the population's."""
    if not sources:
        return ""
    separator = "\n" if after_population else "\n\n"
    return f"{separator}Row sources: {', '.join(sources)}"


def _population_comment(population: str | None) -> str:
    """Leading `#` note naming the inferred population (csv), or empty."""
    return "" if population is None else f"# population: {population} (inferred)\n"


def _format_field_meta(entries: dict[str, FieldMetadata]) -> list[str]:
    """Format a dict of field metadata entries into lines."""
    lines = []
    for col, fm in entries.items():
        parts = []
        if fm.label:
            parts.append(f"label={fm.label}")
        if fm.format:
            fmt_parts = [f"type={fm.format.type.value}"]
            if fm.format.precision is not None:
                fmt_parts.append(f"precision={fm.format.precision}")
            if fm.format.symbol is not None:
                fmt_parts.append(f"symbol={fm.format.symbol}")
            parts.append(f"format=({', '.join(fmt_parts)})")
        if parts:
            lines.append(f"  {col}: {', '.join(parts)}")
    return lines


def _format_attributes(attributes: ResponseAttributes) -> str:
    """Format response attributes as a compact section."""
    lines = []
    dim_lines = _format_field_meta(attributes.dimensions)
    if dim_lines:
        lines.append("Dimension attributes:")
        lines.extend(dim_lines)
    metric_lines = _format_field_meta(attributes.metrics)
    if metric_lines:
        lines.append("Metric attributes:")
        lines.extend(metric_lines)
    return "\n".join(lines) if lines else ""


def _has_attributes(attributes: ResponseAttributes | None) -> bool:
    return bool(attributes and (attributes.dimensions or attributes.metrics))


def _attributes_footer(attributes) -> str:
    """Attributes block as a trailing footer, or empty when there's nothing to show."""
    if _has_attributes(attributes):
        return "\n\n" + _format_attributes(attributes=attributes)
    return ""


def _csv_attribute_comments(result: SlayerResponse) -> str:
    """Field attributes as leading `#` comment lines for CSV (never trailing rows)."""
    if not _has_attributes(result.attributes):
        return ""
    block = _format_attributes(attributes=result.attributes)
    return "\n".join(f"# {line}" for line in block.splitlines()) + "\n"


def _json_attributes(attributes) -> dict[str, Any] | None:
    """Structured attributes for the json payload, or None when there's nothing to show."""
    if _has_attributes(attributes):
        return attributes.model_dump(mode="json")
    return None
