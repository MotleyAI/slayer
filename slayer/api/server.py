"""FastAPI server for SLayer."""

import contextlib
import json
import functools
import logging
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine
from importlib.metadata import PackageNotFoundError, version as _pkg_version
from typing import Any, Literal, TypeVar

import yaml
from sqlalchemy.exc import SQLAlchemyError

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from mcp.server.lowlevel.server import Server
from mcp.server.streamable_http_manager import StreamableHTTPASGIApp, StreamableHTTPSessionManager
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import (
    BaseModel, ConfigDict, Field, model_validator,
)
from starlette.applications import Starlette
from starlette.routing import Mount, Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from slayer import usage_reporting
from slayer import otel
from slayer.mcp.server import check_opened_read_only, create_mcp_server
from slayer.mcp.texts import check_ablation_switches
from slayer.core.deprecation import warn_deprecated
from slayer.core.enums import Conformance, McpFlavor, McpToolset, ResultBinding, strict_choice
from slayer.core.errors import (
    AmbiguousDatasetError,
    MemoryNotFoundError,
    OssieErrorCode,
    SemanticModelNotFoundError,
    OssieQueryError,
    ReadOnlyStorageError,
    ResultBindingError,
    SchemaDriftError,
    SlayerError,
    UnknownConformanceError,
    encode_error,
)
from slayer.core.ossie_conformance import parse_conformance, parse_result_binding
from slayer.core.format import NumberFormat, encode_json
from slayer.core.models import DatasourceConfig, SlayerDataset, refuse_document_index_input
from slayer.core.vocabulary import deprecated_spelling
from slayer.core.warnings import SlayerWarning
from slayer.live_schema import ingestion as engine_ingestion
from slayer.engine.query_engine import ClientFactory, SlayerQueryEngine, SlayerResponse
from slayer.engine.slayer_sql import dataset_input, statement_queries
from slayer.engine.response_meta import ResultColumn
from slayer.database.client import SqlClientError
from slayer.database.errors import DATABASE_FAILURES, database_failure_kind
from slayer.graphql import register_name_warnings
from slayer.graphql.route import GRAPHQL_PATH, add_graphql_route
from slayer.graphql.settings import GraphQLSettings
from slayer.api.query_runner import (
    RUN_BY_NAME_FIELDS,
    QueryListRequest,
    QueryRequest,
    SqlRequest,
    refuses_unknown_key,
    run_query,
    run_statement,
)
from slayer.live_schema.schema_scope import validate_scope_args
from slayer.inspect.service import InspectService
from slayer.help import HelpCatalog, surface_catalog
from slayer.memories.help_rows import without_help_rows
from slayer.memories.service import MemoryService
from slayer.ontology.documents import content_text, document_name
from slayer.search.service import SearchService
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures

logger = logging.getLogger(__name__)

__all__ = ["QueryListRequest", "QueryRequest", "create_app"]

_MCP_MOUNT = "/mcp"
_RESPONSE_START = "http.response.start"
_JSON = "application/json"


def _slayer_error_response(error: SlayerError) -> Response:
    """A SLayer error as REST answers it: 400 with its message, class name and attributes."""
    return Response(content=encode_json(encode_error(error)), status_code=400, media_type=_JSON)


def _dumped(warnings: list[SlayerWarning]) -> list[dict[str, Any]]:
    return [w.model_dump(mode="json") for w in warnings]


class FieldMetadataResponse(BaseModel):
    label: str | None = None
    format: NumberFormat | None = None


class AttributesResponse(BaseModel):
    dimensions: dict[str, FieldMetadataResponse] = {}
    metrics: dict[str, FieldMetadataResponse] = {}


class QueryResponse(BaseModel):
    data: list[dict[str, Any]]
    row_count: int
    columns: list[str]
    # A strict SQL result binding's rows by position (``data`` then empty).
    rows: list[list[Any]] = []
    # A strict result's columns in order.
    result_columns: list[ResultColumn] = []
    sql: str | None = None
    attributes: AttributesResponse | None = None
    # The effective population dataset and whether it was inferred.
    population: str | None = None
    population_inferred: bool = False
    # The datasets supplying the rows (``["unit"]`` with no dimensions).
    row_sources: list[str] = []
    # The query's zone when one is set.
    time_zone: str | None = None
    # Advisories about the query itself — slack-normalization
    # rewrites and filters that were dropped as unreachable. One list, each
    # entry tagged with a ``kind`` discriminator the consumer switches on.
    warnings: list[dict[str, Any]] = []


class IngestRequest(BaseModel):
    datasource: str
    include_tables: list[str] | None = None
    exclude_tables: list[str] | None = None
    # Scope: legacy single ``schema_name``, a plural ``schemas`` list,
    # or ``all_schemas``. At most one may be set — the validator returns 422.
    schema_name: str | None = None
    schemas: list[str] | None = None
    all_schemas: bool = False
    # Ingest recognised ELT/migration internals visible rather than hidden.
    # Governs datasets this call creates; unhide an existing one via edit_dataset.
    surface_internals: bool = False

    @model_validator(mode="after")
    def _validate_scope(self) -> "IngestRequest":
        validate_scope_args(
            schema=self.schema_name,
            schemas=self.schemas,
            all_schemas=self.all_schemas,
        )
        return self


class SemanticModelRequest(BaseModel):
    """Body for ``POST /semantic-models`` (content, or standalone ``datasets`` to move in) and ``PUT``."""
    data_source: str | None = None
    name: str | None = None
    content: str | dict[str, Any] | None = None
    datasets: list[str] | None = None
    #: ``flat`` or ``split``; unset keeps the default layout.
    layout: Literal["flat", "split"] | None = None


class SemanticModelEditRequest(BaseModel):
    """Body for ``PATCH /semantic-models/{data_source}/{name}``: an in-place edit; unset keys change nothing."""
    model_config = ConfigDict(extra="forbid")

    description: str | None = None
    ai_context: str | dict[str, Any] | None = None
    metrics: list[dict[str, Any]] | None = None
    remove_metrics: list[str] | None = None
    relationships: list[dict[str, Any]] | None = None
    remove_relationships: list[str] | None = None
    add_datasets: list[str] | None = None
    layout: Literal["flat", "split"] | None = None


_T = TypeVar("_T")
_Endpoint = TypeVar("_Endpoint", bound=Callable[..., Any])


class DocumentRequest(BaseModel):
    """Body for ``POST /ontologies`` and every ``PUT`` of an ontology or mapping: the Ossie document."""
    content: str | dict[str, Any]


class MappingRequest(DocumentRequest):
    """Body for ``POST /ontology-mappings``: the mapping and the datasource it belongs to."""
    data_source: str


async def _refused_as_400(call: Awaitable[_T]) -> _T:
    """``call``; a refusal (every ``SlayerError`` is a ``ValueError``) answers 400 with every reason."""
    try:
        return await call
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e


def _named(text: str) -> str:
    """The document's own ``name``; 400 when it declares none."""
    try:
        return document_name(text)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e


class ValidateDatasetsRequest(BaseModel):
    data_source: str | None = None


class RecommendPopulationRequest(BaseModel):
    """Body for ``POST /recommend-population``."""
    items: list[str]
    data_source: str | None = None
    root_hint: str | None = None


class DatasourcePriorityRequest(BaseModel):
    """Body for ``PUT /datasources/priority``. A request model — rather
    than a raw ``Dict[str, List[str]]`` — so OpenAPI advertises the exact
    shape and FastAPI rejects mistyped payloads with 422 instead of
    silently coercing them downstream.
    """
    priority: list[str] = []


_DATASET_WRITES = (("/datasets", "post"), ("/datasets/{name}", "put"))
_DATASET_INPUT = "SlayerDatasetInput"


def _advertise_dataset_statements(app: FastAPI) -> None:
    """The OpenAPI document listing the dataset writes' ``source_queries`` as stages or a SLayer SQL statement."""
    generate = app.openapi

    def openapi() -> dict[str, Any]:
        if app.openapi_schema is not None:
            return app.openapi_schema
        schema = generate()
        components = schema.get("components", {}).get("schemas", {})
        if "SlayerDataset" not in components:
            return schema
        listed = json.loads(json.dumps(components["SlayerDataset"]))
        queries = listed["properties"]["source_queries"]
        queries["anyOf"] = [*queries.get("anyOf", []), {"type": "string", "description": "A SLayer SQL statement."}]
        components[_DATASET_INPUT] = listed
        for path, method in [*_DATASET_WRITES, *((_OLD_ROUTES[p], m) for p, m in _DATASET_WRITES)]:
            operation = schema["paths"].get(path, {}).get(method)
            if operation is not None:
                operation["requestBody"]["content"]["application/json"]["schema"] = {
                    "$ref": f"#/components/schemas/{_DATASET_INPUT}"}
        return schema

    app.openapi = openapi  # type: ignore[method-assign]


def _statement_dataset_route(engine: SlayerQueryEngine) -> type[APIRoute]:
    """A route whose JSON body's ``source_queries`` may be a SLayer SQL statement, and whose ``source_statement`` may
    come alone, read as its stages before the body is validated (``dataset_input``); a statement refused is a 400."""

    class StatementDatasetRoute(APIRoute):
        def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
            handler = super().get_route_handler()

            async def read_statement(request: Request) -> Response:
                try:
                    body = await request.json()
                except ValueError:
                    return await handler(request)
                if isinstance(body, dict):
                    try:
                        read = await dataset_input(engine, body)
                    except SlayerError as exc:
                        return JSONResponse(status_code=400, content={"detail": str(exc)})
                    if read == body:
                        return await handler(request)
                    body = read
                    # Starlette caches both forms; FastAPI validates the cached one next.
                    request._body = json.dumps(body).encode()  # pyright: ignore[reportPrivateUsage]
                    request._json = body  # pyright: ignore[reportPrivateUsage]
                return await handler(request)

            return read_statement

    return StatementDatasetRoute


class SaveMemoryRequest(BaseModel):
    """Body for ``POST /memories``.

    ``linked_entities`` accepts a list of entity-reference strings, an
    inline ``SlayerQuery`` payload (a JSON object) or a SLayer SQL
    statement. A list runs strict per-token resolution; a query triggers
    entity extraction and is persisted alongside the learning (a
    statement as its query and its text).

    Optional ``id`` lets callers pin the memory's canonical id
    (e.g. for knowledge-base ingestion that wants stable string ids
    like ``kb.policy.42``). Bad charset → 400. Omit → auto-allocated
    int-shaped id.

    Optional ``description`` is a short compact preview
    surfaced by ``search(compact=True)`` and ``inspect``. Hard
    cap of 500 chars; over-cap returns HTTP 400.
    """

    learning: str
    linked_entities: Any = None
    id: str | None = None
    description: str | None = None


class SearchRequest(BaseModel):
    """Body for ``POST /search``. Mirrors the MCP / CLI /
    SlayerClient surfaces.

    All retrieval inputs are optional. Empty input falls back to a
    recency listing capped at ``max_results`` hits.

    ``compact`` defaults to ``True`` everywhere. Compact
    memory hits surface ``description`` (with a first-paragraph
    fallback from ``learning``) and empty ``text``; compact entity
    hits surface ``entity.description`` and empty ``text``. Set
    ``compact=False`` to restore the verbose pre-0.7.3 shape.
    """

    model_config = ConfigDict(extra="forbid")

    entities: list[str] | None = None
    query: Any | None = None
    question: str | None = None
    datasource: str | None = None
    max_results: int = Field(default=10, ge=1)
    kinds: list[str] | None = Field(default=None, description=(
        "Return only hits of these kinds: datasource, dataset, field, metric, aggregation, semantic_model, memory, "
        "help. Default: every kind but help."))
    cypher_filter: str | None = Field(default=None, description="Deprecated: use kinds.")
    compact: bool = True


class InspectRequest(BaseModel):
    """Body for ``POST /inspect``. Mirrors the MCP / CLI /
    SlayerClient ``inspect`` surfaces — a point-lookup of one entity, or a
    homogeneous-kind batch when ``reference`` is a list."""

    model_config = ConfigDict(extra="forbid")

    # A list is a homogeneous-kind batch (one ``entity_type`` for
    # every id). A single str keeps single-id behaviour byte-for-byte.
    # ``None`` / omitted (or ``[]``) renders the whole collection at
    # ``entity_type`` (dataset / datasource only).
    reference: str | list[str] | None = None
    entity_type: str
    compact: bool = True
    format: str = "markdown"
    num_rows: int = 3
    show_sql: bool = False
    sections: list[str] | None = None
    descriptions_max_chars: int | None = None


class _UsageMiddleware:
    """Counts each REST request by its matched route template; requests under ``mounted`` count themselves, and a
    ``/graphql`` request other than ``POST`` is not counted. A failure the route marks counts in place of the status
    class."""

    def __init__(self, app: ASGIApp, *, mounted: str) -> None:
        self.app = app
        self.mounted = mounted

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "")
        if (scope["type"] != "http" or not usage_reporting.is_active() or path == self.mounted
                or path.startswith(f"{self.mounted}/") or (path == GRAPHQL_PATH and scope.get("method") != "POST")):
            await self.app(scope, receive, send)
            return
        status: list[int] = []

        async def capture(message: Message) -> None:
            if message["type"] == _RESPONSE_START:
                status.append(message["status"])
            await send(message)

        with usage_reporting.action() as action:
            try:
                await self.app(scope, receive, capture)
            except BaseException as exc:
                self._record(scope, error=exc, action=action)
                raise
        error = action.failure or (usage_reporting.HttpError(status[0]) if status and status[0] >= 400 else None)
        self._record(scope, error=error, action=action)

    @staticmethod
    def _record(scope: Scope, *, error: BaseException | None, action: usage_reporting.Action) -> None:
        route = scope.get("route")
        token = _REPLACEMENT_ROUTES.get(route.path, route.path) if isinstance(route, APIRoute) else "other"
        if action.introspection:
            token = f"{token}:introspection"
        usage_reporting.record(surface="rest", token=token, error=error, dry_run=action.dry_run)


#: Each pre-2.0 route template, by its replacement.
_OLD_ROUTES = {
    "/datasets": "/models",
    "/datasets/{name}": "/models/{name}",
    "/validate-datasets": "/validate-models",
    "/recommend-population": "/recommend-root-model",
}
_REPLACEMENT_ROUTES = {old: new for new, old in _OLD_ROUTES.items()}


def _deprecation_marked(send: Send, *, applies: Callable[[], bool]) -> Send:
    """``send``, adding a ``Deprecation`` header to the response start when ``applies()``."""
    async def marked(message: Message) -> None:
        if message["type"] == _RESPONSE_START and applies():
            message = {**message, "headers": [*message.get("headers", []), (b"deprecation", b"true")]}
        await send(message)

    return marked


class _DeprecationHeaderMiddleware:
    """Marks every response of a pre-2.0 route with a ``Deprecation`` header."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        def deprecated_route() -> bool:
            route = scope.get("route")
            return isinstance(route, APIRoute) and bool(route.deprecated)

        await self.app(scope, receive, _deprecation_marked(send, applies=deprecated_route))


def _transport_security(host: str) -> TransportSecuritySettings | None:
    """The SDK's DNS-rebinding check for a loopback ``host``, portless loopback hosts admitted; none for any other bind."""
    if host not in ("127.0.0.1", "localhost", "::1"):
        return None
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=["127.0.0.1", "127.0.0.1:*", "localhost", "localhost:*", "[::1]", "[::1]:*"],
        allowed_origins=[
            "http://127.0.0.1", "http://127.0.0.1:*", "http://localhost", "http://localhost:*",
            "http://[::1]", "http://[::1]:*",
        ],
    )


class _StreamableHttp:
    """MCP over Streamable HTTP through the session manager of the running app; 503 while none runs."""

    def __init__(self, server: Server[Any], *, security: TransportSecuritySettings | None) -> None:
        self.server = server
        self.security = security
        self.handler: ASGIApp | None = None

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        handler = self.handler
        if handler is None:
            await JSONResponse(status_code=503, content={"detail": "The MCP server is not running."})(
                scope, receive, send)
            return
        await handler(scope, receive, send)

    @contextlib.asynccontextmanager
    async def running(self) -> AsyncGenerator[None, None]:
        """Serve sessions through a fresh manager (one runs only once) until exit, which ends them."""
        manager = StreamableHTTPSessionManager(app=self.server, security_settings=self.security)
        async with manager.run():
            self.handler = StreamableHTTPASGIApp(manager)
            try:
                yield
            finally:
                self.handler = None


class _DeprecatedSse:
    """The SSE transport, a deprecated alias: its responses carry ``Deprecation``, each connection warns."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "").removeprefix(scope.get("root_path", ""))
        if scope["type"] != "http" or not (path == "/sse" or path.startswith("/messages/")):
            await self.app(scope, receive, send)
            return
        if path == "/sse" and scope.get("method") == "GET":
            warn_deprecated("MCP over SSE at /mcp/sse is deprecated and is removed in SLayer 3.0; connect over "
                            "Streamable HTTP at /mcp.", removal="3.0")
        await self.app(scope, receive, _deprecation_marked(send, applies=lambda: True))


def _route_twin(endpoint: Callable[..., Awaitable[Any]], *, old: str, new: str) -> Callable[..., Awaitable[Any]]:
    """``endpoint`` served at a pre-2.0 route: one deprecation, appended to a response's ``warnings``."""
    @functools.wraps(endpoint)
    async def twin(*args: Any, **kwargs: Any) -> Any:
        renamed = deprecated_spelling(old, new)
        result = await endpoint(*args, **kwargs)
        if isinstance(result, dict) and "warnings" in result:
            return {**result, "warnings": [*result["warnings"], renamed.model_dump(mode="json")]}
        return result

    return twin


#: Each registered route's ``(method, path)`` and whether it changes stored content.
_Declared = dict[tuple[str, str], bool]


def _add_old_routes(app: FastAPI, *, declared: _Declared) -> None:
    """Serve each route of ``_OLD_ROUTES`` at its pre-2.0 template too, marked deprecated, with its declaration."""
    # Snapshot first: add_api_route appends to app.routes.
    renamed = [r for r in app.routes if isinstance(r, APIRoute) and r.path in _OLD_ROUTES]
    for route in renamed:
        old = _OLD_ROUTES[route.path]
        for method in sorted(route.methods):
            declared[(method, old)] = declared[(method, route.path)]
            app.router.add_api_route(
                old,
                _route_twin(route.endpoint, old=f"{method} {old}", new=f"{method} {route.path}"),
                methods=[method],
                response_model=route.response_model,
                responses=route.responses,
                deprecated=True,
                name=f"{route.name}_pre_2_0",
                route_class_override=type(route),
            )


def _check_declared(app: FastAPI, *, declared: _Declared) -> None:
    """Fail the build on a route registered without a write declaration."""
    undeclared = sorted(f"{method} {r.path}" for r in app.routes if isinstance(r, APIRoute)
                        for method in r.methods if (method, r.path) not in declared)
    if undeclared:
        raise RuntimeError(f"REST routes registered without a write declaration: {', '.join(undeclared)}")


def _slayer_version() -> str:
    try:
        return _pkg_version("motley-slayer")
    except PackageNotFoundError:
        return "0.0.0+unknown"


def create_app(  # NOSONAR(S3776) — FastAPI route-handler factory; complexity is the cumulative inline closure body of every @app.<route> handler. Splitting would require dependency-injecting `engine`/`storage`/`mcp` into a separate module — out of scope for incremental PRs.
    storage: StorageBackend,
    *,
    ingest_on_startup: bool = False,
    always_load_query: bool = False,
    client_factory: ClientFactory | None = None,
    host: str = "127.0.0.1",
    graphiql: bool = False,
    read_only_storage: bool = False,
    help_catalog: HelpCatalog | None = None,
    flavor: McpFlavor | str = McpFlavor.JSON,
    toolset: McpToolset | str = McpToolset.ALL,
    function_names: bool | None = None,
    capability_list: bool | None = None,
) -> FastAPI:
    """The REST app with the MCP server at ``/mcp`` over Streamable HTTP, and over SSE at ``/mcp/sse`` (deprecated);
    a loopback ``host`` keeps its DNS-rebinding check. ``read_only_storage`` serves no write route; ``flavor`` and
    ``toolset`` shape the MCP server, and in the SQL flavour its ablation switches ``function_names`` and
    ``capability_list``; ``help_catalog`` (default: the built-in one of ``flavor``) serves the help topics on both."""
    flavor = strict_choice(McpFlavor, flavor, name="flavor")
    toolset = strict_choice(McpToolset, toolset, name="toolset")
    check_ablation_switches(flavor=flavor, switches={"function_names": function_names,
                                                      "capability_list": capability_list})
    help_catalog = surface_catalog(help_catalog, flavor=flavor)
    if read_only_storage and ingest_on_startup:
        raise ValueError("read_only_storage cannot be combined with ingest_on_startup, which writes to the store.")
    if read_only_storage:
        check_opened_read_only(storage)
    if isinstance(storage, StorageBackend):
        storage = without_help_rows(storage, catalog=help_catalog)
    # Built first: an invalid SLAYER_NOW must fail before any side effect.
    engine = SlayerQueryEngine(storage=storage, client_factory=client_factory)
    graphql_settings = GraphQLSettings.from_env()
    register_name_warnings(engine)
    # Every route reads datasets, and the live database, through the server's engine.
    storage = engine.storage
    if ingest_on_startup:
        engine.run_sync(
            # Via the module so tests can monkeypatch the seam.
            engine_ingestion.ingest_all_datasources_idempotent(
                storage=storage, client_for=engine.client_for, stream=sys.stderr,
            )
        )
    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
        # Every step runs even if an earlier one raises; per engine, aclose before close.
        async with contextlib.AsyncExitStack() as stack:
            for owned in (engine, getattr(mcp, "_slayer_engine")):
                stack.callback(owned.close)
                stack.push_async_callback(owned.aclose)
            # The first GraphQL schema builds in the background; a failed build fails no startup.
            live_schema.start()
            stack.push_async_callback(live_schema.stop)
            await stack.enter_async_context(streamable.running())
            yield

    app = FastAPI(title="SLayer", version=_slayer_version(), lifespan=lifespan)
    app.add_middleware(_UsageMiddleware, mounted=_MCP_MOUNT)
    app.add_middleware(_DeprecationHeaderMiddleware)
    app.add_middleware(otel.RequestMiddleware, mounted=_MCP_MOUNT)
    declared: _Declared = {}

    def route(method: str, path: str, *, writes: bool, **kwargs: Any) -> Callable[[_Endpoint], _Endpoint]:
        """Register a route declaring whether it changes stored content; under read-only storage a writing route is
        not served."""

        def register(endpoint: _Endpoint) -> _Endpoint:
            declared[(method, path)] = writes
            if not (writes and read_only_storage):
                app.router.add_api_route(path, endpoint, methods=[method], **kwargs)
            return endpoint

        return register

    @app.exception_handler(ReadOnlyStorageError)
    async def _read_only_refusal(_request: Request, exc: ReadOnlyStorageError) -> JSONResponse:
        return JSONResponse(status_code=403, content={"detail": str(exc)})

    # No `ingest_on_startup` here: it ran once, above.
    mcp = create_mcp_server(
        storage=storage, always_load_query=always_load_query, client_factory=client_factory,
        save_warning_providers=list(engine.save_warning_providers), read_only_storage=read_only_storage,
        help_catalog=help_catalog, flavor=flavor, toolset=toolset, function_names=function_names,
        capability_list=capability_list,
    )
    security = _transport_security(host)
    streamable = _StreamableHttp(mcp._lowlevel_server, security=security)
    # Exact `/mcp` is its own route, so a POST there is not redirected to `/mcp/`.
    app.router.routes.append(Route(_MCP_MOUNT, endpoint=streamable))
    app.mount(_MCP_MOUNT, Starlette(routes=[
        Route("/", endpoint=streamable),
        Mount("", app=_DeprecatedSse(mcp.sse_app(host=host, transport_security=security))),
    ]))
    live_schema = add_graphql_route(app, engine=engine, settings=graphql_settings, graphiql=graphiql, run=run_query)
    # GraphQL serves queries only.
    declared.update({(method, r.path): False for r in app.routes
                     if isinstance(r, APIRoute) and r.path == GRAPHQL_PATH for method in r.methods})

    @route("GET", "/health", writes=False)
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    async def _answered(run: Callable[[], Awaitable[Response]]) -> Response:
        """``run``'s response, a failure answered as ``results/errors`` orders it."""
        try:
            return await run()
        except OssieQueryError as refusal:
            raise HTTPException(status_code=400, detail=refusal.detail())
        except SchemaDriftError as drift:
            raise HTTPException(
                status_code=422,
                detail={
                    "error": "schema_drift",
                    "datasets": drift.datasets,
                    "to_delete": [e.model_dump(mode="json") for e in drift.to_delete],
                    "original": str(drift.__cause__) if drift.__cause__ else None,
                },
            )
        except DATABASE_FAILURES as failure:
            logger.exception("Database failure while running a query: %s", failure)
            usage_reporting.mark_failed(failure)
            raise HTTPException(
                status_code=502, detail={"error": "database_error", "kind": database_failure_kind(failure)},
            ) from failure
        except ValueError as e:
            # An unknown key is a malformed body (422); any other SLayer error is typed, a plain one text.
            if refuses_unknown_key(e):
                raise HTTPException(status_code=422, detail=str(e))
            if isinstance(e, SlayerError):
                return _slayer_error_response(e)
            raise HTTPException(status_code=400, detail=str(e))

    async def _strict_query(body: Any, *, request: Any, binding: ResultBinding,
                            conformance: str) -> tuple[Any, dict[str, bool]]:
        """A strict request: the run's wrapper keys, the rest of the body the query as submitted; the execution flags
        as ``request`` validated them."""
        wrapper: dict[str, Any] = {}
        if isinstance(body, dict):
            wrapper = {k: v for k, v in body.items() if k in RUN_BY_NAME_FIELDS}
            body = {k: v for k, v in body.items() if k not in RUN_BY_NAME_FIELDS}
        flags = {"dry_run": bool(request.dry_run), "explain": bool(request.explain)}
        name = wrapper.get("name")
        if name is not None and body:
            raise OssieQueryError(OssieErrorCode.E_INVALID_QUERY, f"a saved query run by name takes no query parts "
                                  f"beside its name; put {sorted(body)} in 'refine'")
        run_query = name if name is not None else body
        if flags["dry_run"]:
            usage_reporting.mark_dry_run()
        usage_reporting.observe_query(run_query)
        result = await engine.execute(query=run_query, variables=wrapper.get("variables"), refine=wrapper.get("refine"),
                                      conformance=conformance, result_binding=binding,
                                      dry_run=flags["dry_run"], explain=flags["explain"])
        usage_reporting.observe_executed(result)
        return result, flags

    def _query_response(result: SlayerResponse, *, dry_run: bool, explain: bool, deprecations: Any = ()) -> Response:
        attrs = result.attributes

        def _convert_meta(d: dict) -> dict[str, FieldMetadataResponse]:
            return {k: FieldMetadataResponse(label=v.label, format=v.format) for k, v in d.items()}

        attributes = None
        if attrs and (attrs.dimensions or attrs.metrics):
            attributes = AttributesResponse(
                dimensions=_convert_meta(attrs.dimensions),
                metrics=_convert_meta(attrs.metrics),
            )
        response = QueryResponse(
            data=result.data,
            row_count=result.row_count,
            columns=result.columns,
            rows=result.rows,
            result_columns=result.result_columns,
            attributes=attributes,
            warnings=[w.model_dump(mode="json") for w in [*(result.warnings or []), *deprecations]],
            population=result.population,
            population_inferred=result.population_inferred,
            row_sources=list(result.row_sources),
            time_zone=result.time_zone,
        )
        if dry_run or explain:
            response.sql = result.sql
        body = {"data": response.data, "rows": response.rows,
                **response.model_dump(mode="json", exclude={"data", "rows"})}
        return Response(content=encode_json(body), media_type=_JSON)

    @app.exception_handler(RequestValidationError)
    async def _strict_malformed(request: Request, exc: RequestValidationError) -> Any:
        """Under the strict binding a query body that does not validate is malformed (``E_INVALID_QUERY``)."""
        params = request.query_params if request.url.path == "/query" else {}
        if params.get("conformance") is not None or params.get("result_binding") is not None:
            # The conformance and result binding are chosen before the body is judged: a bad one is refused as such.
            try:
                chosen = parse_conformance(params.get("conformance", Conformance.SLAYER.value)).conformance
                parse_result_binding(params.get("result_binding"), conformance=chosen)
            except (UnknownConformanceError, ResultBindingError) as unknown:
                return _slayer_error_response(unknown)
            if chosen is Conformance.OSSIE:
                refusal = OssieQueryError(OssieErrorCode.E_INVALID_QUERY,
                                          f"the request body is malformed: {exc.errors()}")
                return JSONResponse(status_code=400, content={"detail": jsonable_encoder(refusal.detail())})
        # The default handler's renderer refuses a non-finite number the body held (``1e400``); ours writes null.
        return Response(status_code=422, media_type=_JSON,
                        content=encode_json({"detail": jsonable_encoder(exc.errors())}))

    @route(
        "POST", "/query", writes=False,
        response_model=QueryResponse,
        responses={
            400: {"description": "Invalid query payload (e.g. missing population/name, mutually exclusive fields, validation error)."},
            422: {
                "description": (
                    "A query object carries a key it does not read: ``{\"detail\": str}`` or, when "
                    "caught while parsing the body, ``{\"detail\": [validation error]}``; either names "
                    "the key. Or schema drift was detected on datasets the query read: "
                    "``{\"detail\": {\"error\": \"schema_drift\", \"datasets\": [...], "
                    "\"to_delete\": [ToDeleteEntry], \"original\": str|null}}``; "
                    "run validate_datasets for the same datasource to inspect."
                ),
            },
            502: {
                "description": (
                    "The database failed: ``{\"detail\": {\"error\": \"database_error\", \"kind\": str}}``, the "
                    "kind one of unavailable, authentication, refused, not_found, timeout or query_failed; the "
                    "failure's message is only in the server log."
                ),
            },
        },
    )
    async def query(
        request: QueryRequest | QueryListRequest,
        http_request: Request,
        conformance: str = Conformance.SLAYER.value,
        result_binding: str | None = None,
    ) -> Response:
        async def run() -> Response:
            binding = parse_result_binding(result_binding, conformance=parse_conformance(conformance).conformance)
            if binding is not None:
                result, flags = await _strict_query(await http_request.json(), request=request, binding=binding,
                                                    conformance=conformance)
                return _query_response(result, **flags)
            run = await run_query(engine=engine, body=request)
            return _query_response(run.result, dry_run=run.dry_run, explain=run.explain,
                                   deprecations=run.deprecations)

        return await _answered(run)

    @route(
        "POST", "/sql", writes=False,
        response_model=QueryResponse,
        responses={
            400: {"description": (
                "A SLayer error: ``{\"detail\": str, \"error\": <class name>, \"attributes\": {...}}``; "
                "a conformance other than slayer and ossie is one too."
            )},
            422: {"description": (
                "A body key other than sql, parameters, variables, data_source, dry_run and explain, a missing sql, "
                "or a malformed positional value (named by its position); or schema drift, as POST /query answers it."
            )},
            502: {"description": "The database failed, as POST /query answers it."},
        },
    )
    async def sql(request: SqlRequest, conformance: str = Conformance.SLAYER.value) -> Response:
        """Run a SLayer SQL statement; ``conformance`` is ``slayer`` (the default) or ``ossie``."""
        async def run() -> Response:
            result = await run_statement(engine=engine, text=request.sql, variables=request.variables,
                                         parameters=request.parameters, data_source=request.data_source,
                                         dry_run=request.dry_run, explain=request.explain, conformance=conformance)
            return _query_response(result, dry_run=request.dry_run, explain=request.explain)

        return await _answered(run)

    @route("GET", "/datasets", writes=False)
    async def list_datasets(
        data_source: str | None = None,
    ) -> list[dict[str, Any]]:
        result = []
        for dataset in DocumentLoadFailures().skip(await storage.load_datasets(data_source=data_source)):
            if dataset.hidden:
                continue
            entry: dict[str, Any] = {"name": dataset.name, "data_source": dataset.data_source}
            if dataset.description:
                entry["description"] = dataset.description
            result.append(entry)
        datasources = [data_source] if data_source is not None else await storage.list_datasources()
        for ds_name in datasources:
            result.extend(
                {"name": m.name, "data_source": ds_name, "description": m.description}
                for m in await storage.builtin_datasets(ds_name)
            )
        return result

    @route(
        "GET", "/datasets/{name}", writes=False,
        responses={
            404: {"description": "Dataset not found."},
            409: {
                "description": (
                    "Dataset name resolves to multiple datasources. Pass "
                    "``data_source=...`` as a query parameter, or set a "
                    "datasource priority via PUT /datasources/priority."
                )
            }
        },
    )
    async def get_dataset(
        name: str,
        data_source: str | None = None,
    ) -> dict[str, Any]:
        try:
            dataset = await storage.get_dataset_or_builtin(name, data_source=data_source)
        except AmbiguousDatasetError as exc:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"{exc} Pass data_source=... as a query parameter, "
                    f"or PUT /datasources/priority to disambiguate."
                ),
            )
        if dataset is None:
            raise HTTPException(status_code=404, detail=f"Dataset '{name}' not found")
        data = dataset.model_dump(exclude_none=True)
        data["fields"] = [f.model_dump(exclude_none=True) for f in dataset.listed_fields]
        data["metrics"] = [m.model_dump(exclude_none=True) for m in dataset.listed_metrics]
        return data

    statement_dataset = _statement_dataset_route(engine)

    @route(
        "POST", "/datasets", writes=True, route_class_override=statement_dataset,
        responses={400: {"description": "Dataset failed validation (e.g. user-supplied cache fields on a query-backed dataset, save-time SQL generation failure)."}},
    )
    async def create_dataset(dataset: SlayerDataset) -> dict[str, Any]:
        # Route through engine.save_dataset so query-backed datasets get cache
        # populated (and user-supplied cache fields are rejected).
        notes: list[SlayerWarning] = []
        try:
            await engine.save_dataset(refuse_document_index_input(dataset), warnings_out=notes)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "created", "name": dataset.name, "warnings": _dumped(notes)}

    @route(
        "PUT", "/datasets/{name}", writes=True, route_class_override=statement_dataset,
        responses={400: {"description": "Body name does not match path name, or dataset failed validation."}},
    )
    async def update_dataset(name: str, dataset: SlayerDataset) -> dict[str, Any]:
        if dataset.name != name:
            raise HTTPException(
                status_code=400,
                detail=f"Path name '{name}' does not match body name '{dataset.name}'",
            )
        notes: list[SlayerWarning] = []
        try:
            await engine.save_dataset(refuse_document_index_input(dataset), warnings_out=notes)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "updated", "name": name, "warnings": _dumped(notes)}

    @route(
        "DELETE", "/datasets/{name}", writes=True,
        responses={
            400: {"description": "The delete would break a stored dependent, or touches hidden content."},
            404: {"description": "Dataset not found."},
            409: {
                "description": (
                    "Dataset name resolves to multiple datasources. Pass "
                    "``data_source=...`` as a query parameter, or set a "
                    "datasource priority via PUT /datasources/priority."
                )
            }
        },
    )
    async def delete_dataset(
        name: str,
        data_source: str | None = None,
    ) -> dict[str, Any]:
        try:
            deleted = await storage.delete_dataset(name, data_source=data_source)
        except AmbiguousDatasetError as exc:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"{exc} Pass data_source=... as a query parameter, "
                    f"or PUT /datasources/priority to disambiguate."
                ),
            )
        except ValueError as exc:  # a refusal: the delete would break a stored dependent
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if not deleted:
            raise HTTPException(status_code=404, detail=f"Dataset '{name}' not found")
        return {"status": "deleted", "name": name}

    @route("GET", "/semantic-models", writes=False)
    async def list_semantic_models(data_source: str | None = None) -> list[dict[str, str]]:
        return [{"data_source": ds, "name": n} for ds, n in await storage.list_semantic_models(data_source=data_source)]

    @route("GET", "/semantic-models/{data_source}/{name}", writes=False, responses={404: {"description": "Semantic model not found."}})
    async def get_semantic_model(data_source: str, name: str) -> dict[str, str]:
        text = await storage.get_semantic_model_text(name, data_source=data_source)
        if text is None:
            raise HTTPException(status_code=404, detail=f"Semantic model '{data_source}.{name}' not found")
        return {"data_source": data_source, "name": name, "text": text}

    @route("POST", "/semantic-models", writes=True, responses={400: {"description": "The document was refused."}})
    async def create_semantic_model(body: SemanticModelRequest) -> dict[str, Any]:
        if body.data_source is None:
            raise HTTPException(status_code=400, detail="data_source is required")
        notes: list[SlayerWarning] = []
        try:
            await storage.create_semantic_model(data_source=body.data_source, name=body.name, content=body.content,
                                                datasets=body.datasets, layout=body.layout, warnings_out=notes)
        except ValueError as e:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "created", "warnings": _dumped(notes)}

    @route("PUT", "/semantic-models/{data_source}/{name}", writes=True, responses={400: {"description": "The document was refused."}})
    async def replace_semantic_model(data_source: str, name: str, body: SemanticModelRequest) -> dict[str, Any]:
        if body.content is None:
            raise HTTPException(status_code=400, detail="content is required")
        text = body.content if isinstance(body.content, str) else yaml.safe_dump(body.content, sort_keys=False)
        notes: list[SlayerWarning] = []
        try:
            await storage.save_semantic_model_text(data_source=data_source, name=name, text=text, warnings_out=notes)
            if body.layout is not None:
                await storage.edit_semantic_model(name, data_source=data_source, layout=body.layout)
        except ValueError as e:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "replaced", "name": name, "warnings": _dumped(notes)}

    @route("PATCH", "/semantic-models/{data_source}/{name}", writes=True, responses={
        400: {"description": "The edit was refused."}, 404: {"description": "Semantic model not found."}})
    async def edit_semantic_model(data_source: str, name: str, body: SemanticModelEditRequest) -> dict[str, Any]:
        notes: list[SlayerWarning] = []
        edits = body.model_dump(exclude_unset=True)
        try:
            await storage.edit_semantic_model(name, data_source=data_source, warnings_out=notes, **edits)
        except SemanticModelNotFoundError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except ValueError as e:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "edited", "name": name, "warnings": _dumped(notes)}

    @route("DELETE", "/semantic-models/{data_source}/{name}", writes=True, responses={
        404: {"description": "Semantic model not found."},
        400: {"description": "The delete would break a stored dependent."}})
    async def delete_semantic_model(data_source: str, name: str) -> dict[str, Any]:
        if not await _refused_as_400(storage.delete_semantic_model(name, data_source=data_source)):
            raise HTTPException(status_code=404, detail=f"Semantic model '{data_source}.{name}' not found")
        return {"status": "deleted", "name": name}

    # Pass the engine so the search service's post-fusion
    # field-hit hook can auto-refresh stale categorical fields.
    search_service = SearchService(storage=storage, engine=engine, help_catalog=help_catalog,
                                   statement_queries=statement_queries(engine))

    @route("GET", "/ontologies", writes=False)
    async def list_ontologies() -> list[dict[str, str]]:
        return [{"name": n} for n in await storage.list_ontologies()]

    @route("GET", "/ontologies/{name}", writes=False, responses={404: {"description": "Ontology not found."},
                                              400: {"description": "The name is not a valid ontology name."}})
    async def get_ontology(name: str) -> dict[str, str]:
        text = await _refused_as_400(storage.get_ontology_text(name))
        if text is None:
            raise HTTPException(status_code=404, detail=f"Ontology '{name}' not found")
        return {"name": name, "text": text}

    @route("POST", "/ontologies", writes=True, responses={400: {"description": "The document was refused."}})
    async def create_ontology(body: DocumentRequest) -> dict[str, Any]:
        text = content_text(body.content)
        name = _named(text)
        notes: list[SlayerWarning] = []
        await _refused_as_400(storage.save_ontology_text(name=name, text=text, warnings_out=notes))
        return {"status": "created", "name": name, "warnings": _dumped(notes),
                "notes": await search_service.refresh_after_concept_change()}

    @route("PUT", "/ontologies/{name}", writes=True, responses={400: {"description": "The document was refused."}})
    async def replace_ontology(name: str, body: DocumentRequest) -> dict[str, Any]:
        notes: list[SlayerWarning] = []
        await _refused_as_400(storage.save_ontology_text(name=name, text=content_text(body.content),
                                                         warnings_out=notes))
        return {"status": "replaced", "name": name, "warnings": _dumped(notes),
                "notes": await search_service.refresh_after_concept_change()}

    @route("DELETE", "/ontologies/{name}", writes=True, responses={404: {"description": "Ontology not found."},
                                                400: {"description": "A stored mapping resolves against it."}})
    async def delete_ontology(name: str) -> dict[str, Any]:
        if not await _refused_as_400(storage.delete_ontology(name)):
            raise HTTPException(status_code=404, detail=f"Ontology '{name}' not found")
        return {"status": "deleted", "name": name, "notes": await search_service.refresh_after_concept_change()}

    @route("GET", "/ontology-mappings", writes=False)
    async def list_ontology_mappings(data_source: str | None = None) -> list[dict[str, str]]:
        return [{"data_source": ds, "name": n} for ds, n in await storage.list_ontology_mappings(data_source)]

    @route("GET", "/ontology-mappings/{data_source}/{name}", writes=False, responses={
        404: {"description": "Mapping not found."}, 400: {"description": "The name is not a valid mapping name."}})
    async def get_ontology_mapping(data_source: str, name: str) -> dict[str, str]:
        text = await _refused_as_400(storage.get_ontology_mapping_text(name, data_source))
        if text is None:
            raise HTTPException(status_code=404, detail=f"Mapping '{data_source}.{name}' not found")
        return {"data_source": data_source, "name": name, "text": text}

    @route("POST", "/ontology-mappings", writes=True, responses={400: {"description": "The document was refused."}})
    async def create_ontology_mapping(body: MappingRequest) -> dict[str, Any]:
        text = content_text(body.content)
        name = _named(text)
        warnings_out: list[SlayerWarning] = []
        notes = await _refused_as_400(storage.save_ontology_mapping_text(data_source=body.data_source, name=name,
                                                                         text=text, warnings_out=warnings_out))
        notes += await search_service.refresh_after_concept_change(body.data_source)
        return {"status": "created", "name": name, "notes": notes, "warnings": _dumped(warnings_out)}

    @route("PUT", "/ontology-mappings/{data_source}/{name}", writes=True, responses={400: {"description": "The document was refused."}})
    async def replace_ontology_mapping(data_source: str, name: str, body: DocumentRequest) -> dict[str, Any]:
        warnings_out: list[SlayerWarning] = []
        notes = await _refused_as_400(storage.save_ontology_mapping_text(data_source=data_source, name=name,
                                                                         text=content_text(body.content),
                                                                         warnings_out=warnings_out))
        notes += await search_service.refresh_after_concept_change(data_source)
        return {"status": "replaced", "name": name, "notes": notes, "warnings": _dumped(warnings_out)}

    @route("DELETE", "/ontology-mappings/{data_source}/{name}", writes=True, responses={
        404: {"description": "Mapping not found."}, 400: {"description": "The deletion was refused."}})
    async def delete_ontology_mapping(data_source: str, name: str) -> dict[str, Any]:
        if not await _refused_as_400(storage.delete_ontology_mapping(name, data_source)):
            raise HTTPException(status_code=404, detail=f"Mapping '{data_source}.{name}' not found")
        return {"status": "deleted", "name": name, "notes": await search_service.refresh_after_concept_change(data_source)}

    @route("GET", "/datasources/priority", writes=False)
    async def get_datasource_priority() -> dict[str, list[str]]:
        return {"priority": await storage.get_datasource_priority()}

    @route(
        "PUT", "/datasources/priority", writes=True,
        responses={
            400: {
                "description": (
                    "Priority list contains a name that is not a "
                    "registered DatasourceConfig."
                )
            }
        },
    )
    async def put_datasource_priority(body: DatasourcePriorityRequest) -> dict[str, Any]:
        priority = list(body.priority)
        try:
            await storage.set_datasource_priority(priority)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        return {"status": "ok", "priority": priority}

    @route("GET", "/datasources", writes=False)
    async def list_datasources() -> list[dict[str, Any]]:
        result = []
        for name in await storage.list_datasources():
            ds = await storage.get_datasource(name)
            entry: dict[str, Any] = {"name": name}
            if ds:
                entry["type"] = ds.type
            result.append(entry)
        return result

    @route(
        "GET", "/datasources/{name}", writes=False,
        responses={404: {"description": "Datasource not found."}},
    )
    async def get_datasource(name: str) -> dict[str, Any]:
        ds = await storage.get_datasource(name)
        if ds is None:
            raise HTTPException(
                status_code=404, detail=f"Datasource '{name}' not found"
            )
        # Mask credentials
        data = ds.model_dump(exclude_none=True)
        for secret_field in ("password", "connection_string", "credentials_json"):
            if secret_field in data:
                data[secret_field] = "***"
        return data

    @route(
        "POST", "/datasources", writes=True,
        responses={400: {"description": "Name conflicts with an existing datasource (differs only by case)."}},
    )
    async def create_datasource(datasource: DatasourceConfig) -> dict[str, str]:
        try:
            await storage.save_datasource(datasource)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "created", "name": datasource.name}

    @route(
        "DELETE", "/datasources/{name}", writes=True,
        responses={404: {"description": "Datasource not found."}},
    )
    async def delete_datasource(name: str) -> dict[str, Any]:
        deleted = await storage.delete_datasource(name)
        if not deleted:
            raise HTTPException(
                status_code=404, detail=f"Datasource '{name}' not found"
            )
        return {"status": "deleted", "name": name}

    @route(
        "POST", "/validate-datasets", writes=False,
        responses={
            404: {"description": "Datasource not found."},
            422: {
                "description": (
                    "Datasource configuration error during introspection "
                    "(connection refused, authentication failed, etc.). "
                    "Original DB error message in ``detail``."
                ),
            },
        },
    )
    async def validate_datasets_endpoint(
        request: ValidateDatasetsRequest,
    ) -> list[dict[str, Any]]:
        """Diff persisted SlayerDatasets against live DB schemas. Read-only."""
        if request.data_source is not None:
            ds_check = await storage.get_datasource(request.data_source)
            if ds_check is None:
                raise HTTPException(
                    status_code=404,
                    detail=f"Datasource '{request.data_source}' not found",
                )
        try:
            entries = await engine.validate_datasets(data_source=request.data_source)
        except (SQLAlchemyError, SqlClientError) as exc:
            safe_ds = (request.data_source or "").replace("\r", "").replace("\n", "")
            logger.exception("validate_datasets failed for datasource %r", safe_ds)
            raise HTTPException(
                status_code=422,
                detail=(
                    f"validate_datasets failed for datasource '{safe_ds}': {exc}"
                ),
            )
        return [e.model_dump(mode="json") for e in entries]

    @route(
        "POST", "/recommend-population", writes=False,
        responses={400: {"description": "Unresolvable / wrong-kind / cross-datasource items."}},
    )
    async def recommend_population_endpoint(
        request: RecommendPopulationRequest,
    ) -> dict[str, Any]:
        """Recommend the query ``population`` (root) for a set of
        ``dataset.field`` / ``dataset.metric`` items, plus each item's
        relationship-qualified path from that root. Read-only."""
        try:
            rec = await engine.recommend_population(
                request.items, data_source=request.data_source,
                root_hint=request.root_hint,
            )
        except ValueError as exc:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(exc))
        return rec.model_dump(mode="json")

    @route(
        "POST", "/ingest", writes=True,
        responses={
            404: {"description": "Datasource not found."},
            422: {
                "description": (
                    "Datasource configuration error — connection refused, "
                    "authentication failed, schema introspection failed, or "
                    "the datasource config itself is invalid (unresolved "
                    "``${ENV_VAR}`` placeholder, malformed connection string, "
                    "etc.). Original error message in ``detail``."
                ),
            },
        },
    )
    async def ingest(request: IngestRequest) -> dict[str, Any]:
        # Strip newlines from the user-controlled datasource name before it
        # reaches the log or the response detail (S5145 — log-injection
        # surface). The ds value already round-tripped through Pydantic so
        # this is purely defence-in-depth.
        safe_ds_name = request.datasource.replace("\r", "").replace("\n", "")
        try:
            ds = await storage.get_datasource(request.datasource)
        except ValueError as exc:
            # ``storage.get_datasource`` calls ``resolve_env_vars()`` which
            # raises ValueError for unresolved ``${ENV_VAR}`` placeholders.
            # User-correctable, so 422 not 500.
            logger.exception(
                "Ingest config error for datasource %r", safe_ds_name
            )
            raise HTTPException(
                status_code=422,
                detail=f"Ingest failed for datasource '{safe_ds_name}': {exc}",
            )
        if ds is None:
            raise HTTPException(
                status_code=404, detail=f"Datasource '{request.datasource}' not found"
            )
        try:
            result = await engine_ingestion.ingest_datasource_idempotent(
                datasource=ds,
                storage=storage,
                client=engine.client_for(ds),
                include_tables=request.include_tables,
                exclude_tables=request.exclude_tables,
                schema=request.schema_name,
                schemas=request.schemas,
                all_schemas=request.all_schemas,
                surface_internals=request.surface_internals,
            )
        except (SQLAlchemyError, SqlClientError) as exc:
            # OperationalError / DatabaseError both derive from SQLAlchemyError
            # (Sonar S5713 — catching them separately is redundant).
            logger.exception("Ingest failed for datasource %r", safe_ds_name)
            raise HTTPException(
                status_code=422,
                detail=(
                    f"Ingest failed for datasource '{safe_ds_name}': {exc}"
                ),
            )
        except ValueError as exc:
            # Non-SQLAlchemy config errors raised inside the introspection
            # path (e.g. malformed connection string, missing required
            # field) — user-correctable.
            logger.exception(
                "Ingest config error for datasource %r", safe_ds_name
            )
            raise HTTPException(
                status_code=422,
                detail=f"Ingest failed for datasource '{safe_ds_name}': {exc}",
            )
        if result.errors:
            # Partial failure — at least one dataset failed to persist.
            # Mirror the CLI's exit-1 behaviour by surfacing 422 with the
            # full IdempotentIngestResult body (additions/to_delete/errors).
            #
            # ``result.skipped`` deliberately does not trigger 422 (though it
            # does make `slayer ingest` exit 1): a REST client can't act on the
            # `--exclude` remedy, so a permanently unmodellable object would
            # else 422 forever. Skips travel in the 200 body instead.
            raise HTTPException(
                status_code=422, detail=result.model_dump(mode="json")
            )
        return result.model_dump(mode="json")

    # ---------- Memory endpoints ------------------------------

    memory_service = MemoryService(storage=storage, help_catalog=help_catalog,
                                   statement_queries=statement_queries(engine))

    @route(
        "POST", "/memories", writes=True,
        responses={
            400: {
                "description": (
                    "Invalid input: empty learning, empty entity list, "
                    "ambiguous bare-name reference, or unknown entity."
                )
            }
        },
    )
    async def save_memory(request: SaveMemoryRequest) -> dict[str, Any]:
        try:
            response = await memory_service.save_memory(
                learning=request.learning,
                linked_entities=request.linked_entities,
                id=request.id,
                description=request.description,
            )
        except ValueError as exc:  # EntityResolutionError/AmbiguousModelError are ValueError subclasses
            raise HTTPException(status_code=400, detail=str(exc))
        return response.model_dump(mode="json")

    @route(
        "DELETE", "/memories/{memory_id}", writes=True,
        responses={
            400: {"description": "Invalid memory id (charset violation)."},
            404: {"description": "Memory not found."},
        },
    )
    async def delete_memory(memory_id: str) -> dict[str, Any]:
        try:
            response = await memory_service.forget_memory(identifier=memory_id)
        except MemoryNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        return response.model_dump(mode="json")

    # ---------- Semantic search -----------------------------


    @route(
        "POST", "/search", writes=False,
        responses={
            400: {
                "description": (
                    "Invalid input: ambiguous bare-name reference, "
                    "unknown entity, or malformed query payload."
                )
            }
        },
    )
    async def search(request: SearchRequest) -> dict[str, Any]:
        try:
            response = await search_service.search(
                entities=request.entities,
                query=request.query,
                question=request.question,
                datasource=request.datasource,
                max_results=request.max_results,
                cypher_filter=request.cypher_filter,
                kinds=request.kinds,
                compact=request.compact,
            )
        except ValueError as exc:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(exc))
        return response.model_dump(mode="json")

    inspect_service = InspectService(storage=storage, engine=engine, help_catalog=help_catalog)

    @route(
        "POST", "/inspect", writes=False,
        responses={
            400: {
                "description": (
                    "Invalid input: bad entity_type / format, negative "
                    "descriptions_max_chars, or an unresolvable reference."
                )
            }
        },
    )
    async def inspect(request: InspectRequest) -> dict[str, Any]:
        try:
            result = await inspect_service.inspect(
                reference=request.reference,
                entity_type=request.entity_type,
                compact=request.compact,
                format=request.format,
                num_rows=request.num_rows,
                show_sql=request.show_sql,
                sections=request.sections,
                descriptions_max_chars=request.descriptions_max_chars,
            )
        except ValueError as exc:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(exc))
        return {"result": result}

    _add_old_routes(app, declared=declared)
    _check_declared(app, declared=declared)
    _advertise_dataset_statements(app)
    return app
