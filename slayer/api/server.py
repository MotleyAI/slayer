"""FastAPI server for SLayer."""

import contextlib
import functools
import logging
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from importlib.metadata import PackageNotFoundError, version as _pkg_version
from typing import Any, TypeVar

import yaml
from sqlalchemy.exc import SQLAlchemyError

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import (
    BaseModel, ConfigDict, Field, ModelWrapValidatorHandler, PrivateAttr, ValidationError, model_validator,
)
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from slayer import usage_reporting
from slayer import otel
from slayer.mcp.server import create_mcp_server
from slayer.core.enums import Conformance
from slayer.core.errors import (
    AmbiguousDatasetError,
    MemoryNotFoundError,
    OssieErrorCode,
    OssieQueryError,
    SchemaDriftError,
    UnknownConformanceError,
    UnknownKeyError,
)
from slayer.core.ossie_conformance import parse_conformance
from slayer.core.format import NumberFormat, encode_json
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import (
    DatasetExtension,
    QueryRefinement,
    SlayerQuery,
    PopulationSpec,
    check_unique_extensions,
    broadcast_already_warned,
    prepare_query_input,
    warn_fresh_broadcast,
    without_null_version,
)
from slayer.core.vocabulary import deprecated_spelling
from slayer.core.warnings import DeprecatedInputWarning, SlayerWarning
from slayer.async_utils import run_sync
from slayer.live_schema import ingestion as engine_ingestion
from slayer.engine.query_engine import ClientFactory, SlayerQueryEngine
from slayer.database.client import SqlClientError
from slayer.live_schema.schema_scope import validate_scope_args
from slayer.inspect.service import InspectService
from slayer.memories.help_seed import seed_help_memories
from slayer.memories.service import MemoryService
from slayer.ontology.documents import content_text, document_name
from slayer.search.service import SearchService
from slayer.storage.base import StorageBackend
from slayer.storage.document_loading import DocumentLoadFailures

logger = logging.getLogger(__name__)

_MCP_MOUNT = "/mcp"


class QueryRequest(BaseModel):
    # Allow extra keys (e.g. forward-compat fields a newer client might send)
    # to pass through to SlayerQuery's pre-validate hook.
    model_config = ConfigDict(extra="allow")

    name: str | None = None  # Run-by-name: backing query for a query-backed dataset
    population: PopulationSpec | None = None
    extensions: list[DatasetExtension] | None = None
    # ``metrics`` and ``dimensions`` entries are strings or ``{"metric", "alias"}`` / ``{"field", "alias"}``,
    # validated downstream by ``SlayerQuery``.
    metrics: list[str | dict[str, Any]] | None = None
    dimensions: list[str | dict[str, Any]] | None = None
    # A string entry is the ``date_trunc('<unit>', expr)`` form, coerced downstream by
    # ``SlayerQuery``.
    time_dimensions: list[str | dict[str, Any]] | None = None
    filter: str | list[str] | None = None
    order: list[dict[str, Any]] | None = None
    limit: int | None = None
    offset: int | None = None
    whole_periods_only: bool | None = None
    # Opt out of the dim-only auto-dedup GROUP BY. Default
    # (``None`` here) keeps the v3 SlayerQuery default (``True``). Set
    # ``False`` to emit raw rows.
    distinct_dimension_values: bool | None = None
    # How aggregates resolve query dimensions unattributable from their root (associate|error).
    to_many_handling: str | None = None
    dry_run: bool | None = None
    explain: bool | None = None
    variables: dict[str, Any] | None = None
    # Run-by-name only: clauses merged into the saved query's final stage.
    refine: QueryRefinement | None = None

    _deprecated_inputs: tuple[DeprecatedInputWarning, ...] = PrivateAttr(default=())

    @model_validator(mode="wrap")
    @classmethod
    def _prepare_query_input(cls, data: Any, handler: ModelWrapValidatorHandler["QueryRequest"]) -> "QueryRequest":
        payloads: list[DeprecatedInputWarning] = []
        data = without_null_version(data)
        fresh = isinstance(data, dict) and "version" not in data
        if isinstance(data, dict):
            data, payloads = prepare_query_input(data)
        request = handler(data)
        request._deprecated_inputs = tuple(payloads)
        if fresh:
            warn_fresh_broadcast(request.to_many_handling)
        return request

    @property
    def deprecated_inputs(self) -> tuple[DeprecatedInputWarning, ...]:
        """Deprecations of the input forms converted while building this request."""
        return self._deprecated_inputs

    @model_validator(mode="after")
    def _one_extension_per_dataset(self) -> "QueryRequest":
        check_unique_extensions(self.extensions)
        return self


_RUN_BY_NAME_FIELDS = frozenset({"name", "variables", "dry_run", "explain", "refine"})


def _refuses_unknown_key(exc: ValueError) -> bool:
    """Whether ``exc`` is, or is a validation error raised by, an unknown-key refusal."""
    if isinstance(exc, UnknownKeyError):
        return True
    return isinstance(exc, ValidationError) and any(
        isinstance((err.get("ctx") or {}).get("error"), UnknownKeyError) for err in exc.errors())


def _dumped(warnings: list[SlayerWarning]) -> list[dict[str, Any]]:
    return [w.model_dump(mode="json") for w in warnings]


class QueryListRequest(BaseModel):
    """Body shape for multi-stage DAG queries at ``POST /query``.

    ``queries`` is a non-empty list of query dicts forming a DAG —
    same shape as ``engine.execute(query=[...])`` and the MCP ``query``
    tool's list form. Order doesn't matter; the engine auto-sorts.
    Top-level ``variables`` / ``dry_run`` / ``explain`` apply to the
    whole execution.
    """

    model_config = ConfigDict(extra="forbid")

    queries: list[dict[str, Any]]
    variables: dict[str, Any] | None = None
    dry_run: bool | None = None
    explain: bool | None = None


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
    sql: str | None = None
    attributes: AttributesResponse | None = None
    # The effective population dataset and whether it was inferred.
    population: str | None = None
    population_inferred: bool = False
    # The datasets supplying the rows (``["unit"]`` with no dimensions).
    row_sources: list[str] = []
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


_T = TypeVar("_T")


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


class SaveMemoryRequest(BaseModel):
    """Body for ``POST /memories``.

    ``linked_entities`` accepts either a list of entity-reference
    strings or an inline ``SlayerQuery`` payload (a JSON object). Both
    forms are dispatched server-side: a list runs strict per-token
    resolution, an object validates as a ``SlayerQuery`` and triggers
    entity extraction (the query is then persisted alongside the
    learning).

    Optional ``id`` lets callers pin the memory's canonical id
    (e.g. for knowledge-base ingestion that wants stable string ids
    like ``kb.policy.42``). Bad charset → 400. Omit → auto-allocated
    int-shaped id.

    Optional ``description`` is a short compact preview
    surfaced by ``search(compact=True)`` and ``inspect``. Hard
    cap of 500 chars; over-cap returns HTTP 400.
    """

    learning: str
    linked_entities: Any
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
    cypher_filter: str | None = None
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
    """Counts each REST request by its matched route template; requests under ``mounted`` count themselves."""

    def __init__(self, app: ASGIApp, *, mounted: str) -> None:
        self.app = app
        self.mounted = mounted

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "")
        if scope["type"] != "http" or not usage_reporting.is_active() or path == self.mounted or path.startswith(f"{self.mounted}/"):
            await self.app(scope, receive, send)
            return
        status: list[int] = []

        async def capture(message: Message) -> None:
            if message["type"] == "http.response.start":
                status.append(message["status"])
            await send(message)

        with usage_reporting.action() as action:
            try:
                await self.app(scope, receive, capture)
            except BaseException as exc:
                self._record(scope, error=exc, dry_run=action.dry_run)
                raise
        error = usage_reporting.HttpError(status[0]) if status and status[0] >= 400 else None
        self._record(scope, error=error, dry_run=action.dry_run)

    @staticmethod
    def _record(scope: Scope, *, error: BaseException | None, dry_run: bool) -> None:
        route = scope.get("route")
        token = _REPLACEMENT_ROUTES.get(route.path, route.path) if isinstance(route, APIRoute) else "other"
        usage_reporting.record(surface="rest", token=token, error=error, dry_run=dry_run)


#: Each pre-2.0 route template, by its replacement.
_OLD_ROUTES = {
    "/datasets": "/models",
    "/datasets/{name}": "/models/{name}",
    "/validate-datasets": "/validate-models",
    "/recommend-population": "/recommend-root-model",
}
_REPLACEMENT_ROUTES = {old: new for new, old in _OLD_ROUTES.items()}


class _DeprecationHeaderMiddleware:
    """Marks every response of a pre-2.0 route with a ``Deprecation`` header."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def marked(message: Message) -> None:
            route = scope.get("route")
            if message["type"] == "http.response.start" and isinstance(route, APIRoute) and route.deprecated:
                message = {**message, "headers": [*message.get("headers", []), (b"deprecation", b"true")]}
            await send(message)

        await self.app(scope, receive, marked)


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


def _add_old_routes(app: FastAPI) -> None:
    """Serve each route of ``_OLD_ROUTES`` at its pre-2.0 template too, marked deprecated."""
    # Snapshot first: add_api_route appends to app.routes.
    renamed = [r for r in app.routes if isinstance(r, APIRoute) and r.path in _OLD_ROUTES]
    for route in renamed:
        old = _OLD_ROUTES[route.path]
        for method in sorted(route.methods):
            app.add_api_route(
                old,
                _route_twin(route.endpoint, old=f"{method} {old}", new=f"{method} {route.path}"),
                methods=[method],
                response_model=route.response_model,
                responses=route.responses,
                deprecated=True,
                name=f"{route.name}_pre_2_0",
            )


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
) -> FastAPI:
    """The REST app with the MCP server mounted at ``/mcp``; a loopback ``host`` keeps its DNS-rebinding check."""
    # Built first: an invalid SLAYER_NOW must fail before any side effect.
    engine = SlayerQueryEngine(storage=storage, client_factory=client_factory)
    # Every route reads datasets, and the live database, through the server's engine.
    storage = engine.storage
    # Seed conceptual-help memories once here; the embedded MCP
    # server below is created with _seed_help=False so the pass never fires
    # twice (mirrors the ingest_on_startup single-orchestration rule).
    run_sync(seed_help_memories(storage=storage))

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
            yield

    app = FastAPI(title="SLayer", version=_slayer_version(), lifespan=lifespan)
    app.add_middleware(_UsageMiddleware, mounted=_MCP_MOUNT)
    app.add_middleware(_DeprecationHeaderMiddleware)
    app.add_middleware(otel.RequestMiddleware, mounted=_MCP_MOUNT)

    # Mount MCP server over SSE at /mcp. The embedded server intentionally
    # does NOT receive `ingest_on_startup` — orchestration happens once,
    # above, so calling `create_app(ingest_on_startup=True)` doesn't fire
    # the orchestrator twice.
    mcp = create_mcp_server(
        storage=storage, always_load_query=always_load_query, client_factory=client_factory, _seed_help=False,
    )
    mcp_app = mcp.sse_app(host=host)
    app.mount(_MCP_MOUNT, mcp_app)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    async def _strict_query(body: Any, *, request: Any) -> tuple[Any, dict[str, bool]]:
        """A strict request: the run's wrapper keys, the rest of the body the query as submitted; the execution flags
        as ``request`` validated them."""
        wrapper: dict[str, Any] = {}
        if isinstance(body, dict):
            wrapper = {k: v for k, v in body.items() if k in _RUN_BY_NAME_FIELDS}
            body = {k: v for k, v in body.items() if k not in _RUN_BY_NAME_FIELDS}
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
                                      conformance=Conformance.OSSIE_L3, dry_run=flags["dry_run"],
                                      explain=flags["explain"])
        usage_reporting.observe_executed(result)
        return result, flags

    def _query_response(result: Any, *, dry_run: bool, explain: bool, deprecations: Any = ()) -> Response:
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
            attributes=attributes,
            warnings=[w.model_dump(mode="json") for w in [*(result.warnings or []), *deprecations]],
            population=result.population,
            population_inferred=result.population_inferred,
            row_sources=list(result.row_sources),
        )
        if dry_run or explain:
            response.sql = result.sql
        body = {"data": response.data, **response.model_dump(mode="json", exclude={"data"})}
        return Response(content=encode_json(body), media_type="application/json")

    @app.exception_handler(RequestValidationError)
    async def _strict_malformed(request: Request, exc: RequestValidationError) -> Any:
        """Under the strict binding a query body that does not validate is malformed (``E_INVALID_QUERY``)."""
        conformance = request.query_params.get("conformance") if request.url.path == "/query" else None
        if conformance is not None:
            # The conformance is chosen before the body is judged: an unknown one is refused as such.
            try:
                chosen = parse_conformance(conformance)
            except UnknownConformanceError as unknown:
                return JSONResponse(status_code=400, content={"detail": str(unknown)})
            if chosen is Conformance.OSSIE_L3:
                refusal = OssieQueryError(OssieErrorCode.E_INVALID_QUERY,
                                          f"the request body is malformed: {exc.errors()}")
                return JSONResponse(status_code=400, content={"detail": jsonable_encoder(refusal.detail())})
        return await request_validation_exception_handler(request, exc)

    @app.post(
        "/query",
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
        },
    )
    async def query(
        request: QueryRequest | QueryListRequest,
        http_request: Request,
        conformance: str = Conformance.SLAYER.value,
    ) -> Response:
        try:
            if parse_conformance(conformance) is Conformance.OSSIE_L3:
                result, flags = await _strict_query(await http_request.json(), request=request)
                return _query_response(result, **flags)
            # Multi-stage DAG: body is ``{"queries": [...], "variables": ...,
            # "dry_run": ..., "explain": ...}``. Mirrors the MCP ``query``
            # tool's list form and ``engine.execute(query=[...])``.
            # Engine auto-sorts the list and validates DAG invariants.
            run_kwargs: dict[str, Any] = {}
            # Conversions made while parsing the request body; the query built from its dump carries none.
            request_deprecations = request.deprecated_inputs if isinstance(request, QueryRequest) else ()
            if isinstance(request, QueryListRequest):
                if not request.queries:
                    raise HTTPException(
                        status_code=400,
                        detail="'queries' must be a non-empty list.",
                    )
                dry_run = bool(request.dry_run)
                explain = bool(request.explain)
                run_query: Any = list(request.queries)
                variables = request.variables or {}
            # Run-by-name: ``{"name": "<dataset>", "refine": {...}, "variables": {...}}``
            # runs the dataset's stored backing query, ``refine`` merged into its
            # final stage. Any other query field (even ``null``) is rejected.
            elif request.name is not None:
                if request.model_fields_set - _RUN_BY_NAME_FIELDS or request.model_extra or request.deprecated_inputs:
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            "When 'name' is supplied for run-by-name, put query clauses in "
                            "'refine' (only 'variables', 'dry_run', 'explain' and 'refine' "
                            "are allowed)."
                        ),
                    )
                dry_run = bool(request.dry_run)
                explain = bool(request.explain)
                run_query = request.name
                variables = request.variables or {}
                run_kwargs["refine"] = request.refine
            elif "refine" in request.model_fields_set:
                raise HTTPException(
                    status_code=400,
                    detail="'refine' requires 'name' (a saved query-backed dataset).",
                )
            else:
                # A rootless query (no name, no population) is valid —
                # the engine infers the population. The query must still project
                # something, which SlayerQuery validation enforces downstream.
                # Exactly the keys sent, nulls included, so SlayerQuery sees every key it must refuse.
                payload = request.model_dump(exclude_unset=True)
                # ``variables`` is consumed at execute() level, not part of
                # SlayerQuery's filter-substitution variables (those merge
                # automatically via the kwarg path).
                variables = payload.pop("variables", None)
                # ``dry_run``/``explain`` are execution-mode flags only — pop
                # them here and pass as engine kwargs so v3 SlayerQuery
                # (extra="forbid") doesn't reject them.
                dry_run = bool(payload.pop("dry_run", False))
                explain = bool(payload.pop("explain", False))
                with broadcast_already_warned():
                    run_query = SlayerQuery.model_validate(payload)
            if dry_run:
                usage_reporting.mark_dry_run()
            usage_reporting.observe_query(run_query)
            result = await engine.execute(
                query=run_query, variables=variables, dry_run=dry_run, explain=explain, **run_kwargs,
            )
            usage_reporting.observe_executed(result)
            return _query_response(result, dry_run=dry_run, explain=explain, deprecations=request_deprecations)
        except OssieQueryError as refusal:
            raise HTTPException(status_code=400, detail=refusal.detail())
        except SchemaDriftError as drift:
            raise HTTPException(
                status_code=422,
                detail={
                    "error": "schema_drift",
                    "datasets": drift.datasets,
                    "to_delete": [
                        e.model_dump(mode="json") for e in drift.to_delete
                    ],
                    "original": str(drift.__cause__) if drift.__cause__ else None,
                },
            )
        except ValueError as e:
            # SlayerError subclasses ValueError; an unknown key is a malformed body (422), the rest 400.
            raise HTTPException(status_code=422 if _refuses_unknown_key(e) else 400, detail=str(e))

    @app.get("/datasets")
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

    @app.get(
        "/datasets/{name}",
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
        if "fields" in data:
            data["fields"] = [c for c in data["fields"] if not c.get("hidden")]
        return data

    @app.post(
        "/datasets",
        responses={400: {"description": "Dataset failed validation (e.g. user-supplied cache fields on a query-backed dataset, save-time SQL generation failure)."}},
    )
    async def create_dataset(dataset: SlayerDataset) -> dict[str, Any]:
        # Route through engine.save_dataset so query-backed datasets get cache
        # populated (and user-supplied cache fields are rejected).
        notes: list[SlayerWarning] = []
        try:
            await engine.save_dataset(dataset, warnings_out=notes)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "created", "name": dataset.name, "warnings": _dumped(notes)}

    @app.put(
        "/datasets/{name}",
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
            await engine.save_dataset(dataset, warnings_out=notes)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "updated", "name": name, "warnings": _dumped(notes)}

    @app.delete(
        "/datasets/{name}",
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

    @app.get("/semantic-models")
    async def list_semantic_models(data_source: str | None = None) -> list[dict[str, str]]:
        return [{"data_source": ds, "name": n} for ds, n in await storage.list_semantic_models(data_source=data_source)]

    @app.get("/semantic-models/{data_source}/{name}", responses={404: {"description": "Semantic model not found."}})
    async def get_semantic_model(data_source: str, name: str) -> dict[str, str]:
        text = await storage.get_semantic_model_text(name, data_source=data_source)
        if text is None:
            raise HTTPException(status_code=404, detail=f"Semantic model '{data_source}.{name}' not found")
        return {"data_source": data_source, "name": name, "text": text}

    @app.post("/semantic-models", responses={400: {"description": "The document was refused."}})
    async def create_semantic_model(body: SemanticModelRequest) -> dict[str, Any]:
        if body.data_source is None:
            raise HTTPException(status_code=400, detail="data_source is required")
        notes: list[SlayerWarning] = []
        try:
            await storage.create_semantic_model(data_source=body.data_source, name=body.name, content=body.content,
                                                datasets=body.datasets, warnings_out=notes)
        except ValueError as e:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "created", "warnings": _dumped(notes)}

    @app.put("/semantic-models/{data_source}/{name}", responses={400: {"description": "The document was refused."}})
    async def replace_semantic_model(data_source: str, name: str, body: SemanticModelRequest) -> dict[str, Any]:
        if body.content is None:
            raise HTTPException(status_code=400, detail="content is required")
        text = body.content if isinstance(body.content, str) else yaml.safe_dump(body.content, sort_keys=False)
        notes: list[SlayerWarning] = []
        try:
            await storage.save_semantic_model_text(data_source=data_source, name=name, text=text, warnings_out=notes)
        except ValueError as e:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "replaced", "name": name, "warnings": _dumped(notes)}

    @app.delete("/semantic-models/{data_source}/{name}", responses={
        404: {"description": "Semantic model not found."},
        400: {"description": "The delete would break a stored dependent."}})
    async def delete_semantic_model(data_source: str, name: str) -> dict[str, Any]:
        if not await _refused_as_400(storage.delete_semantic_model(name, data_source=data_source)):
            raise HTTPException(status_code=404, detail=f"Semantic model '{data_source}.{name}' not found")
        return {"status": "deleted", "name": name}

    # Pass the engine so the search service's post-fusion
    # field-hit hook can auto-refresh stale categorical fields.
    search_service = SearchService(storage=storage, engine=engine)

    @app.get("/ontologies")
    async def list_ontologies() -> list[dict[str, str]]:
        return [{"name": n} for n in await storage.list_ontologies()]

    @app.get("/ontologies/{name}", responses={404: {"description": "Ontology not found."},
                                              400: {"description": "The name is not a valid ontology name."}})
    async def get_ontology(name: str) -> dict[str, str]:
        text = await _refused_as_400(storage.get_ontology_text(name))
        if text is None:
            raise HTTPException(status_code=404, detail=f"Ontology '{name}' not found")
        return {"name": name, "text": text}

    @app.post("/ontologies", responses={400: {"description": "The document was refused."}})
    async def create_ontology(body: DocumentRequest) -> dict[str, Any]:
        text = content_text(body.content)
        name = _named(text)
        notes: list[SlayerWarning] = []
        await _refused_as_400(storage.save_ontology_text(name=name, text=text, warnings_out=notes))
        return {"status": "created", "name": name, "warnings": _dumped(notes),
                "notes": await search_service.refresh_after_concept_change()}

    @app.put("/ontologies/{name}", responses={400: {"description": "The document was refused."}})
    async def replace_ontology(name: str, body: DocumentRequest) -> dict[str, Any]:
        notes: list[SlayerWarning] = []
        await _refused_as_400(storage.save_ontology_text(name=name, text=content_text(body.content),
                                                         warnings_out=notes))
        return {"status": "replaced", "name": name, "warnings": _dumped(notes),
                "notes": await search_service.refresh_after_concept_change()}

    @app.delete("/ontologies/{name}", responses={404: {"description": "Ontology not found."},
                                                400: {"description": "A stored mapping resolves against it."}})
    async def delete_ontology(name: str) -> dict[str, Any]:
        if not await _refused_as_400(storage.delete_ontology(name)):
            raise HTTPException(status_code=404, detail=f"Ontology '{name}' not found")
        return {"status": "deleted", "name": name, "notes": await search_service.refresh_after_concept_change()}

    @app.get("/ontology-mappings")
    async def list_ontology_mappings(data_source: str | None = None) -> list[dict[str, str]]:
        return [{"data_source": ds, "name": n} for ds, n in await storage.list_ontology_mappings(data_source)]

    @app.get("/ontology-mappings/{data_source}/{name}", responses={
        404: {"description": "Mapping not found."}, 400: {"description": "The name is not a valid mapping name."}})
    async def get_ontology_mapping(data_source: str, name: str) -> dict[str, str]:
        text = await _refused_as_400(storage.get_ontology_mapping_text(name, data_source))
        if text is None:
            raise HTTPException(status_code=404, detail=f"Mapping '{data_source}.{name}' not found")
        return {"data_source": data_source, "name": name, "text": text}

    @app.post("/ontology-mappings", responses={400: {"description": "The document was refused."}})
    async def create_ontology_mapping(body: MappingRequest) -> dict[str, Any]:
        text = content_text(body.content)
        name = _named(text)
        warnings_out: list[SlayerWarning] = []
        notes = await _refused_as_400(storage.save_ontology_mapping_text(data_source=body.data_source, name=name,
                                                                         text=text, warnings_out=warnings_out))
        notes += await search_service.refresh_after_concept_change(body.data_source)
        return {"status": "created", "name": name, "notes": notes, "warnings": _dumped(warnings_out)}

    @app.put("/ontology-mappings/{data_source}/{name}", responses={400: {"description": "The document was refused."}})
    async def replace_ontology_mapping(data_source: str, name: str, body: DocumentRequest) -> dict[str, Any]:
        warnings_out: list[SlayerWarning] = []
        notes = await _refused_as_400(storage.save_ontology_mapping_text(data_source=data_source, name=name,
                                                                         text=content_text(body.content),
                                                                         warnings_out=warnings_out))
        notes += await search_service.refresh_after_concept_change(data_source)
        return {"status": "replaced", "name": name, "notes": notes, "warnings": _dumped(warnings_out)}

    @app.delete("/ontology-mappings/{data_source}/{name}", responses={
        404: {"description": "Mapping not found."}, 400: {"description": "The deletion was refused."}})
    async def delete_ontology_mapping(data_source: str, name: str) -> dict[str, Any]:
        if not await _refused_as_400(storage.delete_ontology_mapping(name, data_source)):
            raise HTTPException(status_code=404, detail=f"Mapping '{data_source}.{name}' not found")
        return {"status": "deleted", "name": name, "notes": await search_service.refresh_after_concept_change(data_source)}

    @app.get("/datasources/priority")
    async def get_datasource_priority() -> dict[str, list[str]]:
        return {"priority": await storage.get_datasource_priority()}

    @app.put(
        "/datasources/priority",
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

    @app.get("/datasources")
    async def list_datasources() -> list[dict[str, Any]]:
        result = []
        for name in await storage.list_datasources():
            ds = await storage.get_datasource(name)
            entry: dict[str, Any] = {"name": name}
            if ds:
                entry["type"] = ds.type
            result.append(entry)
        return result

    @app.get(
        "/datasources/{name}",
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

    @app.post(
        "/datasources",
        responses={400: {"description": "Name conflicts with an existing datasource (differs only by case)."}},
    )
    async def create_datasource(datasource: DatasourceConfig) -> dict[str, str]:
        try:
            await storage.save_datasource(datasource)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "created", "name": datasource.name}

    @app.delete(
        "/datasources/{name}",
        responses={404: {"description": "Datasource not found."}},
    )
    async def delete_datasource(name: str) -> dict[str, Any]:
        deleted = await storage.delete_datasource(name)
        if not deleted:
            raise HTTPException(
                status_code=404, detail=f"Datasource '{name}' not found"
            )
        return {"status": "deleted", "name": name}

    @app.post(
        "/validate-datasets",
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

    @app.post(
        "/recommend-population",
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

    @app.post(
        "/ingest",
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

    memory_service = MemoryService(storage=storage)

    @app.post(
        "/memories",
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

    @app.delete(
        "/memories/{memory_id}",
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


    @app.post(
        "/search",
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
                compact=request.compact,
            )
        except ValueError as exc:  # SlayerError is a ValueError subclass
            raise HTTPException(status_code=400, detail=str(exc))
        return response.model_dump(mode="json")

    inspect_service = InspectService(storage=storage, engine=engine)

    @app.post(
        "/inspect",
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

    _add_old_routes(app)
    return app
