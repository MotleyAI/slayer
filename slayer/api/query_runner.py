"""The one execution path for a query body: shared by ``POST /query`` and the GraphQL endpoint."""

from __future__ import annotations

from typing import Any

from pydantic import (
    BaseModel, ConfigDict, ModelWrapValidatorHandler, PrivateAttr, ValidationError, field_validator, model_validator,
)

from slayer import usage_reporting
from slayer.core.enums import Conformance
from slayer.core.errors import SlayerError, UnknownKeyError
from slayer.core.format import read_parameters
from slayer.core.query import (
    DatasetExtension,
    PopulationSpec,
    QueryRefinement,
    SetQuery,
    SlayerQuery,
    broadcast_already_warned,
    check_unique_extensions,
    prepare_query_input,
    warn_fresh_broadcast,
    without_null_version,
)
from slayer.core.warnings import DeprecatedInputWarning, ResponseTruncationWarning
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.engine.slayer_sql import observing


class QueryRequest(BaseModel):
    """Body shape for one query at ``POST /query``, or a run-by-name of a query-backed dataset."""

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
    filters: str | list[str] | None = None
    order: list[dict[str, Any]] | None = None
    limit: int | None = None
    offset: int | None = None
    whole_periods_only: bool | None = None
    # Opt out of the dim-only auto-dedup GROUP BY. Default
    # (``None`` here) keeps the SlayerQuery default (``True``). Set
    # ``False`` to emit raw rows.
    distinct_dimension_values: bool | None = None
    # How aggregates resolve query dimensions unattributable from their root (associate|error).
    to_many_handling: str | None = None
    complete: list[str] | bool | None = None
    fill_value: bool | int | float | str | None = None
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


class SqlRequest(BaseModel):
    """Body of ``POST /sql``: a SLayer SQL statement and how to run it; any other key is refused."""

    model_config = ConfigDict(extra="forbid")

    sql: str
    #: Its positional values in their JSON form (``read_parameters``).
    parameters: list[Any] | None = None
    variables: dict[str, Any] | None = None
    data_source: str | None = None
    dry_run: bool = False
    explain: bool = False

    @field_validator("parameters", mode="before")
    @classmethod
    def _typed_parameters(cls, value: Any) -> Any:
        return value if value is None else read_parameters(value)


RUN_BY_NAME_FIELDS = frozenset({"name", "variables", "dry_run", "explain", "refine"})


class QueryInputError(SlayerError):
    """A request body the query path refuses before the engine runs (answered 400 on REST)."""


class QueryRun(BaseModel):
    """One executed query: the query as it ran, the engine result and the flags it ran with."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    query: Any
    result: SlayerResponse
    dry_run: bool
    explain: bool
    deprecations: tuple[DeprecatedInputWarning, ...] = ()


def refuses_unknown_key(exc: ValueError) -> bool:
    """Whether ``exc`` is, or is a validation error raised by, an unknown-key refusal."""
    if isinstance(exc, UnknownKeyError):
        return True
    return isinstance(exc, ValidationError) and any(
        isinstance((err.get("ctx") or {}).get("error"), UnknownKeyError) for err in exc.errors())


# The hint of a cut a caller can page past.
PAGE_HINT = "pass limit and offset to page through the rest"


def cap_leaf(query: SlayerQuery | SetQuery | dict[str, Any], *, rows: int) -> tuple[Any, bool]:
    """``query`` with ``limit`` one past ``rows`` when it has none, and whether it was capped; the input is never
    changed."""
    if isinstance(query, dict):
        if query.get("limit") is not None:
            return query, False
        return {**query, "limit": rows + 1}, True
    if query.limit is not None:
        return query, False
    return query.model_copy(update={"limit": rows + 1}), True


def cap_rows(result: SlayerResponse, *, rows: int, hint: str) -> None:
    """Keep the first ``rows`` rows of a capped query's result, announcing a cut with a truncation warning."""
    if result.row_count <= rows:
        return
    result.data = result.data[:rows]
    result.rows = result.rows[:rows]
    result.warnings = [*result.warnings, ResponseTruncationWarning(returned_rows=rows, hint=hint)]


def parse_request(body: dict[str, Any]) -> QueryRequest | QueryListRequest:
    """A raw body as ``POST /query`` reads it: the DAG form when it has ``queries``."""
    return QueryListRequest.model_validate(body) if "queries" in body else QueryRequest.model_validate(body)


async def _run_built(
    *, engine: SlayerQueryEngine, query: SlayerQuery, variables: dict[str, Any], data_source: str | None,
    cap: int | None,
) -> QueryRun:
    """A built query's run; with ``cap``, a query sent without ``limit`` returns at most ``cap`` rows and says so."""
    if cap is None:
        return await _execute(engine=engine, query=query, variables=variables, dry_run=False, explain=False,
                              data_source=data_source)
    capped_query, capped = cap_leaf(query, rows=cap)
    run = await _execute(engine=engine, query=capped_query, variables=variables, dry_run=False, explain=False,
                         data_source=data_source)
    if capped:
        cap_rows(run.result, rows=cap, hint=PAGE_HINT)
    return run


async def run_query(
    *,
    engine: SlayerQueryEngine,
    body: QueryRequest | QueryListRequest | SlayerQuery | dict[str, Any],
    variables: dict[str, Any] | None = None,
    data_source: str | None = None,
    cap: int | None = None,
) -> QueryRun:
    """Run one ``POST /query`` body, or a built query with its ``variables``; ``data_source`` pins dataset names, and
    ``cap`` bounds the rows of a built query sent without ``limit``, announcing a cut."""
    if isinstance(body, SlayerQuery):
        return await _run_built(engine=engine, query=body, variables=variables or {}, data_source=data_source,
                                cap=cap)
    request =parse_request(body) if isinstance(body, dict) else body
    run_kwargs: dict[str, Any] = {}
    # Conversions made while parsing the request body; the query built from its dump carries none.
    deprecations = request.deprecated_inputs if isinstance(request, QueryRequest) else ()
    if isinstance(request, QueryListRequest):
        if not request.queries:
            raise QueryInputError("'queries' must be a non-empty list.")
        dry_run, explain = bool(request.dry_run), bool(request.explain)
        run_query_input: Any = list(request.queries)
        variables = request.variables or {}
    elif request.name is not None:
        if request.model_fields_set - RUN_BY_NAME_FIELDS or request.model_extra or request.deprecated_inputs:
            raise QueryInputError(
                "When 'name' is supplied for run-by-name, put query clauses in "
                "'refine' (only 'variables', 'dry_run', 'explain' and 'refine' "
                "are allowed)."
            )
        dry_run, explain = bool(request.dry_run), bool(request.explain)
        run_query_input = request.name
        variables = request.variables or {}
        run_kwargs["refine"] = request.refine
    elif "refine" in request.model_fields_set:
        raise QueryInputError("'refine' requires 'name' (a saved query-backed dataset).")
    else:
        # Exactly the keys sent, nulls included, so SlayerQuery sees every key it must refuse.
        payload = request.model_dump(exclude_unset=True)
        variables = payload.pop("variables", None)
        dry_run = bool(payload.pop("dry_run", False))
        explain = bool(payload.pop("explain", False))
        with broadcast_already_warned():
            run_query_input = SlayerQuery.model_validate(payload)
    return await _execute(engine=engine, query=run_query_input, variables=variables, dry_run=dry_run,
                          explain=explain, data_source=data_source, deprecations=deprecations, **run_kwargs)


async def _execute(
    *, engine: SlayerQueryEngine, query: Any, variables: dict[str, Any] | None, dry_run: bool, explain: bool,
    data_source: str | None, deprecations: tuple[DeprecatedInputWarning, ...] = (), **run_kwargs: Any,
) -> QueryRun:
    if dry_run:
        usage_reporting.mark_dry_run()
    usage_reporting.observe_query(query)
    result = await engine.execute(
        query=query, variables=variables, dry_run=dry_run, explain=explain, data_source=data_source, **run_kwargs,
    )
    usage_reporting.observe_executed(result)
    return QueryRun(query=query, result=result, dry_run=dry_run, explain=explain, deprecations=deprecations)


async def run_statement(
    *, engine: SlayerQueryEngine, text: str, variables: dict[str, Any] | None, parameters: list[Any] | None,
    data_source: str | None, dry_run: bool, explain: bool, conformance: Conformance | str, row_cap: int | None = None,
) -> SlayerResponse:
    """Run SLayer SQL statement ``text`` through the engine, its native queries observed for usage reporting."""
    if dry_run:
        usage_reporting.mark_dry_run()
    with observing(usage_reporting.observe_query):
        result = await engine.execute_slayer_sql(text, variables=variables, parameters=parameters, dry_run=dry_run,
                                                 explain=explain, data_source=data_source, conformance=conformance,
                                                 row_cap=row_cap)
    usage_reporting.observe_executed(result)
    return result
