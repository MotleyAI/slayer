"""``POST /graphql``, the 405 answer of every other method, and the GraphiQL page on request."""

from __future__ import annotations

import asyncio
import base64
import decimal
import hashlib
import json
import re
from collections.abc import Mapping
from inspect import isawaitable, signature
from typing import Any

from fastapi import FastAPI, Request, Response
from graphql import (
    DocumentNode,
    FieldNode,
    GraphQLError,
    NoSchemaIntrospectionCustomRule,
    OperationDefinitionNode,
    OperationType,
    ValidationRule,
    execute,
    get_operation_ast,
    parse,
    specified_rules,
    validate,
)
from graphql.execution.values import get_variable_values
from graphql.validation.validate import ValidationAbortedError
from pydantic import BaseModel, ConfigDict

import slayer.core.probes as probes
from slayer import usage_reporting
from slayer.core.format import encode_json
from slayer.core.graphql_names import META_FIELD
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.catalog import BuiltSchema
from slayer.graphql.errors import (
    MAX_ERRORS,
    InternalFailure,
    execution_error,
    formatted,
    internal,
    invalid,
    once_per_field,
    request_failure,
)
from slayer.graphql.resolver import QueryRunner, RequestContext, resolve_field
from slayer.graphql.rules import check_rules
from slayer.graphql.schema import LiveSchema, SchemaUnavailable
from slayer.graphql.selection import (
    TOO_MANY_TO_VALIDATE,
    Fragments,
    Path,
    WalkRefused,
    dataset_root_fields,
    field_count_refusal,
    plain_variables,
    runs_no_dataset,
)
from slayer.graphql.settings import GraphQLSettings

GRAPHQL_PATH = "/graphql"
_GRAPHIQL_STYLE = "https://unpkg.com/graphiql@3.9.0/graphiql.min.css"
_GRAPHIQL_SCRIPTS = (
    "https://unpkg.com/react@18.3.1/umd/react.production.min.js",
    "https://unpkg.com/react-dom@18.3.1/umd/react-dom.production.min.js",
    "https://unpkg.com/graphiql@3.9.0/graphiql.min.js",
)
# Posts to ``graphql`` relative to the page, so the page works behind a path prefix.
_GRAPHIQL_INLINE = """
    const fetcher = GraphiQL.createFetcher({ url: "graphql" });
    ReactDOM.createRoot(document.getElementById("graphiql")).render(React.createElement(GraphiQL, { fetcher }));
  """
_GRAPHIQL = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>SLayer GraphiQL</title>
  <link rel="stylesheet" href="{_GRAPHIQL_STYLE}"
        integrity="sha384-QMux00XgRtwRLSYIY3kw2rj1ovk5AuuliAchk+HSQbqdbGFnz9GYuqIlOqxhwCE2" crossorigin="anonymous">
</head>
<body style="margin:0">
  <div id="graphiql" style="height:100vh"></div>
  <script src="{_GRAPHIQL_SCRIPTS[0]}"
          integrity="sha384-DGyLxAyjq0f9SPpVevD6IgztCFlnMF6oW/XQGmfe+IsZ8TqEiDrcHkMLKI6fiB/Z"
          crossorigin="anonymous"></script>
  <script src="{_GRAPHIQL_SCRIPTS[1]}"
          integrity="sha384-gTGxhz21lVGYNMcdJOyq01Edg0jhn/c22nsx0kyqP0TxaV5WVdsSH1fSDUf5YJj1"
          crossorigin="anonymous"></script>
  <script src="{_GRAPHIQL_SCRIPTS[2]}"
          integrity="sha384-8NGfVj4CVlqHajlZj+bPJT4thxPMHMJYn7DWK2CvtopLd02E7qsPHazniBYvVjOO"
          crossorigin="anonymous"></script>
  <script>{_GRAPHIQL_INLINE}</script>
</body>
</html>
"""
_INLINE_HASH = base64.b64encode(hashlib.sha256(_GRAPHIQL_INLINE.encode()).digest()).decode()
_GRAPHIQL_POLICY = "; ".join((
    "default-src 'none'",
    f"script-src {' '.join(_GRAPHIQL_SCRIPTS)} 'sha256-{_INLINE_HASH}'",
    f"style-src {_GRAPHIQL_STYLE} 'unsafe-inline'",
    "img-src data:",
    "font-src data:",
    "connect-src 'self'",
    "frame-ancestors 'none'",
))
_OTHER_METHODS = ["GET", "HEAD", "PUT", "DELETE", "PATCH", "OPTIONS"]

_GRAPHQL_RESPONSE = "application/graphql-response+json"
_JSON = "application/json"
_ERROR_LIMIT = "Too many validation errors"
# graphql-core 3.3 parses ``{ }`` unless told not to; 3.2 never does.
_PARSE_OPTIONS = {"allow_empty_selection_sets": False} if "allow_empty_selection_sets" in signature(
    parse).parameters else {}
# graphql-core 3.3 leaves suggestions out when asked; on 3.2 they are removed from each message.
HIDE_SUGGESTIONS: dict[str, Any] = {"hide_suggestions": True} if "hide_suggestions" in signature(validate).parameters else {}
_SUGGESTION = re.compile(r" ?Did you mean [^?]*\?")


class _Body(BaseModel):
    """A GraphQL-over-HTTP request: the document, its variables and the name of the operation to run."""

    model_config = ConfigDict(frozen=True)

    query: str
    variables: dict[str, Any]
    operation_name: str | None


class _Refused(Exception):
    """A request body that is not a GraphQL request, with its code."""

    def __init__(self, message: str, *, code: str = "INVALID_QUERY") -> None:
        super().__init__(message)
        self.code = code


def _has_surrogate(value: Any) -> bool:
    """Whether ``value`` holds a lone UTF-16 surrogate, which no later step can encode."""
    if isinstance(value, str):
        try:
            value.encode()
        except UnicodeEncodeError:
            return True
        return False
    if isinstance(value, Mapping):
        return any(_has_surrogate(k) or _has_surrogate(v) for k, v in value.items())
    if isinstance(value, list):
        return any(_has_surrogate(v) for v in value)
    return False


def _body(data: Any) -> _Body:
    """``data`` read as a GraphQL request; raises ``_Refused`` naming the key at fault."""
    if isinstance(data, list):
        raise _Refused("The body is a list: batched requests are not supported; send one request per body.")
    if not isinstance(data, dict):
        raise _Refused("The body must be a JSON object with a 'query' string.")
    extensions = data.get("extensions")
    if extensions is not None and not isinstance(extensions, dict):
        raise _Refused("'extensions' must be an object or null.")
    if "query" not in data and extensions is not None and "persistedQuery" in extensions:
        raise _Refused("Persisted queries are not supported; send the document in 'query'.",
                       code="PERSISTED_QUERY_NOT_SUPPORTED")
    query, variables, name = data.get("query"), data.get("variables"), data.get("operationName")
    if not isinstance(query, str):
        raise _Refused("'query' must be a string holding the GraphQL document.")
    if variables is not None and not isinstance(variables, dict):
        raise _Refused("'variables' must be an object or null.")
    if name is not None and not isinstance(name, str):
        raise _Refused("'operationName' must be a string or null.")
    if _has_surrogate(query) or _has_surrogate(name) or _has_surrogate(variables):
        raise _Refused("The body holds a lone UTF-16 surrogate, which is not text.")
    return _Body(query=query, variables=variables or {}, operation_name=name)


def _qualities(header: str) -> dict[str, float]:
    """The quality of each media type ``header`` names, compared without case; a ``q`` that is not a number is 0."""
    out: dict[str, float] = {}
    for entry in header.split(","):
        media, *parameters = entry.split(";")
        quality = 1.0
        for parameter in parameters:
            name, _, value = parameter.partition("=")
            if name.strip().lower() == "q":
                try:
                    quality = float(value.strip())
                except ValueError:
                    quality = 0.0
        media = media.strip().lower()
        out[media] = max(out.get(media, 0.0), quality)
    return out


def _accepted(header: str) -> str:
    """The response media type ``header`` asks for under RFC 9110: the named type of higher quality, the GraphQL
    response type on a tie, JSON when neither is named with a quality above 0."""
    quality = _qualities(header)
    graphql_response = quality.get(_GRAPHQL_RESPONSE, 0.0)
    return _GRAPHQL_RESPONSE if graphql_response > 0 and graphql_response >= quality.get(_JSON, 0.0) else _JSON


class _Media(BaseModel):
    """The response media type the client accepts, and the status a refused document answers with."""

    media_type: str
    refused_status: int

    @classmethod
    def of(cls, request: Request) -> _Media:
        media_type = _accepted(request.headers.get("accept", ""))
        return cls(media_type=media_type, refused_status=400 if media_type == _GRAPHQL_RESPONSE else 200)

    async def answer(self, body: dict[str, Any], *, status: int, headers: dict[str, str] | None = None) -> Response:
        """``body`` encoded in a worker thread, so other requests are answered meanwhile."""
        content = await asyncio.to_thread(encode_json, body)
        return Response(content=content, status_code=status, media_type=self.media_type, headers=headers)

    async def refuse(self, errors: list[dict[str, Any]], *, status: int | None = None) -> Response:
        """A request refused before execution: ``errors`` and no ``data``; usage counts it failed, and the request
        span carries the code."""
        code = errors[0]["extensions"]["code"]
        usage_reporting.mark_failed(request_failure(code))
        probes.current().set({"error.type": code})
        return await self.answer({"errors": errors}, status=self.refused_status if status is None else status)


def _operation(document: DocumentNode, *, name: str | None) -> OperationDefinitionNode | str:
    """The operation that runs, or why none can be chosen."""
    operations = [d for d in document.definitions if isinstance(d, OperationDefinitionNode)]
    if not operations:
        return "The document has no operation to run."
    chosen = get_operation_ast(document, name)
    if chosen is not None:
        return chosen
    if name is None:
        return "The document holds several operations, so operationName must name the one to run."
    return f"The document has no operation named {name!r}."


class _NoMetaRule(ValidationRule):
    """Refuses ``_meta``, which lists the names the schema skipped, while introspection is off."""

    def enter_field(self, node: FieldNode, *_args: Any) -> None:
        parent = self.context.get_parent_type()
        schema = self.context.schema
        if node.name.value == META_FIELD and parent is not None and parent is schema.query_type:
            self.report_error(GraphQLError(
                f"GraphQL introspection has been disabled, but the requested query contained the field "
                f"'{META_FIELD}'.", node))


def _validation_errors(errors: list[GraphQLError]) -> list[dict[str, Any]]:
    """graphql-core's validation errors; an abort that is not its error limit is the walker's own refusal."""
    out: list[dict[str, Any]] = []
    for error in errors:
        if isinstance(error, ValidationAbortedError) and not error.message.startswith(_ERROR_LIMIT):
            out.append(invalid(TOO_MANY_TO_VALIDATE))
        else:
            out.append(formatted(error, default="INVALID_QUERY"))
    return out


class _Checked(BaseModel):
    """The refusals of the operation that runs, or what running it needs: whether it reads only the schema, its
    dataset root fields in document order, and the row share of each without ``limit``."""

    errors: list[dict[str, Any]] = []
    introspection: bool = False
    roots: list[Path] = []
    share: int = 0


def _checked(
    built: BuiltSchema, *, document: DocumentNode, operation: OperationDefinitionNode, body: _Body,
    settings: GraphQLSettings,
) -> _Checked:
    """The usage key and the field count first, then GraphQL validation, then the variables and the limit rules."""
    raw = body.variables
    hidden = {} if settings.introspection else HIDE_SUGGESTIONS
    try:
        introspection = runs_no_dataset(operation, fragments=Fragments.of(document), variables=raw,
                                        namespaces=built.entries)
        if introspection:
            usage_reporting.mark_introspection()
        refusal = field_count_refusal(operation, fragments=Fragments.of(document), variables=raw,
                                      limit=settings.max_fields)
    except WalkRefused as error:
        refusal = str(error)
    if refusal:
        return _Checked(errors=[invalid(refusal)])
    rules = specified_rules if settings.introspection else [*specified_rules, NoSchemaIntrospectionCustomRule,
                                                           _NoMetaRule]
    found = validate(built.graphql_schema, document, rules, max_errors=MAX_ERRORS - 1, **hidden)
    if found:
        return _Checked(errors=_validation_errors(found)[:MAX_ERRORS])
    coerced = get_variable_values(built.graphql_schema, operation.variable_definitions or (), raw,
                                  max_errors=MAX_ERRORS - 1, **hidden)
    if isinstance(coerced, list):
        return _Checked(errors=[formatted(e, default="INVALID_QUERY") for e in coerced][:MAX_ERRORS])
    variables = plain_variables(coerced)
    rules_check = check_rules(built, operation=operation, fragments=Fragments.of(document), variables=variables,
                              settings=settings)
    if rules_check.errors:
        return _Checked(errors=[formatted(e, default="INVALID_QUERY") for e in rules_check.errors][:MAX_ERRORS])
    roots = dataset_root_fields(operation, fragments=Fragments.of(document), variables=variables,
                                namespaces=built.entries)
    return _Checked(introspection=introspection, roots=list(roots), share=rules_check.share)


def _without_suggestions(errors: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """``errors`` with every name suggestion removed from their messages, for graphql-core 3.2."""
    return [{**error, "message": _SUGGESTION.sub("", error["message"])} for error in errors]


def _first_failure(errors: list[GraphQLError], *, roots: list[Path]) -> str:
    """The code of the first failed dataset root field in document order."""
    order = {root: i for i, root in enumerate(roots)}

    def place(error: GraphQLError) -> int:
        return order.get(tuple(str(p) for p in (error.path or ())[:2]), len(order))

    first = min(errors, key=place)
    return str((first.extensions or {}).get("code", "INTERNAL"))


def _is_json(request: Request) -> bool:
    return request.headers.get("content-type", "").split(";")[0].strip().lower() == _JSON


async def _read(request: Request, *, limit: int) -> bytes | None:
    """The request body, or ``None`` once it passes ``limit`` bytes; ``Content-Length`` is checked first."""
    length = request.headers.get("content-length", "")
    if length.isdigit() and int(length) > limit:
        return None
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


def _wants_page(request: Request) -> bool:
    """Whether ``Accept`` names ``text/html`` itself with a quality above 0; wildcards do not count."""
    return _qualities(request.headers.get("accept", "")).get("text/html", 0.0) > 0


class _Route:
    """The handlers of ``/graphql``: what one request needs of the app, held for all of them."""

    def __init__(
        self, *, engine: SlayerQueryEngine, settings: GraphQLSettings, graphiql: bool, run: QueryRunner,
        live_schema: LiveSchema,
    ) -> None:
        self.engine = engine
        self.settings = settings
        self.graphiql = graphiql
        self.run = run
        self.live_schema = live_schema

    async def graphql_endpoint(self, request: Request) -> Response:
        settings = self.settings
        media = _Media.of(request)
        if not _is_json(request):
            return await media.refuse([invalid("The body must be application/json.")], status=415)
        raw = await _read(request, limit=settings.max_request_bytes)
        if raw is None:
            return await media.refuse([invalid(f"The request exceeds {settings.max_request_bytes} bytes.")],
                                      status=400)
        try:
            body = _body(json.loads(raw, parse_float=decimal.Decimal))
        except _Refused as error:
            return await media.refuse([{"message": str(error), "extensions": {"code": error.code}}], status=400)
        except (ValueError, RecursionError):
            return await media.refuse([invalid("The body must be JSON with a 'query' string.")], status=400)
        try:
            built = await self.live_schema.get()
        except SchemaUnavailable as error:
            usage_reporting.mark_failed(InternalFailure())
            return await media.answer({"errors": [internal(str(error))]}, status=503,
                                      headers={"Retry-After": str(error.retry_after)})
        return await self._run(built, body=body, media=media)

    async def _run(self, built: BuiltSchema, *, body: _Body, media: _Media) -> Response:
        settings = self.settings
        if len(body.query.encode()) > settings.max_document_bytes:
            return await media.refuse([invalid(f"The document exceeds {settings.max_document_bytes} bytes.")])
        request_probe = probes.current()
        request_probe.set({"graphql.document": body.query})
        try:
            document = parse(body.query, **_PARSE_OPTIONS)
        except GraphQLError as error:
            return await media.refuse([formatted(error, default="INVALID_QUERY")])
        except RecursionError:
            return await media.refuse([invalid("The document is nested too deeply.")])
        operation = _operation(document, name=body.operation_name)
        if isinstance(operation, str):
            return await media.refuse([invalid(operation)])
        request_probe.set({
            "graphql.operation.type": operation.operation.value,
            **({"graphql.operation.name": operation.name.value} if operation.name else {}),
        })
        if operation.operation is not OperationType.QUERY:
            return await media.refuse([invalid("Only query operations are accepted.")])
        try:
            checked = await asyncio.to_thread(_checked, built, document=document, operation=operation, body=body,
                                              settings=settings)
        except RecursionError:
            checked = _Checked(errors=[invalid("The document is nested too deeply.")])
        if checked.errors:
            errors = checked.errors if settings.introspection or HIDE_SUGGESTIONS else _without_suggestions(
                checked.errors)
            return await media.refuse(errors)
        cached = not operation.variable_definitions and checked.introspection
        key = (body.query, body.operation_name)
        answer = built.answers.get(key) if cached else None
        if answer is None:
            answer = await self._execute(built, document=document, body=body, checked=checked)
            if cached and "errors" not in answer:
                built.answers.put(key, answer)
        return await media.answer(answer, status=200)

    async def _execute(
        self, built: BuiltSchema, *, document: DocumentNode, body: _Body, checked: _Checked,
    ) -> dict[str, Any]:
        settings = self.settings
        context = RequestContext(engine=self.engine, settings=settings, run=self.run, share=checked.share,
                                 running=asyncio.Semaphore(settings.max_concurrent_fields))
        result = execute(built.graphql_schema, document, variable_values=body.variables,
                         operation_name=body.operation_name, context_value=context,
                         **({} if settings.introspection else HIDE_SUGGESTIONS))
        if isawaitable(result):
            result = await result
        answer: dict[str, Any] = {"data": result.data}
        request_probe = probes.current()
        if result.data is None:
            usage_reporting.mark_failed(InternalFailure())
            request_probe.set({"error.type": "INTERNAL"})
            answer["errors"] = [execution_error(e) for e in result.errors or []] or [internal()]
        elif result.errors:
            usage_reporting.mark_failed(request_failure(_first_failure(result.errors, roots=checked.roots)))
            if any("code" not in (e.extensions or {}) for e in result.errors):  # a value failed to be written
                request_probe.set({"error.type": "INTERNAL"})
            answer["errors"] = [execution_error(e) for e in once_per_field(result.errors)]
        if "errors" in answer and not settings.introspection and not HIDE_SUGGESTIONS:
            answer["errors"] = _without_suggestions(answer["errors"])
        if context.warnings:
            answer["extensions"] = {"warnings": context.warnings}
        return answer

    async def other_methods(self, request: Request) -> Response:
        if self.graphiql and request.method == "GET" and _wants_page(request):
            return Response(_GRAPHIQL, media_type="text/html", headers={"Content-Security-Policy": _GRAPHIQL_POLICY})
        return await _Media.of(request).answer(
            {"errors": [{"message": f"{request.method} is not allowed; send the request with POST.",
                         "extensions": {"code": "METHOD_NOT_ALLOWED"}}]},
            status=405, headers={"Allow": "GET, POST" if self.graphiql else "POST"})


def add_graphql_route(
    app: FastAPI, *, engine: SlayerQueryEngine, settings: GraphQLSettings, graphiql: bool, run: QueryRunner,
) -> LiveSchema:
    """Serve GraphQL at ``POST /graphql``, running queries with ``run``; ``graphiql`` adds the page at ``GET``. The
    live schema is returned, for the app to start its first build."""
    live_schema = LiveSchema(engine=engine, resolve=resolve_field, backoff=settings.rebuild_backoff_seconds)
    app.state.graphql_schema = live_schema
    route = _Route(engine=engine, settings=settings, graphiql=graphiql, run=run, live_schema=live_schema)
    app.post(GRAPHQL_PATH)(route.graphql_endpoint)
    app.api_route(GRAPHQL_PATH, methods=_OTHER_METHODS, include_in_schema=False)(route.other_methods)
    return live_schema
