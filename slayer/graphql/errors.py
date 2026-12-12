"""The one error map of the GraphQL endpoint: error codes, and messages in GraphQL terms; database and internal
failures keep their text in the server log."""

from __future__ import annotations

import logging
import re
from collections.abc import Callable
from typing import Any, Literal

from graphql import FieldNode, GraphQLError

from slayer.core.errors import (
    DatasourceFieldError,
    MissingDriverError,
    ReadOnlyConnectionError,
    SchemaDriftError,
    UnsupportedDriverError,
)
from slayer.database.errors import DATABASE_FAILURES, database_failure_kind

logger = logging.getLogger(__name__)

ErrorCode = Literal["INVALID_QUERY", "PERSISTED_QUERY_NOT_SUPPORTED", "METHOD_NOT_ALLOWED", "SCHEMA_DRIFT",
                   "BAD_QUERY", "DATABASE_ERROR", "INTERNAL"]
# Server configuration the caller cannot fix: ``POST /query`` answers these 400, GraphQL ``INTERNAL``.
_SERVER_CONFIGURATION = (MissingDriverError, UnsupportedDriverError, ReadOnlyConnectionError, DatasourceFieldError)
MAX_ERRORS = 10
MAX_LOCATIONS = 5
INTERNAL_MESSAGE = "Internal error."
# How graphql-core and SLayer's scalars begin the error for a value they cannot write: the type name, never the value.
_UNWRITTEN = re.compile(r"(?:Enum ')?([_A-Za-z]\w*)'? cannot represent ", re.ASCII)


class RequestFailure(Exception):
    """A failed GraphQL request; usage reporting counts it under the token of its class."""


class InvalidQueryFailure(RequestFailure):
    """A refused body or document."""


class InternalFailure(RequestFailure):
    """No schema, an ``INTERNAL`` field or leaf error, or a failure at the query root."""


class BadQueryFailure(RequestFailure):
    """A dataset root field the engine refused."""


class SchemaDriftFailure(RequestFailure):
    """A dataset root field whose datasets drifted from the database."""


class DatabaseErrorFailure(RequestFailure):
    """A dataset root field the database failed."""


_FAILURES: dict[str, type[RequestFailure]] = {
    "INVALID_QUERY": InvalidQueryFailure,
    "PERSISTED_QUERY_NOT_SUPPORTED": InvalidQueryFailure,
    "BAD_QUERY": BadQueryFailure,
    "SCHEMA_DRIFT": SchemaDriftFailure,
    "DATABASE_ERROR": DatabaseErrorFailure,
}


def request_failure(code: str) -> RequestFailure:
    """The failure a request with an error of ``code`` counts as; any other code is internal."""
    return _FAILURES.get(code, InternalFailure)()


def _named(exc: BaseException, *, at: str, text: str) -> str:
    """``text`` led by the field's GraphQL path and the error's class, which ``text`` may already name."""
    name = type(exc).__name__
    return f"{at}: {text}" if text.startswith(f"{name}:") else f"{at}: {name}: {text}"


def field_error(exc: Exception, *, at: str, terms: Callable[[str], str]) -> GraphQLError:
    """The error the dataset root field at the response path ``at`` answers with; ``terms`` writes the query's names
    in a refusal's text as the GraphQL paths they stand for."""
    if isinstance(exc, SchemaDriftError):
        return GraphQLError(_named(exc, at=at, text=terms(exc.summary)), original_error=exc,
                            extensions={"code": "SCHEMA_DRIFT", "datasets": exc.datasets})
    if isinstance(exc, DATABASE_FAILURES):
        kind = database_failure_kind(exc)
        logger.error("GraphQL root field %s failed on the database (%s): %s", at, kind, exc)
        return GraphQLError(f"{at}: the database failed ({kind}).", original_error=exc,
                            extensions={"code": "DATABASE_ERROR", "kind": kind})
    if isinstance(exc, _SERVER_CONFIGURATION) or not isinstance(exc, ValueError):
        logger.error("GraphQL root field %s failed", at, exc_info=exc)
        return GraphQLError(INTERNAL_MESSAGE, original_error=exc, extensions={"code": "INTERNAL"})
    return GraphQLError(_named(exc, at=at, text=terms(str(exc))), original_error=exc, extensions={"code": "BAD_QUERY"})


def invalid(message: str) -> dict[str, Any]:
    """A formatted ``INVALID_QUERY`` error."""
    return {"message": message, "extensions": {"code": "INVALID_QUERY"}}


def internal(message: str = INTERNAL_MESSAGE) -> dict[str, Any]:
    """A formatted ``INTERNAL`` error."""
    return {"message": message, "extensions": {"code": "INTERNAL"}}


def formatted(error: GraphQLError, *, default: ErrorCode) -> dict[str, Any]:
    """``error`` as the response lists it, with a code and at most ``MAX_LOCATIONS`` locations."""
    out: dict[str, Any] = {**error.formatted}
    if "locations" in out:
        out["locations"] = out["locations"][:MAX_LOCATIONS]
    out["extensions"] = {"code": default, **(error.extensions or {})}
    return out


def execution_error(error: GraphQLError) -> dict[str, Any]:
    """A run error as the response lists it; one without a code is ``INTERNAL``, its text only in the server log."""
    if error.extensions and "code" in error.extensions:
        return formatted(error, default="INTERNAL")
    out = internal()
    out.update({key: value for key, value in error.formatted.items() if key in ("locations", "path")})
    return out


def _field_key(error: GraphQLError) -> tuple[str, ...]:
    """``error``'s path without list indexes, its last key the schema field's name rather than an alias."""
    key = tuple(str(p) for p in error.path or () if isinstance(p, str))
    node = error.nodes[0] if error.nodes else None
    return (*key[:-1], node.name.value) if key and isinstance(node, FieldNode) else key


def log_once_per_field(errors: list[GraphQLError]) -> None:
    """Log each run error without a code once per schema field of its root field (list indexes do not count); for a
    value its type cannot represent, only the type's name."""
    seen: set[tuple[str, ...]] = set()
    for error in errors:
        if error.extensions and "code" in error.extensions:
            continue
        key = _field_key(error)
        if key and key in seen:
            continue
        seen.add(key)
        unwritten = _UNWRITTEN.match(error.message)
        if unwritten is not None:
            logger.error("GraphQL field %s: a value its type %s cannot represent", error.path, unwritten.group(1))
        elif " cannot represent " in error.message:
            logger.error("GraphQL field %s: a value its type cannot represent", error.path)
        else:
            logger.error("GraphQL field %s failed: %s", error.path, error.message)
