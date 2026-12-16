"""The default SQL client's typed failures."""

from enum import Enum
from typing import Literal

from sqlalchemy.exc import SQLAlchemyError


class SqlClientError(Exception):
    """Base of the typed client failures."""


class ConnectFailure(Enum):
    """How a connection attempt failed."""

    FAILED_TO_CONNECT = "failed_to_connect"
    NO_ANSWER = "no_answer"


class DatabaseUnavailable(SqlClientError):
    """The database could not be reached; ``reason`` and ``connect_limit`` are set where connecting is bounded."""

    def __init__(
        self, message: str, *, reason: ConnectFailure | None = None, connect_limit: float | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.connect_limit = connect_limit


class AuthenticationRefused(SqlClientError):
    """The database rejected the client's credentials."""


class ObjectNotFound(SqlClientError):
    """A metadata read named a schema or table that does not exist."""


class SessionStatementRefused(SqlClientError):
    """``execute`` was given a statement that changes session state or controls transactions."""


class WriteStatementRefused(SqlClientError):
    """``execute`` or ``explain`` was given a statement it cannot classify as a read."""


class StatementTimedOut(SqlClientError):
    """The client cancelled a statement at its timeout; it is not retried."""


DatabaseFailureKind = Literal["unavailable", "authentication", "refused", "not_found", "timeout", "query_failed"]
DATABASE_FAILURES: tuple[type[Exception], ...] = (SqlClientError, SQLAlchemyError)


def database_failure_kind(exc: BaseException) -> DatabaseFailureKind:
    """The class of a database failure, never its message."""
    if isinstance(exc, DatabaseUnavailable):
        return "unavailable"
    if isinstance(exc, AuthenticationRefused):
        return "authentication"
    if isinstance(exc, (SessionStatementRefused, WriteStatementRefused)):
        return "refused"
    if isinstance(exc, ObjectNotFound):
        return "not_found"
    if isinstance(exc, StatementTimedOut):
        return "timeout"
    return "query_failed"
