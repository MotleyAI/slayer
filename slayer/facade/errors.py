"""The failure a wire protocol reports for a statement it answers itself."""

from __future__ import annotations

READ_ONLY_MESSAGE = "SLayer wire facade is read-only"
SQLSTATE_READ_ONLY = "25006"
SQLSTATE_UNDEFINED_TABLE = "42P01"
SQLSTATE_FEATURE_NOT_SUPPORTED = "0A000"


class TranslationError(Exception):
    """A routed statement refused (a write, a failing catalog query); ``sqlstate`` is its Postgres error code."""

    def __init__(self, message: str, *, status: str = "INVALID_ARGUMENT",
                 sqlstate: str = SQLSTATE_FEATURE_NOT_SUPPORTED) -> None:
        super().__init__(message)
        self.status = status
        self.sqlstate = sqlstate
