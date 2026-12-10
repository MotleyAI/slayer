"""The client's own statement timeout: one timer per call, cancelling the statement at the server."""

import contextlib
import logging
import threading
import time
from typing import Any

from slayer.sql.dialects.base import SqlDialect

logger = logging.getLogger(__name__)


class StatementDeadline:
    """A timer over the statements of one call on one DBAPI connection. At ``timeout_seconds`` it cancels the
    running statement; a statement still running ``limit`` seconds later loses its connection."""

    def __init__(self, dbapi_connection: Any, *, dialect: SqlDialect, timeout_seconds: float, limit: float) -> None:
        self._dbapi_connection = dbapi_connection
        self._dialect = dialect
        self._timeout_seconds = timeout_seconds
        self._limit = limit
        self._lock = threading.Lock()
        self._ended = threading.Event()
        self._fired_at = 0.0
        self._timer = threading.Thread(target=self._run, name="slayer-statement-deadline", daemon=True)
        # Its own thread: a cancel that hangs must not keep the timer from ending the connection.
        self._canceller = threading.Thread(target=self._cancel, name="slayer-statement-cancel", daemon=True)
        #: The timeout elapsed and a cancel was sent.
        self.fired = False
        #: The cancel failed, hung or went unacknowledged: the connection serves no further statement.
        self.unclear = False

    def start(self) -> None:
        self._timer.start()

    def end(self) -> bool:
        """Disarm once the call's statements are over, and wait for a cancel under way; whether it fired."""
        with self._lock:
            self._ended.set()
        if self._timer.is_alive():
            self._timer.join()
        if self.fired:
            self._canceller.join(self._remaining())
            self.unclear = self.unclear or self._canceller.is_alive()
        return self.fired

    def _remaining(self) -> float:
        return max(0.0, self._fired_at + self._limit - time.monotonic())

    def _run(self) -> None:
        if self._ended.wait(self._timeout_seconds):
            return
        with self._lock:
            if self._ended.is_set():
                return
            self.fired = True
            self._fired_at = time.monotonic()
            self._canceller.start()
        if self._ended.wait(self._remaining()):
            return
        self.unclear = True
        with contextlib.suppress(Exception):
            self._dialect.abort_connection(self._dbapi_connection)

    def _cancel(self) -> None:
        try:
            self._dialect.cancel_statement(self._dbapi_connection, limit=self._limit)
        except Exception:  # noqa: BLE001 — a failed cancel is an unacknowledged one
            logger.debug("Cancelling an over-time statement failed.", exc_info=True)
            self.unclear = True
