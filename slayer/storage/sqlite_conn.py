"""The one sqlite door: every raw ``sqlite3`` connection opens here.

``transaction`` commits on success / rolls back on error, then closes;
``open_connection`` only closes (for callers that drive ``BEGIN`` themselves).
The sqlite3 context manager commits or rolls back but never closes, so a bare
``with sqlite3.connect(...)`` leaks the connection until GC — silent before
CPython 3.13, a ``ResourceWarning`` after. ``read_only=True`` opens the file
with SQLite's ``mode=ro``, which never creates or writes it.
"""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from os import PathLike
from typing import Any, Union
from urllib.parse import quote

DbPath = Union[str, PathLike[str]]


def _connect(db_path: DbPath, *, read_only: bool, **kwargs: Any) -> sqlite3.Connection:
    if not read_only:
        return sqlite3.connect(db_path, **kwargs)  # NOSONAR(S8706) — a plain file path, never parsed as a URI
    return sqlite3.connect(f"file:{quote(os.path.abspath(db_path))}?mode=ro", uri=True, **kwargs)  # NOSONAR(S8706) — quote() escapes ? and #, so the path cannot add URI parameters


@contextmanager
def transaction(db_path: DbPath, *, read_only: bool = False, **kwargs: Any) -> Generator[sqlite3.Connection]:
    """Yield a connection; commit on success, roll back on error, always close."""
    conn = _connect(db_path, read_only=read_only, **kwargs)
    try:
        with conn:
            yield conn
    finally:
        conn.close()


@contextmanager
def open_connection(db_path: DbPath, *, read_only: bool = False, **kwargs: Any) -> Generator[sqlite3.Connection]:
    """Yield a connection and always close it; never commits (the caller decides)."""
    conn = _connect(db_path, read_only=read_only, **kwargs)
    try:
        yield conn
    finally:
        conn.close()
