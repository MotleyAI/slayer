"""PEM CA certificates as files a driver reads: private to this user, shared by content, removed with the last engine
holding one."""

from __future__ import annotations

import hashlib
import os
import tempfile
import threading
import weakref
from collections.abc import Callable

import sqlalchemy as sa

_lock = threading.Lock()
# PEM digest → (path, number of holds).
_files: dict[str, tuple[str, int]] = {}
_finalizers: weakref.WeakKeyDictionary[sa.Engine, list[weakref.finalize]] = weakref.WeakKeyDictionary()


def _key(pem: str) -> str:
    return hashlib.sha256(pem.encode("utf-8")).hexdigest()


def _acquire(pem: str) -> str:
    """The file holding ``pem``, created (atomically, mode 0600) on its first hold."""
    key = _key(pem)
    with _lock:
        held = _files.get(key)
        if held is not None:
            _files[key] = (held[0], held[1] + 1)
            return held[0]
        fd, path = tempfile.mkstemp(prefix="slayer-ca-", suffix=".pem")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as file:
                file.write(pem)
        except BaseException:
            os.unlink(path)
            raise
        _files[key] = (path, 1)
        return path


def _release(key: str) -> None:
    with _lock:
        path, holds = _files[key]
        if holds > 1:
            _files[key] = (path, holds - 1)
            return
        del _files[key]
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def built_with_ca(pem: str | None, build: Callable[[str | None], sa.Engine]) -> sa.Engine:
    """``build(path)``'s engine, ``path`` a file holding ``pem`` for as long as the engine lives (``None``: no CA)."""
    if pem is None:
        return build(None)
    path = _acquire(pem)
    try:
        engine = build(path)
    except BaseException:
        _release(_key(pem))
        raise
    _finalizers.setdefault(engine, []).append(weakref.finalize(engine, _release, _key(pem)))
    return engine


def release(engine: sa.Engine) -> None:
    """End ``engine``'s holds now: it failed its build or lost a race, so nothing connects through it."""
    for finalizer in _finalizers.pop(engine, []):
        finalizer()
