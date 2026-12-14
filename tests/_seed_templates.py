"""Copy-on-use templates: a seeded directory built once per process per content key, copied for each use."""

from __future__ import annotations

import atexit
import inspect
import json
import shutil
import tempfile
from collections.abc import Awaitable, Callable, Generator, Hashable, Mapping
from contextlib import contextmanager
from typing import Any, Optional

from tests._checked_setup import checked_setup

_TEMPLATES: dict[Hashable, str] = {}
_ROOT: list[str] = []


def _root() -> str:
    if not _ROOT:
        _ROOT.append(tempfile.mkdtemp(prefix="slayer_templates_"))
        atexit.register(shutil.rmtree, _ROOT[0], ignore_errors=True)
    return _ROOT[0]


def seed_key(seed: Callable[..., Any]) -> Optional[tuple[str, ...]]:
    """A module-level function's identity and defaults; None for a closure, partial, lambda or local seed."""
    if not inspect.isfunction(seed) or seed.__closure__ or "<" in seed.__qualname__:
        return None
    return seed.__module__, seed.__qualname__, repr(seed.__defaults__), repr(seed.__kwdefaults__)


def fields_key(fields: Optional[Mapping[str, Any]]) -> str:
    return json.dumps(dict(fields or {}), sort_keys=True, default=str)


async def template(key: Hashable, build: Callable[[str], Awaitable[None]]) -> str:
    """The template directory for ``key``, built by ``build(dir)`` under the laws on first use; a failed build
    is not kept."""
    if key not in _TEMPLATES:
        target = tempfile.mkdtemp(dir=_root())
        try:
            with checked_setup():
                await build(target)
        except BaseException:
            shutil.rmtree(target, ignore_errors=True)
            raise
        _TEMPLATES[key] = target
    return _TEMPLATES[key]


@contextmanager
def private_copy(source: str) -> Generator[str]:
    """A temporary directory holding a copy of ``source`` (sidecars included)."""
    with tempfile.TemporaryDirectory() as tmp:
        shutil.copytree(source, tmp, dirs_exist_ok=True)
        yield tmp
