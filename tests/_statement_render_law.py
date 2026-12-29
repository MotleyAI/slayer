"""Harness law (python.sql.arc42.md §3.1): no statement is rendered to SQL text while it is being composed.

Every AST statement builder's dynamic extent is marked; sqlglot's single render
entry (``Dialect.generate``, behind every ``Expression.sql()``) fails while a
mark is set and the rendered tree contains a query node. The finishing step
clears the mark: it is the one place a statement is rendered.

Each law's guards are patched in once and enforce only while the law is armed (by a test or ``checked_setup()``).
"""

from __future__ import annotations

import contextvars
import functools
import importlib
import inspect
import sys
from types import ModuleType
from typing import Any, Callable, Optional

import pytest
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.expressions.core import Expression

#: ``(module, qualified name)`` of every guarded AST statement builder.
BUILDERS: tuple[tuple[str, str], ...] = (
    ("slayer.sql.generator", "SQLGenerator._generate_from_planned_impl"),
    ("slayer.sql.generator", "_build_planned_stages_ast"),
    ("slayer.sql.stage_wrapper", "build_flat_rename_wrapper"),
    ("slayer.engine.query_engine", "SlayerQueryEngine._expand_query_backed_dataset"),
)

#: The single finishing step (render → fit → validate), exempt inside any builder.
FINISHERS: tuple[tuple[str, str], ...] = (
    ("slayer.sql.generator", "_finish_statement"),
)

#: Value-layer renders of user fragments (which may hold subqueries); DEV-1972 makes them AST and removes this.
VALUE_LAYER_EXEMPT: tuple[tuple[str, str], ...] = (
    ("slayer.sql.field_expansion", "expand_derived_refs_sync"),
)

GUARD_MARK = "__statement_render_law__"

_ACTIVE: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "statement_builder", default=None,
)


class StatementRenderedDuringComposition(AssertionError):
    """A statement-level node was rendered to SQL text inside an AST builder."""


class LawGuards:
    """One law's guards: each target wrapped once, by-name copies kept guarded, enforcing only while armed."""

    def __init__(self) -> None:
        self.armed = False
        self._originals: dict[int, tuple[Callable, Callable]] = {}  # id(guard) -> (guard, original)
        self._copyable: dict[int, tuple[Callable, Callable]] = {}  # id(original) -> (original, guard)
        self._attrs: set[str] = set()
        self._copies: dict[str, tuple[ModuleType, set[str]]] = {}
        self._seen: dict[str, ModuleType] = {}

    def _guard_of(self, fn: Any) -> Optional[Callable]:
        while fn is not None:
            entry = self._originals.get(id(fn))
            if entry is not None and entry[0] is fn:
                return fn
            fn = getattr(fn, "__wrapped__", None)
        return None

    def guard(self, mp: pytest.MonkeyPatch, *, owner: Any, attr: str, wrap: Callable[[Callable], Callable]) -> None:
        """Guard ``owner.attr`` with ``wrap`` unless it already holds this law's guard."""
        current = inspect.getattr_static(owner, attr)
        guard = self._guard_of(current)
        if guard is None:
            guard = wrap(current)
            self._originals[id(guard)] = (guard, current)
            mp.setattr(owner, attr, guard)
        if inspect.ismodule(owner):
            original = self._originals[id(guard)][1]
            self._copyable[id(original)] = (original, guard)
            self._attrs.add(attr)

    def _patch_copies(self, mp: pytest.MonkeyPatch, *, name: str, module: ModuleType, attrs: set[str]) -> None:
        values = vars(module)
        for attr in attrs:
            value = values.get(attr)
            entry = self._copyable.get(id(value))
            held = self._originals.get(id(value))
            if entry is not None and entry[0] is value:
                mp.setattr(module, attr, entry[1])
            elif held is None or held[0] is not value:
                continue
            self._copies.setdefault(name, (module, set()))[1].add(attr)  # a site already holding a guard too

    def guard_copies(self, mp: pytest.MonkeyPatch) -> None:
        """Re-guard known copy sites, then scan the ``slayer.`` modules new or replaced since the last call."""
        for name, (module, attrs) in list(self._copies.items()):
            if sys.modules.get(name) is module:
                self._patch_copies(mp, name=name, module=module, attrs=attrs)
            else:
                del self._copies[name]
        # copy(): a GC finalizer can import mid-scan; what it adds is scanned next time.
        modules = sys.modules.copy()
        seen, self._seen = self._seen, modules
        for name, module in modules.items():
            if seen.get(name) is not module and name.startswith("slayer."):
                self._patch_copies(mp, name=name, module=module, attrs=self._attrs)


def resolve(module_name: str, qualname: str) -> Optional[tuple[Any, str, Callable]]:
    """``(owner, attribute, raw function)`` for a builder, or ``None`` when absent."""
    owner: Any = importlib.import_module(module_name)
    *path, attr = qualname.split(".")
    for part in path:
        owner = getattr(owner, part, None)
        if owner is None:
            return None
    try:
        fn = inspect.getattr_static(owner, attr)
    except AttributeError:
        return None
    return (owner, attr, fn) if callable(fn) else None


_GUARDS = LawGuards()


def armed() -> bool:
    return _GUARDS.armed


def arm() -> None:
    _GUARDS.armed = True


def disarm() -> None:
    _GUARDS.armed = False


def guard_builder(fn: Callable, name: Optional[str]) -> Callable:
    """``fn`` with its dynamic extent marked as composition by ``name`` (``None``: unmarked)."""
    if inspect.iscoroutinefunction(fn):
        @functools.wraps(fn)
        async def async_guarded(*args, **kwargs):
            if not _GUARDS.armed:
                return await fn(*args, **kwargs)
            token = _ACTIVE.set(name)
            try:
                return await fn(*args, **kwargs)
            finally:
                _ACTIVE.reset(token)
        setattr(async_guarded, GUARD_MARK, name or "finisher")
        return async_guarded

    @functools.wraps(fn)
    def guarded(*args, **kwargs):
        if not _GUARDS.armed:
            return fn(*args, **kwargs)
        token = _ACTIVE.set(name)
        try:
            return fn(*args, **kwargs)
        finally:
            _ACTIVE.reset(token)
    setattr(guarded, GUARD_MARK, name or "finisher")
    return guarded


def _guarded_generate(original: Callable) -> Callable:
    @functools.wraps(original)
    def generate(self, expression, copy=True, **opts):
        builder = _ACTIVE.get() if _GUARDS.armed else None
        if (
            builder is not None
            and isinstance(expression, Expression)
            and expression.find(exp.Query) is not None
        ):
            raise StatementRenderedDuringComposition(
                f"{builder} rendered a {type(expression).__name__} containing a "
                f"query to SQL text mid-composition; compose it as AST and "
                f"render once when the statement is finished",
            )
        return original(self, expression, copy=copy, **opts)
    setattr(generate, GUARD_MARK, "Dialect.generate")
    return generate


def install(mp: pytest.MonkeyPatch) -> list[str]:
    """Guard every present builder and finisher (and their by-name imports) plus sqlglot's render entry.

    Idempotent: what is already guarded stays as it is. Returns the targets that could not be resolved;
    ``test_every_target_exists`` turns a missing one into a failure."""
    missing: list[str] = []
    targets = [(t, t[1]) for t in BUILDERS] + [(t, None) for t in (*FINISHERS, *VALUE_LAYER_EXEMPT)]
    for (module_name, qualname), mark in targets:
        target = resolve(module_name, qualname)
        if target is None:
            missing.append(f"{module_name}.{qualname}")
            continue
        owner, attr, _ = target
        _GUARDS.guard(mp, owner=owner, attr=attr, wrap=functools.partial(guard_builder, name=mark))
    _GUARDS.guard_copies(mp)
    _GUARDS.guard(mp, owner=Dialect, attr="generate", wrap=_guarded_generate)
    return missing


__all__ = [
    "BUILDERS",
    "FINISHERS",
    "GUARD_MARK",
    "LawGuards",
    "StatementRenderedDuringComposition",
    "VALUE_LAYER_EXEMPT",
    "arm",
    "armed",
    "disarm",
    "guard_builder",
    "install",
    "resolve",
]
