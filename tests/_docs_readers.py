"""Pytest plugin: a test module that reads tracked ``docs/`` paths or ``zensical.toml`` must be in ``DOCS_READERS``.

Sees ``open``, ``os.scandir`` and ``os.listdir`` in this process; not ``stat`` calls, native opens or child processes.
Directory listings by the import system's ``sys.path`` scans are not reads.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Generator
from pathlib import Path, PurePosixPath
from typing import Any

import pytest

from scripts import expensive_ci_gate as gate

WATCHED_EVENTS = frozenset({"open", "os.scandir", "os.listdir"})
IMPORT_SCANNERS = frozenset(
    {"_frozen_importlib_external", "importlib._bootstrap_external", "importlib.metadata", "importlib_metadata"}
)
SHOWN_PATHS = 5


def tracked_docs_paths(root: Path) -> frozenset[str]:
    """Absolute paths of the tracked files under docs/ and zensical.toml, plus their directories under docs/."""
    done = subprocess.run(
        ["git", "ls-files", "-z", "--", gate.DOCS, gate.DOCS_CONFIG],
        cwd=root, check=False, capture_output=True, text=True,
    )
    if done.returncode != 0:
        return frozenset()
    relative: set[PurePosixPath] = set()
    for name in filter(None, done.stdout.split("\0")):
        path = PurePosixPath(name)
        relative.add(path)
        relative.update(parent for parent in path.parents if parent != PurePosixPath("."))
    bases = {str(root), os.path.realpath(root)}
    return frozenset(os.path.join(base, *path.parts) for base in bases for path in relative)


class DocsReadersGuard:
    """Attributes docs reads to test modules and fails the tests of unlisted ones."""

    def __init__(self, *, root: Path, watched: frozenset[str]) -> None:
        self.root = root
        self.watched = watched
        self.frames: list[set[str]] = []
        self.module_reads: dict[str, set[str]] = {}
        self.fixture_reads: dict[Any, set[str]] = {}
        self.item_reads: dict[str, set[str]] = {}

    def saw(self, path: Any) -> None:
        if not self.frames or isinstance(path, int):
            return
        try:
            name = os.path.abspath(os.fsdecode("." if path is None else path))
        except (TypeError, ValueError):
            return
        if name in self.watched:
            for frame in self.frames:
                frame.add(name)

    def rel(self, path: Path) -> str:
        try:
            return path.relative_to(self.root).as_posix()
        except ValueError:
            return path.as_posix()

    def _within_frame(self, reads: set[str]) -> Generator[None, Any, Any]:
        self.frames.append(reads)
        try:
            return (yield)
        finally:
            self.frames.pop()

    @pytest.hookimpl(wrapper=True)
    def pytest_make_collect_report(self, collector: pytest.Collector) -> Generator[None, Any, Any]:
        if not isinstance(collector, pytest.Module):
            return (yield)
        reads = self.module_reads.setdefault(self.rel(collector.path), set())
        return (yield from self._within_frame(reads))

    @pytest.hookimpl(wrapper=True)
    def pytest_fixture_setup(self, fixturedef: Any) -> Generator[None, Any, Any]:
        reads = self.fixture_reads.setdefault(fixturedef, set())
        return (yield from self._within_frame(reads))

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_protocol(self, item: pytest.Item) -> Generator[None, Any, Any]:
        reads = self.item_reads.setdefault(item.nodeid, set())
        try:
            return (yield from self._within_frame(reads))
        finally:
            self.item_reads.pop(item.nodeid, None)

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_call(self, item: pytest.Item) -> Generator[None, Any, Any]:
        result = yield
        module = self.rel(item.path)
        if module not in gate.DOCS_READERS:
            reads = self.reads_of(item, module=module)
            if reads:
                shown = ", ".join(self.rel(Path(path)) for path in sorted(reads)[:SHOWN_PATHS])
                pytest.fail(
                    f"{module} reads {shown} (tracked docs) but is not in DOCS_READERS "
                    "in scripts/expensive_ci_gate.py: add it there.",
                    pytrace=False,
                )
        return result

    def reads_of(self, item: pytest.Item, *, module: str) -> set[str]:
        reads = set(self.module_reads.get(module, ())) | self.item_reads.get(item.nodeid, set())
        info = getattr(item, "_fixtureinfo", None)
        for fixturedefs in getattr(info, "name2fixturedefs", {}).values():
            for fixturedef in fixturedefs:
                reads |= self.fixture_reads.get(fixturedef, set())
        return reads


_GUARDS: list[DocsReadersGuard] = []
_AUDITING: list[bool] = []


def _audit(event: str, args: tuple[Any, ...]) -> None:
    if event not in WATCHED_EVENTS or not _GUARDS:
        return
    if event != "open" and sys._getframe(1).f_globals.get("__name__") in IMPORT_SCANNERS:
        return
    _GUARDS[-1].saw(args[0] if args else None)


def pytest_configure(config: pytest.Config) -> None:
    root = config.rootpath
    guard = DocsReadersGuard(root=root, watched=tracked_docs_paths(root))
    config.pluginmanager.register(guard, "docs-readers-guard")
    _GUARDS.append(guard)
    if not _AUDITING:
        sys.addaudithook(_audit)
        _AUDITING.append(True)


def pytest_unconfigure(config: pytest.Config) -> None:
    guard = config.pluginmanager.get_plugin("docs-readers-guard")
    if guard in _GUARDS:
        _GUARDS.remove(guard)
