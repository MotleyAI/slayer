"""The MariaDB live module collects every MySQL-suite test on each MariaDB version, its exceptions named."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("testcontainers.mysql")

from tests.integration.test_integration_mariadb import EXCEPTIONS, FLAVOURS  # noqa: E402  # ALLOW(import-not-top): gated by pytest.importorskip above

ROOT = Path(__file__).resolve().parents[1]
MYSQL = "tests/integration/test_integration_mysql.py"
MARIADB = "tests/integration/test_integration_mariadb.py"


def _collected(module: str) -> list[str]:
    out = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:randomly", "-p", "no:xdist",
         "-m", "integration or not integration", module],
        cwd=ROOT, capture_output=True, text=True, check=True,
    ).stdout
    return [line.split("::", 1)[1] for line in out.splitlines() if line.startswith(module + "::")]


def _without(test_id: str, flavour_id: str) -> str:
    """``test_id`` with the flavour's parameter id removed."""
    f = flavour_id
    return test_id.replace(f"[{f}]", "").replace(f"[{f}-", "[").replace(f"-{f}]", "]").replace(f"-{f}-", "-")


def _excepted(test_id: str) -> bool:
    return any(part.split("[")[0] in EXCEPTIONS for part in test_id.split("::"))


def test_every_mysql_test_runs_on_each_mariadb_version() -> None:
    mysql = {t for t in _collected(MYSQL) if not _excepted(t)}
    mariadb = _collected(MARIADB)
    for flavour_id in FLAVOURS:
        on_flavour = {_without(t, flavour_id) for t in mariadb if flavour_id in t}
        assert on_flavour == mysql, (flavour_id, sorted(mysql - on_flavour), sorted(on_flavour - mysql))
    assert not [t for t in mariadb if not any(f in t for f in FLAVOURS)]


def test_every_exception_names_a_mysql_test() -> None:
    names = {part.split("[")[0] for t in _collected(MYSQL) for part in t.split("::")}
    assert set(EXCEPTIONS) <= names
