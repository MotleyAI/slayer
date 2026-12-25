"""``slayer serve`` binds this machine only by default and warns when it listens further (it has no sign-in)."""

from __future__ import annotations

import sys
import types
from pathlib import Path
from typing import Any

import pytest

from tests._cli_inprocess import run_cli_in_process
from tests._fake_uvicorn import fake_uvicorn


@pytest.fixture
def bound(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    hosts: list[str] = []
    api = types.ModuleType("slayer.api.server")
    api.create_app = lambda **kwargs: object()  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "slayer.api.server", api)
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn(lambda app, host, port: hosts.append(host)))
    return hosts


def _serve(tmp_path: Path, *args: str) -> Any:
    return run_cli_in_process(["serve", "--storage", str(tmp_path / "store"), *args], uncaught_exit=True)


def test_the_default_bind_is_loopback(tmp_path: Path, bound: list[str]) -> None:
    result = _serve(tmp_path)
    assert result.returncode == 0, result.stderr
    assert bound == ["127.0.0.1"]
    assert "no sign-in" not in result.stderr


def test_a_wider_bind_warns(tmp_path: Path, bound: list[str]) -> None:
    result = _serve(tmp_path, "--host", "0.0.0.0")  # NOSONAR(S1313) — bind address under test
    assert result.returncode == 0, result.stderr
    assert bound == ["0.0.0.0"]  # NOSONAR(S1313)
    assert "warning: slayer serve is listening on 0.0.0.0:5143 with no sign-in" in result.stderr
