"""``slayer serve`` binds loopback by default and warns on a wider bind; one loopback rule for every server.

Spec: cli/commands › slayer serve binds loopback by default.
"""

from __future__ import annotations

import json
import re
import sys
import types
from pathlib import Path
from typing import Any

import pytest

from slayer.flight.auth import validate_bind_address as flight_bind_check
from slayer.pg_facade.auth import validate_bind_address as pg_bind_check
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._fake_uvicorn import fake_uvicorn

REPO = Path(__file__).resolve().parents[1]
LOOPBACK = ["127.0.0.1", "127.0.0.2", "127.5.5.5", "localhost", "LOCALHOST", "Localhost", "::1", "[::1]"]
WIDER = ["0.0.0.0", "::", "10.0.0.5", "192.168.1.1", "slayer.internal", "example.com", "[::]"]  # NOSONAR(S1313) — bind addresses under test


class Served:
    """Where the fake server was bound, and what stderr held when it started."""

    def __init__(self) -> None:
        self.host: str | None = None
        self.stderr_at_start = ""


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> Served:
    """``slayer serve`` runs against a fake app and uvicorn; no socket opens."""
    seen = Served()

    def on_run(app: Any, host: str, port: int) -> None:
        del app, port
        seen.host = host
        seen.stderr_at_start = sys.stderr.getvalue()  # pyright: ignore[reportAttributeAccessIssue] — a StringIO under run_cli_in_process

    api = types.ModuleType("slayer.api.server")
    api.create_app = lambda **kwargs: "APP"  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "slayer.api.server", api)
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn(on_run))
    return seen


def serve(tmp_path: Path, *args: str) -> CliResult:
    result = run_cli_in_process(["serve", "--storage", str(tmp_path / "store"), *args], uncaught_exit=True)
    assert result.returncode == 0, result.stderr
    return result


def lines_naming(text: str, host: str) -> list[str]:
    return [line for line in text.splitlines() if host in line]


def test_the_default_bind(tmp_path: Path, served: Served) -> None:
    result = serve(tmp_path)
    assert served.host == "127.0.0.1"
    assert lines_naming(result.stderr, "127.0.0.1") == []


@pytest.mark.parametrize("host", LOOPBACK)
def test_a_loopback_host_does_not_warn(tmp_path: Path, served: Served, host: str) -> None:
    result = serve(tmp_path, "--host", host)
    assert served.host == host
    assert lines_naming(result.stderr, host) == []
    assert result.stderr == serve(tmp_path).stderr


@pytest.mark.parametrize("host", WIDER)
def test_a_wider_host_warns_once_before_serving(tmp_path: Path, served: Served, host: str) -> None:
    baseline = serve(tmp_path).stderr.splitlines()
    result = serve(tmp_path, "--host", host)
    extra = [line for line in result.stderr.splitlines() if line not in baseline]
    assert len(extra) == 1, result.stderr
    assert host in extra[0]
    assert extra[0] in served.stderr_at_start


def test_the_help_shows_how_to_open_the_server() -> None:
    result = run_cli_in_process(["serve", "--help"])
    assert result.returncode == 0
    assert "--host 0.0.0.0" in result.stdout  # NOSONAR(S1313) — the documented example


def test_the_docker_image_binds_every_interface() -> None:
    [cmd] = re.findall(r"^CMD (\[.*\])$", (REPO / "Dockerfile").read_text(), flags=re.MULTILINE)
    argv = json.loads(cmd)
    assert argv[:2] == ["slayer", "serve"]
    assert argv[argv.index("--host") + 1] == "0.0.0.0"  # NOSONAR(S1313) — the image's bind address


@pytest.mark.parametrize("check", [flight_bind_check, pg_bind_check], ids=["flight", "pg_facade"])
@pytest.mark.parametrize("host", ["LOCALHOST", "[::1]"])
def test_the_facades_share_the_rule(check: Any, host: str) -> None:
    check(host=host, token=None)


@pytest.mark.parametrize("check", [flight_bind_check, pg_bind_check], ids=["flight", "pg_facade"])
@pytest.mark.parametrize("host", WIDER)
def test_the_facades_refuse_a_wider_bind_without_a_token(check: Any, host: str) -> None:
    with pytest.raises(ValueError):
        check(host=host, token=None)
