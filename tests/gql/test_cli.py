"""``slayer serve --graphiql``: the app the command builds serves the GraphiQL page only with the flag."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api import server
from tests._usage_reporting_helpers import cli


def _served_app(*, args: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    """The app ``slayer serve`` builds from ``args``, stopped before the server starts."""
    built: list[Any] = []
    real_create_app = server.create_app

    def recording_create_app(**kwargs: Any) -> object:
        built.append(real_create_app(**kwargs))
        raise SystemExit(0)

    monkeypatch.setattr("slayer.api.server.create_app", recording_create_app)
    cli(["serve", *args, "--storage", str(tmp_path / "store")])
    [app] = built
    return app


def test_flag_given_serves_the_page(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = _served_app(args=["--graphiql"], tmp_path=tmp_path, monkeypatch=monkeypatch)
    with TestClient(app) as client:
        response = client.get("/graphql", headers={"Accept": "text/html"})
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "graphiql" in response.text.lower()
    assert re.findall(r'createFetcher\(\{ url: "([^"]*)" \}\)', response.text) == ["graphql"]


def test_flag_not_given_answers_405(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = _served_app(args=[], tmp_path=tmp_path, monkeypatch=monkeypatch)
    with TestClient(app) as client:
        response = client.get("/graphql", headers={"Accept": "text/html"})
    assert response.status_code == 405
    assert response.headers["allow"] == "POST"
    assert response.json()["errors"][0]["extensions"]["code"] == "METHOD_NOT_ALLOWED"
    assert "graphiql" not in response.text.lower()
