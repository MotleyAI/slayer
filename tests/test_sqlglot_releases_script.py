"""The latest-deps discovery script: which ``sqlglot[c]`` release runs on which Python (spec:
compatibility/sqlglot-releases › CI proves the range)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from scripts import sqlglot_releases as releases

ROOT = Path(__file__).resolve().parents[1]
PYTHONS = ["3.11", "3.14"]
LINUX = "manylinux2014_x86_64.manylinux_2_17_x86_64.manylinux_2_28_x86_64"


def _file(name: str, *, yanked: bool = False) -> dict[str, Any]:
    return {"filename": name, "packagetype": "sdist" if name.endswith(".tar.gz") else "bdist_wheel", "yanked": yanked}


def _pure(version: str, *, yanked: bool = False) -> list[dict[str, Any]]:
    return [_file(f"sqlglot-{version}-py3-none-any.whl", yanked=yanked), _file(f"sqlglot-{version}.tar.gz", yanked=yanked)]


def _compiled(version: str, *tags: str, platform: str = LINUX, yanked: tuple[str, ...] = ()) -> list[dict[str, Any]]:
    return [_file(f"sqlglotc-{version}-{t}-{t}-{platform}.whl", yanked=t in yanked) for t in tags]


#: Name → PyPI's JSON: one release per filtering rule.
INDEX: dict[str, dict[str, Any]] = {
    "sqlglot": {"releases": {
        "30.19.0": _pure("30.19.0"),
        "30.20.0": _pure("30.20.0"),
        "30.21.0": _pure("30.21.0", yanked=True),
        "30.22.0rc1": _pure("30.22.0rc1"),
        "30.23.0": _pure("30.23.0"),
        "30.24.0": _pure("30.24.0"),
        "30.25.0": [_file("sqlglot-30.25.0.tar.gz")],
        "30.26.0": _pure("30.26.0"),
        "30.100.0": _pure("30.100.0"),
    }},
    "sqlglotc": {"releases": {
        "30.19.0": _compiled("30.19.0", "cp311", "cp314"),
        "30.20.0": _compiled("30.20.0", "cp311", "cp314"),
        "30.21.0": _compiled("30.21.0", "cp311", "cp314"),
        "30.22.0rc1": _compiled("30.22.0rc1", "cp311", "cp314"),
        "30.23.0": _compiled("30.23.0", "cp311"),
        "30.24.0": _compiled("30.24.0", "cp311", "cp314", yanked=("cp314",)),
        "30.25.0": _compiled("30.25.0", "cp311", "cp314"),
        "30.26.0": [*_compiled("30.26.0", "cp311"), *_compiled("30.26.0", "cp314", platform="macosx_11_0_arm64")],
        "30.100.0": _compiled("30.100.0", "cp311", "cp314"),
    }},
}


def _fetch(name: str) -> dict[str, Any]:
    return INDEX[name]


def _unfetchable(name: str) -> dict[str, Any]:
    raise AssertionError(f"PyPI was read for {name}")


def _legs(request: str, *, fetch: Any = _fetch) -> list[tuple[str, str]]:
    found = releases.legs(request=request, floor="30.20", pythons=PYTHONS, fetch=fetch)
    return [(leg["sqlglot"], leg["python"]) for leg in found]


def test_the_floor_is_read_from_pyproject() -> None:
    assert releases.declared_floor((ROOT / "pyproject.toml").read_text()) == "30.20"


def test_a_raised_floor_is_read() -> None:
    text = (ROOT / "pyproject.toml").read_text().replace('version = ">=30.20"', 'version = ">=31.2"')
    assert releases.declared_floor(text) == "31.2"


def test_no_request_runs_the_floor_on_every_python_without_reading_pypi() -> None:
    assert _legs("", fetch=_unfetchable) == [("30.20", "3.11"), ("30.20", "3.14")]


def test_a_named_release_runs_on_every_python_without_reading_pypi() -> None:
    assert _legs("30.25.0", fetch=_unfetchable) == [("30.25.0", "3.11"), ("30.25.0", "3.14")]


def test_a_release_below_the_floor_is_refused() -> None:
    with pytest.raises(ValueError, match="30.20"):
        _legs("30.19.0", fetch=_unfetchable)


def test_all_runs_each_final_unyanked_release_from_the_floor_with_wheels_for_the_python() -> None:
    assert _legs("all") == [
        ("30.20.0", "3.11"), ("30.20.0", "3.14"),
        ("30.23.0", "3.11"),
        ("30.24.0", "3.11"),
        ("30.26.0", "3.11"),
        ("30.100.0", "3.11"), ("30.100.0", "3.14"),
    ]


def test_main_writes_the_legs_as_one_output_line(capsys: pytest.CaptureFixture[str]) -> None:
    assert releases.main(["--request", "", "--python", "3.11", "--python", "3.14"]) == 0
    [line] = capsys.readouterr().out.splitlines()
    name, _, value = line.partition("=")
    assert name == "legs"
    assert json.loads(value) == [{"sqlglot": "30.20", "python": "3.11"}, {"sqlglot": "30.20", "python": "3.14"}]
