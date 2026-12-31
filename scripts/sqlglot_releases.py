"""latest-deps' sqlglot legs: which ``sqlglot[c]`` release runs on which Python.

Run from the repo root (stdlib only): ``python3 -m scripts.sqlglot_releases --request <r> --python <v> ...`` prints
``legs=<json>`` for ``$GITHUB_OUTPUT``. ``<r>`` is empty (the ``pyproject.toml`` floor), a release, or ``all`` (every
final, unyanked release from the floor with ``sqlglot`` and linux x86_64 ``sqlglotc`` wheels for the Python).
"""

from __future__ import annotations

import argparse
import json
import re
import tomllib
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"
PYPI_JSON = "https://pypi.org/pypi/{name}/json"
HTTP_TIMEOUT_S = 30
FINAL = re.compile(r"\d+(\.\d+)*")

Fetch = Callable[[str], dict[str, Any]]


def pypi_json(name: str) -> dict[str, Any]:
    """PyPI's JSON for project ``name``."""
    with urllib.request.urlopen(PYPI_JSON.format(name=name), timeout=HTTP_TIMEOUT_S) as response:  # noqa: S310 - fixed https URL
        return json.load(response)


def declared_floor(pyproject_text: str) -> str:
    """The ``>=`` floor of the ``sqlglot`` dependency."""
    spec = tomllib.loads(pyproject_text)["tool"]["poetry"]["dependencies"]["sqlglot"]
    match = re.search(r">=\s*([0-9.]+)", spec if isinstance(spec, str) else spec["version"])
    if not match:
        raise ValueError(f"sqlglot declares no >= floor: {spec!r}")
    return match[1]


def _key(version: str) -> tuple[int, ...]:
    parts = [int(p) for p in version.split(".")]
    while len(parts) > 1 and parts[-1] == 0:
        parts.pop()
    return tuple(parts)


def _wheels(files: list[dict[str, Any]]) -> list[str]:
    return [f["filename"] for f in files if f.get("packagetype") == "bdist_wheel" and not f.get("yanked")]


def _runs_on(*, wheel: str, cp_tag: str) -> bool:
    """A wheel with ``cp_tag`` for linux x86_64 (manylinux or plain linux)."""
    *_, python_tags, _abi, platforms = wheel.removesuffix(".whl").split("-")
    return cp_tag in python_tags.split(".") and any(
        p.endswith("_x86_64") and (p.startswith("manylinux") or p == "linux_x86_64") for p in platforms.split(".")
    )


def _discovered(*, floor: str, pythons: Sequence[str], fetch: Fetch) -> list[dict[str, str]]:
    pure = fetch("sqlglot")["releases"]
    compiled = fetch("sqlglotc")["releases"]
    versions = sorted(
        (v for v in pure if FINAL.fullmatch(v) and _key(v) >= _key(floor) and _wheels(pure[v])), key=_key
    )
    return [
        {"sqlglot": v, "python": python}
        for v in versions for python in pythons
        if any(_runs_on(wheel=w, cp_tag=f"cp{python.replace('.', '')}") for w in _wheels(compiled.get(v, [])))
    ]


def legs(*, request: str, floor: str, pythons: Sequence[str], fetch: Fetch = pypi_json) -> list[dict[str, str]]:
    """The ``{"sqlglot", "python"}`` legs for ``request``: empty (the floor), a release, or ``all``."""
    if request == "all":
        return _discovered(floor=floor, pythons=pythons, fetch=fetch)
    release = request or floor
    if not FINAL.fullmatch(release):
        raise ValueError(f"not a final sqlglot release: {release!r}")
    if _key(release) < _key(floor):
        raise ValueError(f"sqlglot {release} is below the declared floor {floor}")
    return [{"sqlglot": release, "python": python} for python in pythons]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="The sqlglot release legs latest-deps runs.")
    parser.add_argument("--request", default="", help="empty (the floor), a release, or 'all'")
    parser.add_argument("--python", action="append", required=True, help="a Python version, repeatable")
    args = parser.parse_args(argv)
    found = legs(request=args.request.strip(), floor=declared_floor(PYPROJECT.read_text()), pythons=args.python)
    print("legs=" + json.dumps(found, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
