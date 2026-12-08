"""The ``nightly`` tier's sqlite-twins group: the SQLite half of every collected SQLite/DuckDB pair.

An item is a twin when swapping a ``sqlite`` token of its parameter id for ``duckdb`` names another collected item.
The Ossie gate suites ``compatibility/ossie-compliance`` requires on pull requests keep both halves.
"""

from __future__ import annotations

import pytest

OSSIE_PR_MODULES = (
    "tests/test_ossie_gate.py",
    "tests/test_ossie_gate_compile.py",
    "tests/test_ossie_l2_differential.py",
    "tests/test_ossie_l2_appendix.py",
    "tests/test_dev2243_corpus.py",
    "tests/test_dev2446_required_constructs.py",
    "tests/test_dev2220_compliance_page.py",
)


def duckdb_twin(nodeid: str) -> str | None:
    """``nodeid`` with its ``sqlite`` id tokens swapped for ``duckdb``; None without one."""
    head, bracket, params = nodeid.partition("[")
    if not bracket:
        return None
    tokens = params.removesuffix("]").split("-")
    if "sqlite" not in tokens:
        return None
    return f"{head}[{'-'.join('duckdb' if t == 'sqlite' else t for t in tokens)}]"


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    collected = {item.nodeid for item in items}
    for item in items:
        if item.nodeid.split("::")[0] in OSSIE_PR_MODULES or item.get_closest_marker("integration"):
            continue
        twin = duckdb_twin(item.nodeid)
        if twin is not None and twin in collected:
            item.add_marker(pytest.mark.nightly(group="sqlite-twins"))
