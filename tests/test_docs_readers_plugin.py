"""The docs readers' guard: a test module that reads tracked ``docs/`` paths or ``zensical.toml`` must be listed."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
_INI = "[pytest]\nasyncio_default_fixture_loop_scope = function\n"
LISTED = "tests/test_a_listed.py"
UNLISTED = "tests/test_b_unlisted.py"
GIT_ENV = {
    **{k: v for k, v in os.environ.items() if not k.startswith("GIT_")},
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": os.devnull,
}

_CONFTEST = f'''
from pathlib import Path

import pytest

from scripts import expensive_ci_gate as gate

gate.DOCS_READERS = ({LISTED!r},)


@pytest.fixture
def docs_text():
    return Path("docs/a.md").read_text()


@pytest.fixture(scope="session")
def docs_once():
    return Path("docs/a.md").read_text()
'''

_HEAD = "import os\nfrom pathlib import Path\n\n"

#: name → (module source, the path the failure names, tests in the module)
READS = {
    "reads-a-file": ("def test_it():\n    Path('docs/a.md').read_text()\n", "docs/a.md", 1),
    "lists-a-directory": ("def test_it():\n    os.listdir('docs/sub')\n", "docs/sub", 1),
    "globs-the-tree": ("def test_it():\n    list(Path('docs').rglob('*.md'))\n", "docs", 1),
    "reads-zensical": ("def test_it():\n    Path('zensical.toml').read_text()\n", "zensical.toml", 1),
    "reads-at-import": ("TEXT = Path('docs/a.md').read_text()\n\n\ndef test_it():\n    assert TEXT\n", "docs/a.md", 1),
    "reads-while-parametrizing": (
        "def pytest_generate_tests(metafunc):\n    metafunc.parametrize('text', [Path('docs/a.md').read_text()])\n\n\n"
        "def test_it(text):\n    assert text\n",
        "docs/a.md",
        1,
    ),
    "function-fixture": ("def test_it(docs_text):\n    assert docs_text\n", "docs/a.md", 1),
    "session-fixture-two-tests": (
        "def test_one(docs_once):\n    assert docs_once\n\n\ndef test_two(docs_once):\n    assert docs_once\n",
        "docs/a.md",
        2,
    ),
}


@pytest.fixture
def project(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> pytest.Pytester:
    """A git project with tracked docs, a git-ignored docs folder and a tracked file outside docs; only LISTED listed."""
    pytester.makeini(_INI)
    pytester.makeconftest(_CONFTEST)
    files = {
        "docs/a.md": "a\n",
        "docs/sub/b.md": "b\n",
        "docs/sub/helper_mod.py": "VALUE = 1\n",
        "zensical.toml": "[project]\n",
        "other/c.txt": "c\n",
        ".gitignore": "docs/generated/\n",
        "docs/generated/out.txt": "generated\n",
    }
    for rel, text in files.items():
        (pytester.path / rel).parent.mkdir(parents=True, exist_ok=True)
        (pytester.path / rel).write_text(text)
    for args in (["init", "-q"], ["add", "docs", "zensical.toml", "other", ".gitignore"]):
        subprocess.run(["git", *args], cwd=pytester.path, env=GIT_ENV, check=True, capture_output=True)
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(filter(None, [str(REPO_ROOT), os.environ.get("PYTHONPATH")])))
    return pytester


def run(project: pytest.Pytester, modules: dict[str, str]) -> pytest.RunResult:
    for rel, source in modules.items():
        (project.path / rel).parent.mkdir(parents=True, exist_ok=True)
        (project.path / rel).write_text(_HEAD + source)
    return project.runpytest_subprocess("-p", "tests._docs_readers", "-p", "no:cacheprovider", timeout=120)


@pytest.mark.parametrize("case", READS)
def test_an_unlisted_reader_fails_naming_the_path_and_the_list(project: pytest.Pytester, case: str) -> None:
    source, path, tests = READS[case]
    result = run(project, {UNLISTED: source})
    result.assert_outcomes(failed=tests)
    result.stdout.fnmatch_lines([f"*{path}*"])
    result.stdout.fnmatch_lines(["*DOCS_READERS*"])


@pytest.mark.parametrize("case", READS)
def test_a_listed_reader_passes(project: pytest.Pytester, case: str) -> None:
    source, _, tests = READS[case]
    run(project, {LISTED: source}).assert_outcomes(passed=tests)


def test_a_session_fixture_set_up_by_a_listed_module_still_fails_an_unlisted_one(project: pytest.Pytester) -> None:
    uses = "def test_it(docs_once):\n    assert docs_once\n"
    result = run(project, {LISTED: uses, UNLISTED: uses})
    result.assert_outcomes(passed=1, failed=1)
    result.stdout.fnmatch_lines([f"FAILED {UNLISTED}::test_it*"])


@pytest.mark.parametrize(
    "source",
    [
        "def test_it():\n    Path('docs/generated/out.txt').read_text()\n",
        "def test_it():\n    os.listdir('docs/generated')\n",
        "def test_it():\n    Path('other/c.txt').read_text()\n",
        "def test_it():\n    os.listdir('other')\n",
    ],
    ids=["git-ignored-file", "git-ignored-directory", "outside-docs", "outside-docs-directory"],
)
def test_an_unlisted_module_may_read_ignored_docs_and_other_paths(project: pytest.Pytester, source: str) -> None:
    run(project, {UNLISTED: source}).assert_outcomes(passed=1)


_PUTS_DOCS_ON_PATH = "import sys\n\nsys.path.insert(0, os.path.abspath('docs/sub'))\n\n\n"


def test_import_scans_of_a_docs_directory_on_sys_path_are_not_reads(project: pytest.Pytester) -> None:
    listed = _PUTS_DOCS_ON_PATH + "def test_it():\n    pass\n"
    unlisted = (
        "import importlib\nimport importlib.metadata\n\n\n"
        "def test_it():\n    importlib.import_module('tabnanny')\n    list(importlib.metadata.distributions())\n"
    )
    run(project, {LISTED: listed, UNLISTED: unlisted}).assert_outcomes(passed=2)


def test_importing_a_module_from_docs_is_a_read(project: pytest.Pytester) -> None:
    result = run(project, {UNLISTED: _PUTS_DOCS_ON_PATH + "def test_it():\n    import helper_mod\n"})
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*docs/sub/helper_mod.py*"])
