"""The statement laws are patched once per session and enforce only while a test or ``checked_setup()`` arms them."""

from __future__ import annotations

import contextlib
import importlib
import inspect
import os
import re
import subprocess
import sys
import textwrap
import uuid
from collections.abc import Generator, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect

import slayer
from slayer.engine.query_engine import SlayerQueryEngine
from tests import _emitted_reparse_law as reparse_law
from tests import _one_relation_law as one_relation_law
from tests import _statement_render_law as render_law
from tests._checked_setup import checked_setup

_REPO_ROOT = Path(__file__).resolve().parents[1]
FAILED = (pytest.fail.Exception, AssertionError)
LAWS = (render_law, reparse_law, one_relation_law)
LAW_IDS = ("render", "reparse", "one_relation")
#: Each law with the target tuple a by-name-copyable probe target joins.
PROBE_TARGETS = (
    pytest.param((render_law, "BUILDERS"), id="render"),
    pytest.param((reparse_law, "VALIDATORS"), id="reparse"),
    pytest.param((one_relation_law, "TARGETS"), id="one_relation"),
)


def _statement() -> exp.Select:
    return exp.select("a").from_("t").where(exp.column("a").eq(1))


def _render_and_parse() -> None:
    sqlglot.parse_one(_statement().sql())


def _twins() -> exp.Expr:
    return sqlglot.parse_one("WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t) SELECT * FROM a, b")


def _armed() -> dict[str, bool]:
    return {law.__name__: law.armed() for law in LAWS}


@contextlib.contextmanager
def _disarmed(*laws: ModuleType) -> Generator[None]:
    for law in laws:
        law.disarm()
    try:
        yield
    finally:
        for law in laws:
            law.arm()


def _build_outside() -> dict[str, Any]:
    """What a shared build sees of the laws when no test owns them."""
    armed = _armed()
    raised = []
    try:
        render_law.guard_builder(lambda: _statement().sql(), "probe builder")()
    except render_law.StatementRenderedDuringComposition:
        raised.append("render")
    try:
        reparse_law.guard_entry(_render_and_parse)()
    except reparse_law.StatementReparsed:
        raised.append("reparse")
    one_relation_law.guard_builder(lambda: SimpleNamespace(statement=_twins()), where="probe builder")()
    recorded = reparse_law.take_violations() + one_relation_law.take_violations()
    one_relation_law.check(_twins(), where="a build before the test")  # left for the next test's arming
    return {"armed": armed, "raised": raised, "recorded": recorded}


def _checked_build() -> dict[str, Any]:
    """A swallowed reparse inside ``checked_setup()``, with the arming seen inside and after the block."""
    inside: dict[str, bool] = {}
    failure = None
    try:
        with checked_setup():
            inside = _armed()
            run = reparse_law.guard_entry(_render_and_parse)
            with contextlib.suppress(reparse_law.StatementReparsed):
                run()
    except FAILED as exc:
        failure = str(exc)
    return {"inside": inside, "after": _armed(), "failure": failure, "left": reparse_law.take_violations()}


UNGUARDED = {"armed": dict.fromkeys((law.__name__ for law in LAWS), False), "raised": [], "recorded": []}


def _checked_as_expected(outcome: dict[str, Any]) -> None:
    assert outcome["inside"] == dict.fromkeys(outcome["inside"], True), outcome
    assert len(outcome["inside"]) == len(LAWS), outcome
    assert outcome["after"] == dict.fromkeys(outcome["after"], False), outcome
    assert outcome["failure"] is not None, outcome
    assert "parsed SQL it rendered" in outcome["failure"], outcome
    assert outcome["left"] == [], outcome


@pytest.fixture(scope="module")
def module_build() -> dict[str, Any]:
    return _build_outside()


@pytest.fixture(scope="session")
def session_build() -> dict[str, Any]:
    return _build_outside()


@pytest.fixture(scope="module")
def module_checked_build() -> dict[str, Any]:
    return _checked_build()


@pytest.fixture(scope="session")
def session_checked_build() -> dict[str, Any]:
    return _checked_build()


class TestArming:
    @pytest.mark.parametrize("law", LAWS, ids=LAW_IDS)
    def test_every_law_is_armed_inside_a_test(self, law: ModuleType) -> None:
        assert law.armed()

    def test_the_render_law_raises_only_while_armed(self) -> None:
        build = render_law.guard_builder(lambda: _statement().sql(), "probe builder")
        with pytest.raises(render_law.StatementRenderedDuringComposition, match="probe builder"):
            build()
        with _disarmed(render_law):
            assert build() == "SELECT a FROM t WHERE a = 1"

    def test_the_reparse_law_raises_and_records_only_while_armed(self) -> None:
        run = reparse_law.guard_entry(_render_and_parse)
        with pytest.raises(reparse_law.StatementReparsed):
            run()
        assert reparse_law.take_violations()
        with _disarmed(reparse_law):
            run()
        assert reparse_law.take_violations() == []

    def test_the_one_relation_law_records_only_while_armed(self) -> None:
        build = one_relation_law.guard_builder(lambda: SimpleNamespace(statement=_twins()), where="probe builder")
        build()
        assert one_relation_law.take_violations()
        with _disarmed(one_relation_law):
            build()
        assert one_relation_law.take_violations() == []

    @pytest.mark.usefixtures("module_build")
    def test_violations_from_before_the_test_are_not_its_own(self) -> None:
        assert reparse_law.take_violations() == []
        assert one_relation_law.take_violations() == []


class TestOutsideATest:
    def test_a_module_build_runs_unguarded(self, module_build: dict[str, Any]) -> None:
        assert module_build == UNGUARDED

    def test_a_session_build_runs_unguarded(self, session_build: dict[str, Any]) -> None:
        assert session_build == UNGUARDED


class TestCheckedSetup:
    def test_a_module_build_arms_collects_and_fails(self, module_checked_build: dict[str, Any]) -> None:
        _checked_as_expected(module_checked_build)

    def test_a_session_build_arms_collects_and_fails(self, session_checked_build: dict[str, Any]) -> None:
        _checked_as_expected(session_checked_build)

    def test_a_function_build_with_nothing_armed_arms_collects_and_fails(self) -> None:
        with _disarmed(*LAWS):
            outcome = _checked_build()
        _checked_as_expected(outcome)

    def test_inside_an_armed_test_it_leaves_the_violations_to_the_test(self) -> None:
        with checked_setup():
            with contextlib.suppress(reparse_law.StatementReparsed):
                reparse_law.guard_entry(_render_and_parse)()
        assert _armed() == dict.fromkeys(_armed(), True)
        assert reparse_law.take_violations()


# --------------------------------------------------------------------------- #
# By-name copies
# --------------------------------------------------------------------------- #
_OWNER = """
def target(*args, **kwargs):
    return None


original = target
"""


class Probe(BaseModel):
    """A probe target ``<owner>.target`` and modules holding a by-name copy of its original."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    law: ModuleType
    owner: str
    copy_: str
    late: str
    held: str

    def guarded(self, name: str) -> bool:
        return getattr(vars(sys.modules[name])["target"], self.law.GUARD_MARK, None) is not None


@pytest.fixture(params=PROBE_TARGETS)
def probe(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Probe]:
    law, targets = request.param
    stem = f"_law_probe_{uuid.uuid4().hex[:8]}"
    owner, copy_, late, held = (f"slayer.{stem}_{role}" for role in ("owner", "copy", "late", "held"))
    (tmp_path / f"{stem}_owner.py").write_text(_OWNER)
    for role in ("copy", "late"):
        (tmp_path / f"{stem}_{role}.py").write_text(f"from {owner} import original as target\n")
    (tmp_path / f"{stem}_held.py").write_text(f"from {owner} import target\n")  # the guard, once installed
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(slayer, "__path__", [*slayer.__path__, str(tmp_path)])
        mp.setattr(law, targets, (*getattr(law, targets), (owner, "target")))
        importlib.invalidate_caches()
        importlib.import_module(copy_)  # holds the original before the law sees its owner
        try:
            assert law.install(mp) == []
            yield Probe(law=law, owner=owner, copy_=copy_, late=late, held=held)
        finally:
            for name in (owner, copy_, late, held):
                sys.modules.pop(name, None)
    with pytest.MonkeyPatch.context() as mp:
        assert law.install(mp) == []  # its vanished sites are tolerated


def _guarded_objects() -> dict[str, object]:
    """Every attribute any law guards, as it is now."""
    found: dict[str, object] = {}
    targets = {
        *render_law.BUILDERS, *render_law.FINISHERS, *render_law.VALUE_LAYER_EXEMPT,
        *reparse_law.VALIDATORS, *reparse_law.AUTHORING_RENDERS, *one_relation_law.TARGETS,
    }
    for module_name, qualname in targets:
        target = render_law.resolve(module_name, qualname)
        assert target is not None, qualname
        found[f"{module_name}.{qualname}"] = target[2]
    found.update({f"Dialect.{name}": inspect.getattr_static(Dialect, name) for name in ("generate", "parse", "parse_into")})
    found.update({f"SlayerQueryEngine.{name}": inspect.getattr_static(SlayerQueryEngine, name)
                  for name in reparse_law.entry_points()})
    return found


class TestByNameCopies:
    def test_the_owner_and_an_early_copy_are_guarded(self, probe: Probe) -> None:
        assert probe.guarded(probe.owner)
        assert probe.guarded(probe.copy_)

    def test_a_copy_imported_mid_session_is_guarded_by_the_next_test(
        self, probe: Probe, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        importlib.import_module(probe.late)
        assert not probe.guarded(probe.late)
        probe.law.install(monkeypatch)
        assert probe.guarded(probe.late)

    def test_a_copy_popped_and_reimported_is_guarded(self, probe: Probe, monkeypatch: pytest.MonkeyPatch) -> None:
        sys.modules.pop(probe.copy_)
        importlib.import_module(probe.copy_)
        assert not probe.guarded(probe.copy_)
        probe.law.install(monkeypatch)
        assert probe.guarded(probe.copy_)

    def test_a_reloaded_copy_is_guarded(self, probe: Probe, monkeypatch: pytest.MonkeyPatch) -> None:
        importlib.reload(sys.modules[probe.copy_])
        assert not probe.guarded(probe.copy_)
        probe.law.install(monkeypatch)
        assert probe.guarded(probe.copy_)

    def test_a_reloaded_owner_is_guarded(self, probe: Probe, monkeypatch: pytest.MonkeyPatch) -> None:
        importlib.reload(sys.modules[probe.owner])
        assert not probe.guarded(probe.owner)
        probe.law.install(monkeypatch)
        assert probe.guarded(probe.owner)
        assert probe.guarded(probe.copy_)

    def test_a_copy_imported_holding_the_guard_stays_guarded_across_reloads(
        self, probe: Probe, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        importlib.import_module(probe.held)
        probe.law.install(monkeypatch)
        importlib.reload(sys.modules[probe.owner])
        importlib.reload(sys.modules[probe.held])
        assert not probe.guarded(probe.held)
        probe.law.install(monkeypatch)
        assert probe.guarded(probe.held)

    @pytest.mark.parametrize("law", LAWS, ids=LAW_IDS)
    def test_a_guarded_target_is_not_wrapped_again(self, law: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
        before = _guarded_objects()
        law.install(monkeypatch)
        assert sorted(name for name, now in _guarded_objects().items() if now is not before[name]) == []

    @pytest.mark.parametrize("law", LAWS, ids=LAW_IDS)
    def test_an_unchanged_module_is_not_scanned_again(self, law: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
        class Counting(ModuleType):
            lookups = 0

            def __getattribute__(self, name: str) -> Any:
                Counting.lookups += 1
                return super().__getattribute__(name)

        name = f"slayer._law_probe_{uuid.uuid4().hex[:8]}_counting"
        monkeypatch.setitem(sys.modules, name, Counting(name))
        Counting.lookups = 0
        law.install(monkeypatch)
        assert Counting.lookups, "a new module is scanned"
        Counting.lookups = 0
        law.install(monkeypatch)
        assert Counting.lookups == 0


# --------------------------------------------------------------------------- #
# Between tests, through the real conftest fixtures
# --------------------------------------------------------------------------- #
_BETWEEN_TESTS = textwrap.dedent("""
    import contextlib
    import sys
    import types
    from pathlib import Path

    import pytest
    import sqlglot
    from sqlglot.dialects.dialect import Dialect

    from tests import _emitted_reparse_law as reparse_law
    from tests import _one_relation_law as one_relation_law
    from tests import _statement_render_law as render_law


    def _swallowed_reparse():
        sql = sqlglot.parse_one("SELECT 1 AS x").sql()
        with contextlib.suppress(reparse_law.StatementReparsed):
            sqlglot.parse_one(sql)


    class Counting(types.ModuleType):
        lookups = 0

        def __getattribute__(self, name):
            Counting.lookups += 1
            return super().__getattribute__(name)


    @pytest.fixture(scope="session")
    def session_build():
        patched = [getattr(Dialect.generate, render_law.GUARD_MARK, None), getattr(Dialect.parse, reparse_law.GUARD_MARK, None)]
        reparse_law.guard_entry(_swallowed_reparse)()
        render_law.guard_builder(lambda: sqlglot.parse_one("SELECT 1 AS x").sql(), "session build")()
        return patched


    def test_a_session_build_runs_unguarded(session_build):
        assert all(session_build), session_build


    def test_a_swallowed_reparse_fails_this_test():
        reparse_law.guard_entry(_swallowed_reparse)()


    def test_the_next_test_passes():
        pass


    def test_a_twin_relation_fails_this_test():
        statement = sqlglot.parse_one("WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t) SELECT * FROM a, b")
        one_relation_law.guard_builder(lambda: types.SimpleNamespace(statement=statement), where="a build")()


    @pytest.fixture
    def crashing():
        raise RuntimeError("fixture crashed")


    def test_a_fixture_crashes(crashing):
        pass


    @pytest.fixture(scope="module")
    def module_build_after_a_crash():
        return [law.armed() for law in (render_law, reparse_law, one_relation_law)]


    def test_after_a_crash_a_module_build_is_unarmed(module_build_after_a_crash):
        assert module_build_after_a_crash == [False, False, False]


    def test_a_module_is_imported():
        sys.modules["slayer._law_probe_counting"] = Counting("slayer._law_probe_counting")


    def test_it_is_scanned_once():
        Path("scanned.txt").write_text(str(Counting.lookups))


    def test_it_is_not_scanned_again():
        Path("rescanned.txt").write_text(str(Counting.lookups))
""")


class BetweenTests(BaseModel):
    output: str
    scanned: int
    rescanned: int

    @property
    def lines(self) -> list[str]:
        return self.output.splitlines()


def _count(path: Path) -> int:
    return int(path.read_text()) if path.exists() else -1


@pytest.fixture(scope="module")
def between_tests(tmp_path_factory: pytest.TempPathFactory) -> BetweenTests:
    root = tmp_path_factory.mktemp("between_tests")
    (root / "pytest.ini").write_text("[pytest]\nasyncio_mode = auto\nasyncio_default_fixture_loop_scope = function\n")
    (root / "test_between.py").write_text(_BETWEEN_TESTS)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYTEST_")}
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "tests.conftest", "-p", "no:cacheprovider", "-rA", "test_between.py"],
        cwd=root, env={**env, "PYTHONPATH": str(_REPO_ROOT)}, capture_output=True, text=True, timeout=300, check=False,
    )
    return BetweenTests(
        output=done.stdout + done.stderr, scanned=_count(root / "scanned.txt"), rescanned=_count(root / "rescanned.txt"),
    )


class TestBetweenTests:
    def test_a_session_build_outside_checked_setup_runs_patched_but_unguarded(self, between_tests: BetweenTests) -> None:
        assert "PASSED test_between.py::test_a_session_build_runs_unguarded" in between_tests.lines, between_tests.output

    def test_a_violation_fails_the_test_that_made_it(self, between_tests: BetweenTests) -> None:
        errors = [line for line in between_tests.lines if re.match(r"^ERROR test_between\.py::", line)]
        assert sorted(line.split(" - ")[0] for line in errors) == [
            "ERROR test_between.py::test_a_fixture_crashes",
            "ERROR test_between.py::test_a_swallowed_reparse_fails_this_test",
            "ERROR test_between.py::test_a_twin_relation_fails_this_test",
        ], between_tests.output
        assert "ERROR at teardown of test_a_swallowed_reparse_fails_this_test" in between_tests.output
        assert "an execution parsed SQL it rendered" in between_tests.output
        assert "ERROR at teardown of test_a_twin_relation_fails_this_test" in between_tests.output
        assert "emitted a relation twice" in between_tests.output
        assert "PASSED test_between.py::test_the_next_test_passes" in between_tests.lines, between_tests.output

    def test_a_crashed_fixture_leaves_the_laws_unarmed(self, between_tests: BetweenTests) -> None:
        assert "ERROR at setup of test_a_fixture_crashes" in between_tests.output
        assert "PASSED test_between.py::test_after_a_crash_a_module_build_is_unarmed" in between_tests.lines, (
            between_tests.output
        )

    def test_an_unchanged_module_is_not_scanned_again_between_tests(self, between_tests: BetweenTests) -> None:
        assert between_tests.scanned > 0, between_tests.output
        assert between_tests.rescanned == between_tests.scanned, between_tests.output
