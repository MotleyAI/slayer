"""The CI sharding plugin: ``--shard K/N`` partitions the suite by module."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from tests import _sharding as sharding
from tests._sharding import assign_shards, main, merge_durations, parse_shard

_MODULES = {
    "test_a.py": 1, "test_b.py": 2, "test_c.py": 3, "test_d.py": 4,
    "sub/test_e.py": 5, "sub/test_f.py": 1, "sub/g_test.py": 2,
}


_REPO_ROOT = Path(__file__).resolve().parents[1]
_PASSED = re.compile(r"^PASSED (\S+::\S+)")


def _make_project(pytester: pytest.Pytester) -> None:
    pytester.makeini("[pytest]\nasyncio_default_fixture_loop_scope = function\nmarkers = slow\n")
    (pytester.path / "sub").mkdir()
    for path, n_tests in _MODULES.items():
        body = "\n".join(f"def test_{i}():\n    pass\n" for i in range(n_tests))
        (pytester.path / path).write_text(body)
    (pytester.path / "helper.py").write_text("def test_not_collected():\n    pass\n")
    (pytester.path / "test_marked.py").write_text(
        "import pytest\n\n@pytest.mark.slow\ndef test_slow():\n    pass\n\ndef test_fast():\n    pass\n"
    )


def _collected(pytester: pytest.Pytester, *args: str) -> list[str]:
    result = pytester.runpytest("-p", "tests._sharding", "--collect-only", "-q", *args)
    return [line for line in result.outlines if "::" in line]


class TestParseShard:
    def test_one_based_spec_becomes_zero_based_index(self) -> None:
        assert parse_shard("1/3") == (0, 3)
        assert parse_shard("3/3") == (2, 3)

    @pytest.mark.parametrize("spec", ["0/3", "4/3", "x", "1-3", "1/2/3"])
    def test_malformed_or_out_of_range_spec_is_a_usage_error(self, spec: str) -> None:
        with pytest.raises(pytest.UsageError):
            parse_shard(spec)


class TestAssignShards:
    def test_every_file_gets_exactly_one_shard_in_range(self) -> None:
        files = [f"tests/test_{i}.py" for i in range(20)]
        plan = assign_shards(files=files, durations={}, count=3)
        assert sorted(plan) == sorted(files)
        assert set(plan.values()) == {0, 1, 2}

    def test_assignment_ignores_input_order(self) -> None:
        files = [f"tests/test_{i}.py" for i in range(20)]
        durations = {f: float(i % 7) for i, f in enumerate(files)}
        forward = assign_shards(files=files, durations=durations, count=4)
        backward = assign_shards(files=files[::-1], durations=durations, count=4)
        assert forward == backward

    def test_longest_first_balances_loads(self) -> None:
        durations = {"a": 5.0, "b": 4.0, "c": 3.0, "d": 3.0, "e": 2.0, "f": 1.0}
        plan = assign_shards(files=list(durations), durations=durations, count=2)
        loads = [sum(d for f, d in durations.items() if plan[f] == s) for s in (0, 1)]
        assert loads == [9.0, 9.0]

    def test_unrecorded_file_weighs_the_median(self) -> None:
        durations = {"a": 10.0, "b": 1.0, "c": 2.0}
        plan = assign_shards(files=["a", "b", "c", "new"], durations=durations, count=2)
        # "new" weighs 2.0, so it joins the lighter shard next to "b" and "c" (1 + 2 + 2 < 10).
        assert plan["new"] == plan["b"] == plan["c"] != plan["a"]

    def test_without_durations_files_spread_evenly(self) -> None:
        files = [f"tests/test_{i}.py" for i in range(9)]
        plan = assign_shards(files=files, durations={}, count=3)
        assert sorted(list(plan.values()).count(s) for s in range(3)) == [3, 3, 3]


class TestShardedCollection:
    def test_shards_partition_the_unsharded_collection(self, pytester: pytest.Pytester) -> None:
        _make_project(pytester)
        everything = _collected(pytester)
        shards = [_collected(pytester, "--shard", f"{k}/3") for k in (1, 2, 3)]
        flat = [nodeid for shard in shards for nodeid in shard]
        assert len(everything) == sum(_MODULES.values()) + 2
        assert sorted(flat) == sorted(everything)
        assert all(shards)

    def test_a_module_stays_whole_within_one_shard(self, pytester: pytest.Pytester) -> None:
        _make_project(pytester)
        owners: dict[str, set[int]] = {}
        for k in (1, 2, 3):
            for nodeid in _collected(pytester, "--shard", f"{k}/3"):
                owners.setdefault(nodeid.split("::")[0], set()).add(k)
        assert sorted(owners) == sorted([*_MODULES, "test_marked.py"])
        assert all(len(shards) == 1 for shards in owners.values())

    def test_ignore_option_still_applies_inside_the_owning_shard(self, pytester: pytest.Pytester) -> None:
        _make_project(pytester)
        flat = [
            nodeid
            for k in (1, 2, 3)
            for nodeid in _collected(pytester, "--shard", f"{k}/3", "--ignore=test_d.py")
        ]
        assert not [nodeid for nodeid in flat if nodeid.startswith("test_d.py")]
        assert len(flat) == sum(_MODULES.values()) + 2 - _MODULES["test_d.py"]

    @pytest.mark.parametrize("selection", [
        ("test_a.py", "test_d.py", "sub/test_e.py"),
        ("test_d.py::test_1", "sub/test_e.py::test_0", "test_b.py"),
    ])
    def test_explicit_path_and_node_selections_are_partitioned(
        self, pytester: pytest.Pytester, selection: tuple[str, ...],
    ) -> None:
        _make_project(pytester)
        everything = _collected(pytester, *selection)
        flat = [nodeid for k in (1, 2, 3) for nodeid in _collected(pytester, "--shard", f"{k}/3", *selection)]
        assert everything
        assert sorted(flat) == sorted(everything)

    def test_marker_filter_partitions_the_filtered_collection(self, pytester: pytest.Pytester) -> None:
        _make_project(pytester)
        everything = _collected(pytester, "-m", "not slow")
        flat = [nodeid for k in (1, 2, 3) for nodeid in _collected(pytester, "--shard", f"{k}/3", "-m", "not slow")]
        assert "test_marked.py::test_slow" not in everything
        assert sorted(flat) == sorted(everything)

    def test_shards_partition_under_xdist(self, pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
        _make_project(pytester)
        monkeypatch.setenv("PYTHONPATH", str(_REPO_ROOT))
        everything = _collected(pytester)
        flat = [nodeid for k in (1, 2, 3) for nodeid in _passed_under_xdist(pytester, "--shard", f"{k}/3")]
        assert sorted(flat) == sorted(everything)

    def test_bad_spec_fails_the_run(self, pytester: pytest.Pytester) -> None:
        _make_project(pytester)
        result = pytester.runpytest("-p", "tests._sharding", "--shard", "4/3")
        assert result.ret == pytest.ExitCode.USAGE_ERROR


def _passed_under_xdist(pytester: pytest.Pytester, *args: str) -> list[str]:
    result = pytester.runpytest_subprocess("-p", "tests._sharding", "-p", "xdist", "-n", "2", "-rA", *args)
    assert result.ret in (pytest.ExitCode.OK, pytest.ExitCode.NO_TESTS_COLLECTED), result.outlines
    return [m.group(1) for line in result.outlines if (m := _PASSED.match(line))]


def test_stored_durations_cover_every_run_module(pytester: pytest.Pytester) -> None:
    _make_project(pytester)
    out = pytester.path / "durations.json"
    result = pytester.runpytest("-p", "tests._sharding", "--store-shard-durations", str(out))
    result.assert_outcomes(passed=sum(_MODULES.values()) + 2)
    durations = json.loads(out.read_text())
    assert sorted(durations) == sorted([*_MODULES, "test_marked.py"])
    assert all(seconds >= 0 for seconds in durations.values())


def test_stored_durations_under_xdist_cover_every_worker_module(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _make_project(pytester)
    monkeypatch.setenv("PYTHONPATH", str(_REPO_ROOT))
    out = pytester.path / "durations.json"
    assert len(_passed_under_xdist(pytester, "--store-shard-durations", str(out))) == sum(_MODULES.values()) + 2
    assert sorted(json.loads(out.read_text())) == sorted([*_MODULES, "test_marked.py"])


_PHASES = {"setup", "call", "teardown"}


class TestStoredTestDurations:
    def test_every_test_gets_its_seconds_by_phase(self, pytester: pytest.Pytester) -> None:
        _make_project(pytester)
        out = pytester.path / "tests.json"
        result = pytester.runpytest("-p", "tests._sharding", "--store-test-durations", str(out))
        result.assert_outcomes(passed=sum(_MODULES.values()) + 2)
        durations = json.loads(out.read_text())
        assert sorted(durations) == sorted(_collected(pytester))
        for nodeid, phases in durations.items():
            assert set(phases) == _PHASES, nodeid
            assert all(seconds >= 0 for seconds in phases.values()), nodeid

    def test_fixture_setup_and_teardown_are_charged_to_their_phases(self, pytester: pytest.Pytester) -> None:
        pytester.makeini("[pytest]\nasyncio_default_fixture_loop_scope = function\n")
        pytester.makepyfile(test_slow_fixtures=(
            "import time\nimport pytest\n\n"
            "@pytest.fixture\ndef slow_setup():\n    time.sleep(0.05)\n\n"
            "@pytest.fixture\ndef slow_teardown():\n    yield\n    time.sleep(0.05)\n\n"
            "def test_setup(slow_setup):\n    pass\n\n"
            "def test_teardown(slow_teardown):\n    pass\n"
        ))
        out = pytester.path / "tests.json"
        pytester.runpytest("-p", "tests._sharding", "--store-test-durations", str(out)).assert_outcomes(passed=2)
        durations = json.loads(out.read_text())
        assert durations["test_slow_fixtures.py::test_setup"]["setup"] >= 0.05
        assert durations["test_slow_fixtures.py::test_teardown"]["teardown"] >= 0.05

    def test_written_alongside_the_module_file(self, pytester: pytest.Pytester) -> None:
        _make_project(pytester)
        modules, tests = pytester.path / "modules.json", pytester.path / "tests.json"
        pytester.runpytest(
            "-p", "tests._sharding", "--store-shard-durations", str(modules), "--store-test-durations", str(tests),
        )
        assert sorted(json.loads(modules.read_text())) == sorted([*_MODULES, "test_marked.py"])
        assert {nodeid.split("::")[0] for nodeid in json.loads(tests.read_text())} == {*_MODULES, "test_marked.py"}

    def test_a_report_of_no_known_phase_is_skipped(self, tmp_path: Path) -> None:
        out = tmp_path / "tests.json"
        recorder = sharding._TestDurationRecorder(out)
        for when, seconds in (("???", 1.0), ("call", 0.5)):
            report = pytest.TestReport(
                "test_x.py::test_a", ("test_x.py", 0, "test_a"), {}, "failed", None, "call", duration=seconds)
            setattr(report, "when", when)  # xdist reports a worker crash in phase "???", outside pytest's Literal
            recorder.pytest_runtest_logreport(report)
        recorder.pytest_sessionfinish()
        assert json.loads(out.read_text()) == {"test_x.py::test_a": {"setup": 0.0, "call": 0.5, "teardown": 0.0}}

    def test_under_xdist_the_controller_records_every_test(
        self, pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _make_project(pytester)
        monkeypatch.setenv("PYTHONPATH", str(_REPO_ROOT))
        out = pytester.path / "tests.json"
        passed = _passed_under_xdist(pytester, "--store-test-durations", str(out))
        assert sorted(json.loads(out.read_text())) == sorted(passed)


_WEIGHTS = {"test_a.py": 1.0, "test_b.py": 5.0, "test_c.py": 3.0, "sub/test_e.py": 4.0}
_MEDIAN = 3.5


def _weight(module: str) -> float:
    return _WEIGHTS.get(module, _MEDIAN)


def _module_sequence(nodeids: list[str]) -> list[str]:
    modules: list[str] = []
    for nodeid in nodeids:
        module = nodeid.split("::")[0]
        if not modules or modules[-1] != module:
            modules.append(module)
    return modules


def _in_module_order(nodeids: list[str]) -> dict[str, list[str]]:
    order: dict[str, list[str]] = {}
    for nodeid in nodeids:
        order.setdefault(nodeid.split("::")[0], []).append(nodeid)
    return order


@pytest.fixture
def weighted_project(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> pytest.Pytester:
    _make_project(pytester)
    durations = pytester.path / "weights.json"
    durations.write_text(json.dumps(_WEIGHTS))
    monkeypatch.setattr(sharding, "DURATIONS_FILE", durations)
    return pytester


class TestLongestFirstOrder:
    def test_heaviest_module_runs_first_ties_by_path(self, weighted_project: pytest.Pytester) -> None:
        modules = _module_sequence(_collected(weighted_project, "--shard", "1/1"))
        assert modules == [
            "test_b.py", "sub/test_e.py",
            "sub/g_test.py", "sub/test_f.py", "test_d.py", "test_marked.py",
            "test_c.py", "test_a.py",
        ]

    def test_each_shard_runs_its_heaviest_modules_first(self, weighted_project: pytest.Pytester) -> None:
        for k in (1, 2, 3):
            modules = _module_sequence(_collected(weighted_project, "--shard", f"{k}/3"))
            assert len(modules) == len(set(modules))
            assert modules == sorted(modules, key=lambda m: (-_weight(m), m))

    def test_in_module_order_is_kept(self, weighted_project: pytest.Pytester) -> None:
        unsharded = _in_module_order(_collected(weighted_project))
        assert _in_module_order(_collected(weighted_project, "--shard", "1/1")) == unsharded

    def test_order_is_identical_across_runs(self, weighted_project: pytest.Pytester) -> None:
        first = _collected(weighted_project, "--shard", "1/1")
        assert first == _collected(weighted_project, "--shard", "1/1")

    def test_without_shard_the_order_is_unchanged(self, weighted_project: pytest.Pytester) -> None:
        plain = [line for line in weighted_project.runpytest("--collect-only", "-q").outlines if "::" in line]
        assert _collected(weighted_project) == plain

    def test_xdist_workers_collect_the_same_order(
        self, pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _make_project(pytester)
        (pytester.path / "weights.json").write_text(json.dumps(_WEIGHTS))
        pytester.makeconftest(
            "from pathlib import Path\nimport tests._sharding as s\n"
            "s.DURATIONS_FILE = Path(__file__).with_name('weights.json')\n"
        )
        monkeypatch.setenv("PYTHONPATH", str(_REPO_ROOT))
        assert len(_passed_under_xdist(pytester, "--shard", "1/1")) == sum(_MODULES.values()) + 2


class TestMergeDurations:
    def test_module_in_several_runs_gets_the_mean(self) -> None:
        merged = merge_durations([{"a.py": 1.0, "b.py": 4.0}, {"a.py": 3.0}])
        assert merged == {"a.py": 2.0, "b.py": 4.0}

    def test_shards_of_one_run_union(self) -> None:
        assert merge_durations([{"a.py": 1.0}, {"b.py": 2.0}, {}]) == {"a.py": 1.0, "b.py": 2.0}

    def test_cli_writes_the_merged_balance_file(self, tmp_path) -> None:
        inputs = []
        for i, run in enumerate(({"a.py": 1.0}, {"a.py": 2.0, "b.py": 5.0})):
            path = tmp_path / f"in{i}.json"
            path.write_text(json.dumps(run))
            inputs.append(str(path))
        out = tmp_path / "out.json"
        main([str(out), *inputs])
        assert json.loads(out.read_text()) == {"a.py": 1.5, "b.py": 5.0}
