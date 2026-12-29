"""The test-suite hang watchdog: stall reports, deadline stack dumps, the hard bound."""

from __future__ import annotations

import json
import re
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

pytestmark = pytest.mark.nightly(group="hang-watchdog")

_REPO_ROOT = Path(__file__).resolve().parents[1]
_TAG = "[hang-watchdog]"
_ELAPSED = re.compile(r"(\d+(?:\.\d+)?)\s?s\b")
_SIGNAL_PROOF_SLEEP = """
    import signal
    import time


    def test_signal_proof():
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        time.sleep(20)
"""
# Blocked before pytest-timeout arms its timer, so a setup slowed by host load cannot take the signal.
_SIGNAL_PROOF_CONFTEST = textwrap.dedent("""
    import signal

    import pytest


    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_protocol(item):
        if item.name == "test_signal_proof":
            signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        return (yield)
""")
_FAILED_THEN_STUCK_TEARDOWN = """
    import signal
    import time

    import pytest


    @pytest.fixture
    def stuck_teardown():
        yield
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        time.sleep(40)


    def test_fails(stuck_teardown):
        assert False
"""


@pytest.fixture
def project(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> pytest.Pytester:
    pytester.makeini("[pytest]\nasyncio_default_fixture_loop_scope = function\n")
    monkeypatch.setenv("PYTHONPATH", str(_REPO_ROOT))
    return pytester


def _run(pytester: pytest.Pytester, *args: str, watchdog: bool = True) -> pytest.RunResult:
    plugins = ("-p", "tests._hang_watchdog") if watchdog else ()
    return pytester.runpytest_subprocess(*plugins, "-p", "xdist", *args, timeout=90)


def _watchdog_lines(result: pytest.RunResult) -> list[str]:
    return [line for line in [*result.outlines, *result.errlines] if _TAG in line]


def _elapsed(lines: list[str], needle: str) -> list[float]:
    return [float(m.group(1)) for line in lines if needle in line and (m := _ELAPSED.search(line))]


def _reports(directory: Path, pattern: str) -> dict[str, str]:
    regex = re.compile(pattern)
    if not directory.exists():
        return {}
    return {p.name: p.read_text() for p in directory.iterdir() if regex.fullmatch(p.name)}


def _passed(result: pytest.RunResult) -> list[str]:
    return [m.group(1) for line in result.outlines if (m := re.match(r"^PASSED (\S+::\S+)", line))]


def _crashed(result: pytest.RunResult, nodeid: str) -> bool:
    return any(nodeid in line and "crashed" in line for line in result.outlines)


def _crashes(result: pytest.RunResult) -> dict[str, str]:
    """nodeid → id of the worker that crashed while running it."""
    pattern = re.compile(r"^worker '(gw\d+)' crashed while running '(\S+)'")
    return {m.group(2): m.group(1) for line in result.outlines if (m := pattern.match(line))}


class TestStallReport:
    def test_long_running_test_is_reported_while_in_flight(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_slow="""
            import time


            def test_sleeps():
                time.sleep(3)


            def test_after():
                time.sleep(3)
        """)
        result = _run(project, "-n", "1", "--stall-report-after", "1")
        assert result.ret == pytest.ExitCode.OK, result.outlines
        elapsed = _elapsed(_watchdog_lines(result), "test_slow.py::test_sleeps")
        assert len(elapsed) >= 2, result.outlines
        assert elapsed == sorted(elapsed)
        assert min(elapsed) >= 1
        assert max(elapsed) < 3.5  # gone from the report once finished
        assert _elapsed(_watchdog_lines(result), "test_slow.py::test_after")

    def test_silent_worker_is_reported_and_a_busy_one_is_not(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_groups="""
            import os
            import time
            from pathlib import Path

            import pytest


            @pytest.mark.xdist_group("slow")
            def test_sleeper():
                Path(__file__).with_name("sleeper_worker.txt").write_text(os.environ["PYTEST_XDIST_WORKER"])
                time.sleep(7)


            @pytest.mark.xdist_group("fast")
            @pytest.mark.parametrize("i", range(50))
            def test_fast(i):
                time.sleep(0.2)
        """)
        result = _run(project, "-n", "2", "--dist", "loadgroup", "--stall-report-after", "3")
        assert result.ret == pytest.ExitCode.OK, result.outlines
        sleeper = (project.path / "sleeper_worker.txt").read_text()
        busy = ({"gw0", "gw1"} - {sleeper}).pop()
        lines = _watchdog_lines(result)
        assert [line for line in lines if sleeper in line], result.outlines
        assert not [line for line in lines if busy in line]

    def test_crashed_test_leaves_the_in_flight_list(self, project: pytest.Pytester) -> None:
        project.makeconftest(_SIGNAL_PROOF_CONFTEST)
        project.makepyfile(test_a_hang=_SIGNAL_PROOF_SLEEP, test_b_ok="""
            import time


            def test_one():
                time.sleep(2)


            def test_two():
                time.sleep(2)
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "1", "--timeout=1", "--hard-timeout-grace", "1",
            "--hang-report-dir", str(reports), "--stall-report-after", "1",
        )
        elapsed = _elapsed(_watchdog_lines(result), "test_a_hang.py::test_signal_proof")
        assert elapsed, result.outlines
        assert max(elapsed) < 4


class TestStackDump:
    def test_blocking_tests_are_dumped_by_every_worker_and_the_controller(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_block="""
            import time

            import pytest


            @pytest.mark.xdist_group("a")
            def test_blocks_a():
                time.sleep(12)


            @pytest.mark.xdist_group("b")
            def test_blocks_b():
                time.sleep(12)
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "2", "--dist", "loadgroup", "--stack-dump-after", "6", "--hang-report-dir", str(reports),
        )
        assert result.ret == pytest.ExitCode.OK, result.outlines
        for worker_id in ("gw0", "gw1"):
            worker = _reports(reports, rf"{worker_id}-\d+\.txt")
            assert len(worker) == 1, sorted(p.name for p in reports.iterdir())
            assert "in test_blocks_" in next(iter(worker.values()))
        controller = _reports(reports, r"controller-\d+\.txt")
        assert len(controller) == 1
        dump = next(iter(controller.values()))
        assert "most recent call first" in dump
        assert "test_block.py::test_blocks_a" in dump
        assert "test_block.py::test_blocks_b" in dump

    def test_worker_blocked_in_sessionfinish_is_dumped(self, project: pytest.Pytester) -> None:
        project.makeconftest("""
            import time


            def pytest_sessionfinish(session):
                if hasattr(session.config, "workerinput"):
                    _block_in_sessionfinish()


            def _block_in_sessionfinish():
                time.sleep(12)
        """)
        project.makepyfile(test_quick="def test_quick():\n    pass\n")
        reports = project.path / "reports"
        result = _run(project, "-n", "1", "--stack-dump-after", "6", "--hang-report-dir", str(reports))
        assert result.ret == pytest.ExitCode.OK, result.outlines
        worker = _reports(reports, r"gw0-\d+\.txt")
        assert len(worker) == 1
        assert "in _block_in_sessionfinish" in next(iter(worker.values()))

    def test_failed_test_keeps_the_deadline_dump(self, project: pytest.Pytester) -> None:
        project.makeconftest("""
            import time


            def pytest_sessionfinish(session):
                if hasattr(session.config, "workerinput"):
                    _block_in_sessionfinish()


            def _block_in_sessionfinish():
                time.sleep(12)
        """)
        project.makepyfile(test_fails="def test_fails():\n    assert False\n")
        reports = project.path / "reports"
        result = _run(project, "-n", "1", "--stack-dump-after", "6", "--hang-report-dir", str(reports))
        assert result.ret == pytest.ExitCode.TESTS_FAILED, result.outlines
        worker = _reports(reports, r"gw0-\d+\.txt")
        assert len(worker) == 1, result.outlines
        assert "in _block_in_sessionfinish" in next(iter(worker.values()))

    def test_deadline_dump_and_hard_bound_share_the_worker(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_shared="""
            import signal
            import time

            import pytest


            def test_a_spans_the_deadline():
                time.sleep(6)


            @pytest.mark.timeout(1)
            def test_b_signal_proof():
                signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
                time.sleep(20)
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "1", "--timeout=30", "--hard-timeout-grace", "1",
            "--stack-dump-after", "3", "--hang-report-dir", str(reports),
        )
        assert _crashed(result, "test_shared.py::test_b_signal_proof"), result.outlines
        deadline = _reports(reports, r"gw0-\d+\.txt")
        assert len(deadline) == 1, result.outlines
        assert "in test_a_spans_the_deadline" in next(iter(deadline.values()))
        hard = _reports(reports, r"hard-timeout-gw0-\d+\.txt")
        assert len(hard) == 1, result.outlines
        assert "in test_b_signal_proof" in next(iter(hard.values()))

    def test_deadline_dump_comes_from_a_gil_holding_thread(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_block="""
            import time


            def test_blocks():
                time.sleep(6)
        """)
        reports = project.path / "reports"
        result = _run(project, "-n", "1", "--stack-dump-after", "2", "--hang-report-dir", str(reports))
        assert result.ret == pytest.ExitCode.OK, result.outlines
        dump = next(iter(_reports(reports, r"gw0-\d+\.txt").values()))
        assert "in test_blocks" in dump
        assert "in _deadline_reached" in dump  # faulthandler's GIL-less thread has no Python frames

    def test_gil_holding_hang_is_dumped_by_the_fallback(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_gil="""
            import ctypes


            def test_gil_held():
                ctypes.PyDLL(None).sleep(10)
        """)
        reports = project.path / "reports"
        result = _run(project, "-n", "1", "--stack-dump-after", "2", "--hang-report-dir", str(reports))
        assert result.ret == pytest.ExitCode.OK, result.outlines
        dumps = _reports(reports, r"gw0-\d+\.txt")
        assert len(dumps) == 1, result.outlines
        dump = next(iter(dumps.values()))
        assert "in test_gil_held" in dump
        assert "in _deadline_reached" not in dump  # not dumped again once the GIL came back

    def test_gil_holding_hang_past_the_deadline_keeps_its_hard_bound(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_gil="""
            import ctypes
            import signal


            def test_gil_held():
                signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
                ctypes.PyDLL(None).sleep(40)
        """)
        reports = project.path / "reports"
        start = time.monotonic()
        result = _run(
            project, "-n", "1", "--timeout=8", "--hard-timeout-grace", "1",
            "--stack-dump-after", "1", "--hang-report-dir", str(reports),
        )
        assert time.monotonic() - start < 30, result.outlines
        assert _crashed(result, "test_gil.py::test_gil_held"), result.outlines
        hard = _reports(reports, r"hard-timeout-gw0-\d+\.txt")
        assert len(hard) == 1, result.outlines
        assert "in test_gil_held" in next(iter(hard.values()))

    def test_worker_started_after_the_deadline_dumps_at_once(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_crash="""
            import os
            import time
            from pathlib import Path


            def test_crash_late():
                time.sleep(8)
                os._exit(1)


            def test_after_restart():
                Path(__file__).with_name("restart_test_start.txt").write_text(repr(time.time()))
        """)
        reports = project.path / "reports"
        result = _run(project, "-n", "1", "--stack-dump-after", "6", "--hang-report-dir", str(reports))
        assert _crashed(result, "test_crash.py::test_crash_late"), result.outlines
        assert len(_reports(reports, r"gw0-\d+\.txt")) == 1
        replacement = _reports(reports, r"gw1-\d+\.txt")
        assert len(replacement) == 1, sorted(p.name for p in reports.iterdir())
        assert next(iter(replacement.values())).strip()
        # Dumped before the replacement ran a test, not after a fresh delay.
        test_start = float((project.path / "restart_test_start.txt").read_text())
        assert next(reports.glob("gw1-*.txt")).stat().st_mtime <= test_start


class TestHardBound:
    def test_signal_proof_test_crashes_its_worker_alone(self, project: pytest.Pytester) -> None:
        project.makeconftest(_SIGNAL_PROOF_CONFTEST)
        project.makepyfile(test_a_hang=_SIGNAL_PROOF_SLEEP, test_b_ok="""
            def test_one():
                pass


            def test_two():
                pass
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "1", "-rA", "--timeout=1", "--hard-timeout-grace", "1", "--hang-report-dir", str(reports),
        )
        assert _crashed(result, "test_a_hang.py::test_signal_proof"), result.outlines
        dumps = _reports(reports, r"hard-timeout-gw0-\d+\.txt")
        assert len(dumps) == 1, result.outlines
        dump = next(iter(dumps.values()))
        assert "test_a_hang.py::test_signal_proof" in dump
        assert "in test_signal_proof" in dump
        assert sorted(_passed(result)) == ["test_b_ok.py::test_one", "test_b_ok.py::test_two"]

    def test_signal_proof_fixture_teardown_crashes_its_worker(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_teardown="""
            import signal
            import time

            import pytest


            @pytest.fixture
            def stuck_teardown():
                yield
                signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
                time.sleep(20)


            def test_uses_stuck_teardown(stuck_teardown):
                pass
        """, test_z_ok="def test_ok():\n    pass\n")
        reports = project.path / "reports"
        result = _run(
            project, "-n", "1", "-rA", "--timeout=1", "--hard-timeout-grace", "1", "--hang-report-dir", str(reports),
        )
        assert _crashed(result, "test_teardown.py::test_uses_stuck_teardown"), result.outlines
        dumps = _reports(reports, r"hard-timeout-gw0-\d+\.txt")
        assert len(dumps) == 1, result.outlines
        assert "in stuck_teardown" in next(iter(dumps.values()))
        assert "test_z_ok.py::test_ok" in _passed(result)

    def test_gil_holding_c_hang_crashes_its_worker(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_gil="""
            import ctypes
            import signal


            def test_gil_held():
                signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
                ctypes.PyDLL(None).sleep(40)
        """)
        reports = project.path / "reports"
        start = time.monotonic()
        result = _run(
            project, "-n", "1", "--timeout=1", "--hard-timeout-grace", "1", "--hang-report-dir", str(reports),
        )
        assert time.monotonic() - start < 30, result.outlines
        assert _crashed(result, "test_gil.py::test_gil_held"), result.outlines
        dumps = _reports(reports, r"hard-timeout-gw0-\d+\.txt")
        assert len(dumps) == 1, result.outlines
        dump = next(iter(dumps.values()))
        assert "test_gil.py::test_gil_held" in dump
        assert "in test_gil_held" in dump

    def test_failed_test_keeps_its_teardown_bounded(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_failing=_FAILED_THEN_STUCK_TEARDOWN)
        reports = project.path / "reports"
        start = time.monotonic()
        result = _run(
            project, "-n", "1", "--timeout=1", "--hard-timeout-grace", "1", "--hang-report-dir", str(reports),
        )
        assert time.monotonic() - start < 30, result.outlines
        assert _crashed(result, "test_failing.py::test_fails"), result.outlines
        dumps = _reports(reports, r"hard-timeout-gw0-\d+\.txt")
        assert len(dumps) == 1, result.outlines
        assert "in stuck_teardown" in next(iter(dumps.values()))

    @pytest.mark.parametrize("marker", ["timeout(1)", "timeout(timeout=1)", "timeout(timeout=1, method='signal')"])
    def test_marker_timeout_overrides_the_command_line(self, project: pytest.Pytester, marker: str) -> None:
        project.makeconftest(_SIGNAL_PROOF_CONFTEST)
        project.makepyfile(test_marked=f"""
            import signal
            import time

            import pytest


            @pytest.mark.{marker}
            def test_signal_proof():
                signal.pthread_sigmask(signal.SIG_BLOCK, {{signal.SIGALRM}})
                time.sleep(20)
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "1", "--timeout=60", "--hard-timeout-grace", "1", "--hang-report-dir", str(reports),
        )
        assert _crashed(result, "test_marked.py::test_signal_proof"), result.outlines
        assert len(_reports(reports, r"hard-timeout-gw0-\d+\.txt")) == 1

    def test_a_setup_slower_than_the_timeout_still_reaches_the_hard_bound(self, project: pytest.Pytester) -> None:
        project.makeconftest(_SIGNAL_PROOF_CONFTEST)
        project.makepyfile(test_slow_setup="""
            import time

            import pytest


            @pytest.fixture
            def slow():
                time.sleep(2)


            def test_signal_proof(slow):
                time.sleep(20)
        """)
        result = _run(
            project, "-n", "1", "--timeout=1", "--hard-timeout-grace", "1", "--hang-report-dir", str(project.path / "reports"),
        )
        assert _crashed(result, "test_slow_setup.py::test_signal_proof"), result.outlines

    @pytest.mark.parametrize(("marker", "options"), [
        ("", ("--timeout=1", "-o", "timeout_func_only=true")),
        ("@pytest.mark.timeout(1, func_only=True)", ()),
    ])
    def test_func_only_does_not_count_setup_time(
        self, project: pytest.Pytester, marker: str, options: tuple[str, ...],
    ) -> None:
        project.makepyfile(test_setup=f"""
            import time

            import pytest


            @pytest.fixture
            def slow_setup():
                time.sleep(3)


            {marker}
            def test_fast_body(slow_setup):
                pass
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "1", *options, "--hard-timeout-grace", "1", "--hang-report-dir", str(reports),
        )
        assert result.ret == pytest.ExitCode.OK, result.outlines
        assert not _reports(reports, r"hard-timeout-.*")

    def test_timeout_zero_arms_nothing(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_unbounded="""
            import time

            import pytest


            @pytest.mark.timeout(0)
            def test_sleeps():
                time.sleep(3)
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "1", "--timeout=1", "--hard-timeout-grace", "1", "--hang-report-dir", str(reports),
        )
        assert result.ret == pytest.ExitCode.OK, result.outlines
        assert not _reports(reports, r"hard-timeout-.*")

    def test_single_process_run_is_never_killed(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_a_masked="""
            import signal
            import time


            def test_masked():
                signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
                try:
                    time.sleep(4)
                finally:
                    signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGALRM})
        """, test_b_ok="def test_ok():\n    pass\n")
        reports = project.path / "reports"
        result = _run(project, "--timeout=1", "--hard-timeout-grace", "1", "--hang-report-dir", str(reports))
        result.assert_outcomes(passed=1, failed=1)
        assert not _reports(reports, r"hard-timeout-.*")


class TestWorksteal:
    def test_stall_report(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_slow="""
            import time


            def test_sleeps():
                time.sleep(3)


            def test_quick():
                pass
        """)
        result = _run(project, "-n", "2", "--dist", "worksteal", "--stall-report-after", "1")
        assert result.ret == pytest.ExitCode.OK, result.outlines
        elapsed = _elapsed(_watchdog_lines(result), "test_slow.py::test_sleeps")
        assert elapsed, result.outlines
        assert min(elapsed) >= 1

    def test_deadline_dump(self, project: pytest.Pytester) -> None:
        project.makepyfile(test_block="""
            import time


            def test_blocks_a():
                time.sleep(12)


            def test_blocks_b():
                time.sleep(12)
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "2", "--dist", "worksteal", "--stack-dump-after", "6", "--hang-report-dir", str(reports),
        )
        assert result.ret == pytest.ExitCode.OK, result.outlines
        for worker_id in ("gw0", "gw1"):
            assert len(_reports(reports, rf"{worker_id}-\d+\.txt")) == 1, sorted(p.name for p in reports.iterdir())
        controller = _reports(reports, r"controller-\d+\.txt")
        assert len(controller) == 1
        dump = next(iter(controller.values()))
        assert "test_block.py::test_blocks_a" in dump
        assert "test_block.py::test_blocks_b" in dump

    def test_hard_bound(self, project: pytest.Pytester) -> None:
        project.makeconftest(_SIGNAL_PROOF_CONFTEST)
        project.makepyfile(test_a_hang=_SIGNAL_PROOF_SLEEP, test_b_ok="""
            def test_one():
                pass


            def test_two():
                pass
        """)
        reports = project.path / "reports"
        result = _run(
            project, "-n", "1", "--dist", "worksteal", "-rA", "--timeout=1", "--hard-timeout-grace", "1",
            "--hang-report-dir", str(reports),
        )
        assert _crashed(result, "test_a_hang.py::test_signal_proof"), result.outlines
        assert len(_reports(reports, r"hard-timeout-gw0-\d+\.txt")) == 1, result.outlines
        assert sorted(_passed(result)) == ["test_b_ok.py::test_one", "test_b_ok.py::test_two"]

    def test_killed_worker_queue_is_redistributed_and_the_replacement_keeps_the_deadline(
        self, project: pytest.Pytester,
    ) -> None:
        project.makeconftest(_SIGNAL_PROOF_CONFTEST + textwrap.dedent("""
            import time
            from pathlib import Path


            def pytest_configure(config):
                workerinput = getattr(config, "workerinput", None)
                name = "controller" if workerinput is None else workerinput["workerid"]
                Path(str(config.rootpath)).joinpath(f"start-{name}.txt").write_text(repr(time.time()))
        """))
        queued = 80
        project.makepyfile(test_a_hang=_SIGNAL_PROOF_SLEEP, test_b_queue=f"""
            import time

            import pytest


            @pytest.mark.parametrize("i", range({queued}))
            def test_queued(i):
                time.sleep(0.25)
        """)
        reports = project.path / "reports"
        dump_after = 8
        result = _run(
            project, "-n", "2", "--dist", "worksteal", "-rA", "--timeout=1", "--hard-timeout-grace", "1",
            "--stack-dump-after", str(dump_after), "--hang-report-dir", str(reports),
        )
        crashes = _crashes(result)
        killed = crashes.pop("test_a_hang.py::test_signal_proof", None)
        assert killed is not None, result.outlines
        hard_dumps = [name for name, text in _reports(reports, r"hard-timeout-gw\d+-\d+\.txt").items() if "Timeout (" in text]
        assert [name.split("-")[2] for name in hard_dumps] == [killed], result.outlines
        # xdist can also lose a healthy worker after replacing a crashed one; the hard bound did not end it.
        assert all(nodeid.startswith("test_b_queue.py::") for nodeid in crashes), result.outlines
        expected = {f"test_b_queue.py::test_queued[{i}]" for i in range(queued)} - crashes.keys()
        assert sorted(_passed(result)) == sorted(expected)
        replacement = sorted(reports.glob("gw2-*.txt"))
        assert len(replacement) == 1, sorted(p.name for p in reports.iterdir())
        dumped = replacement[0].stat().st_mtime
        session_start = float((project.path / "start-controller.txt").read_text())
        replacement_start = float((project.path / "start-gw2.txt").read_text())
        assert session_start + dump_after - 1 <= dumped  # not at the replacement's start
        assert dumped < replacement_start + dump_after - 1  # not a fresh delay from it


@pytest.mark.parametrize("option", ["--stall-report-after", "--stack-dump-after", "--hard-timeout-grace"])
@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
def test_invalid_duration_is_a_usage_error(project: pytest.Pytester, option: str, value: str) -> None:
    project.makepyfile(test_ok="def test_ok():\n    pass\n")
    result = _run(project, f"{option}={value}", "--hang-report-dir", str(project.path / "reports"))
    assert result.ret == pytest.ExitCode.USAGE_ERROR, result.outlines


def test_without_options_the_watchdog_is_inert(project: pytest.Pytester) -> None:
    project.makepyfile(test_threads="""
        import json
        import threading
        import time
        from pathlib import Path


        def test_records_threads():
            time.sleep(1.5)
            names = sorted(type(t).__name__ for t in threading.enumerate())
            Path(__file__).with_name("threads.json").write_text(json.dumps(names))
    """)
    threads: list[list[str]] = []
    for watchdog in (False, True):
        result = _run(project, "-n", "1", "--timeout=5", watchdog=watchdog)
        assert result.ret == pytest.ExitCode.OK, result.outlines
        assert not _watchdog_lines(result)
        threads.append(json.loads((project.path / "threads.json").read_text()))
    assert threads[0] == threads[1]
    assert not [p for p in project.path.rglob("*.txt")]


_HEADER = "Hard timeout: test_x.py::test_{}\n\n"
_FRAMES = '  File "/repo/test_x.py", line 3 in test_{}\n'
_PRINTED_REPORTS = {
    "controller-100.txt": "In flight:\n  test_x.py::test_a (4.0s)\n\nThread 0x00007f0000000001 (most recent call first):\n"
                          + _FRAMES.format("a"),
    "gw0-200.txt": "Thread 0x00007f0000000002 (most recent call first):\n" + _FRAMES.format("a"),
    "hard-timeout-gw0-200.txt": _HEADER.format("a"),
    "hard-timeout-gw1-300.txt": _HEADER.format("b") + "Timeout (0:02:30)!\nThread 0x00007f0000000003 (most recent call first):\n"
                                + _FRAMES.format("b"),
    "hard-timeout-gw2-400.txt": _HEADER.format("c") + "Timeout (0:02:30)!\nCurrent thread 0x00007f0000000004 (most recent call first):\n"
                                + _FRAMES.format("c"),
    "hard-timeout-gw3-500.txt": _HEADER.format("d") + "Timeout (0:02:30)!\n",
    "hard-timeout-gw4-600.txt": _HEADER.format("e") + "Timeout (0:02:30)!\nThread 0x00007f0000000005 (most",
    "hard-timeout-gw5-700.txt": _HEADER.format("f") + "Timeout (0:02:30)!\nThread 0x00007f0000000006 (most recent call first):\n",
    "hard-timeout-gw6-800.txt": "",
}
_LABELS = {
    "hard-timeout-gw0-200.txt": "in flight when the step stopped",
    "hard-timeout-gw1-300.txt": "hard timeout",
    "hard-timeout-gw2-400.txt": "hard timeout",
    "hard-timeout-gw3-500.txt": "hard timeout (dump truncated)",
    "hard-timeout-gw4-600.txt": "hard timeout (dump truncated)",
    "hard-timeout-gw5-700.txt": "hard timeout (dump truncated)",
    "hard-timeout-gw6-800.txt": "no test in flight",
}


def _print_reports(directory: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "tests._hang_watchdog", "print", str(directory)],
        cwd=_REPO_ROOT, capture_output=True, text=True, timeout=60, check=False,
    )


class TestPrintedReports:
    def test_each_report_is_printed_under_its_label(self, tmp_path: Path) -> None:
        for name, text in _PRINTED_REPORTS.items():
            (tmp_path / name).write_text(text)
        done = _print_reports(tmp_path)
        assert done.returncode == 0, done.stderr
        expected = "".join(
            f"===== {tmp_path / name}{f' [{_LABELS[name]}]' if name in _LABELS else ''}\n{text}"
            for name, text in sorted(_PRINTED_REPORTS.items())
        )
        assert done.stdout == expected

    def test_a_missing_directory_prints_nothing(self, tmp_path: Path) -> None:
        done = _print_reports(tmp_path / "absent")
        assert (done.returncode, done.stdout) == (0, ""), done.stderr
