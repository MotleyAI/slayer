"""In-process CLI invocation for tests.

Replaces ``subprocess.run([sys.executable, "-m", "slayer.cli", ...])`` for
argparse-plumbing tests: spawning a Python process just to parse args costs
~1s each (interpreter start + importing slayer). Calling ``slayer.cli.main()``
in-process keeps the same argparse → dispatch path at a fraction of the cost.

One end-to-end subprocess smoke (interactive + state-writing) is deliberately
retained elsewhere to cover the console-script/process boundary.
"""

from __future__ import annotations

import contextlib
import io
import os
import re
import sys
import traceback
import warnings
from collections.abc import Generator
from contextlib import redirect_stderr, redirect_stdout

from pydantic import BaseModel

from slayer.cli import main

#: A line in Python's warning form: ``<file>:<line>: <Category>: <text>``.
PYTHON_WARNING_FORM = re.compile(r":\d+: \w*Warning: ")


class CliResult(BaseModel):
    returncode: int
    stdout: str
    stderr: str


def run_cli_in_process(
    args: list[str], *, stdin: str = "", env: dict[str, str] | None = None, uncaught_exit: bool = False,
) -> CliResult:
    """Invoke ``slayer.cli.main()`` in-process and capture its result.

    ``sys.argv`` becomes ``["slayer", *args]``; ``sys.stdin`` is fed ``stdin``.
    A normal return maps to exit code 0; ``SystemExit`` maps to its code
    (``None`` → 0, non-int → 1); with ``uncaught_exit`` any other exception
    maps to 1 with its traceback on stderr, as in a real process.
    argv/stdin/stdout/stderr/environ are restored.

    ``env`` replaces ``os.environ`` for the call (runtime-read vars only, which
    include the default storage location ``SLAYER_STORAGE``).
    """
    old_argv, old_stdin = sys.argv, sys.stdin
    old_environ = dict(os.environ)
    out, err = io.StringIO(), io.StringIO()
    sys.argv = ["slayer", *args]
    sys.stdin = io.StringIO(stdin)
    if env is not None:
        os.environ.clear()
        os.environ.update(env)
    code = 0
    try:
        with redirect_stdout(out), redirect_stderr(err):
            main()
    except SystemExit as exc:
        code = 0 if exc.code is None else exc.code if isinstance(exc.code, int) else 1
    except Exception:
        if not uncaught_exit:
            raise
        code = 1
        err.write(traceback.format_exc())
    finally:
        sys.argv, sys.stdin = old_argv, old_stdin
        os.environ.clear()
        os.environ.update(old_environ)
    return CliResult(returncode=code, stdout=out.getvalue(), stderr=err.getvalue())


@contextlib.contextmanager
def python_warning_display(action: str = "default") -> Generator[None]:
    """Warnings shown as a ``python`` process shows them, in Python's form on the current stderr, not pytest's."""

    def show(message, category, filename, lineno, file=None, line=None) -> None:  # noqa: ANN001 — showwarning's signature
        del file
        sys.stderr.write(warnings.formatwarning(message, category, filename, lineno, line))

    with warnings.catch_warnings():
        warnings.simplefilter(action)  # pyright: ignore[reportArgumentType]
        warnings.showwarning = show
        yield
