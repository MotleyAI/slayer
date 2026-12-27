"""Ending an agent process and every process it started, within a bounded wait."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import time

_POLL_SECONDS = 0.05


async def descendants(pid: int) -> list[int]:
    """The running descendants of ``pid``, read from ``ps`` (none where ``ps`` is missing)."""
    if os.name == "nt":
        return []
    try:
        ps = await asyncio.create_subprocess_exec(
            "ps", "-A", "-o", "pid=", "-o", "ppid=",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await ps.communicate()
    except OSError:
        return []
    children: dict[int, list[int]] = {}
    for line in out.decode(errors="replace").splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            children.setdefault(int(parts[1]), []).append(int(parts[0]))
    found: list[int] = []
    todo = [pid]
    while todo:
        for child in children.get(todo.pop(), []):
            found.append(child)
            todo.append(child)
    return found


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _signal(pids: list[int], signum: int) -> None:
    for pid in pids:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.kill(pid, signum)


async def _gone(process: asyncio.subprocess.Process, pids: list[int], *, seconds: float) -> bool:
    """Whether ``process`` and ``pids`` have all exited within ``seconds``."""
    deadline = time.monotonic() + seconds
    while True:
        if process.returncode is None:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(process.wait(), timeout=_POLL_SECONDS)
        if process.returncode is not None and not any(_alive(p) for p in pids):
            return True
        if time.monotonic() >= deadline:
            return False
        await asyncio.sleep(_POLL_SECONDS)


async def end_tree(process: asyncio.subprocess.Process, *, grace: float) -> None:
    """Wait ``grace`` for ``process`` (its stdin already closed) and its descendants to exit; then terminate, kill."""
    tree = await descendants(process.pid)
    if await _gone(process, tree, seconds=grace):
        return
    if process.returncode is None:
        tree = list(dict.fromkeys([*tree, *await descendants(process.pid)]))
    for signum in (signal.SIGTERM, getattr(signal, "SIGKILL", signal.SIGTERM)):
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                process.send_signal(signum)
        _signal([p for p in tree if _alive(p)], signum)
        if await _gone(process, tree, seconds=grace):
            return
