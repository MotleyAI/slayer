"""Ending an agent process and every process it started, within a bounded wait."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import time

_POLL_SECONDS = 0.05


async def _table() -> dict[int, tuple[int, str]]:
    """Each running process's parent and start time, read from ``ps`` (none where ``ps`` is missing)."""
    if os.name == "nt":
        return {}
    try:
        ps = await asyncio.create_subprocess_exec(
            "ps", "-A", "-o", "pid=", "-o", "ppid=", "-o", "lstart=",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await ps.communicate()
    except OSError:
        return {}
    table: dict[int, tuple[int, str]] = {}
    for line in out.decode(errors="replace").splitlines():
        parts = line.split(None, 2)
        if len(parts) == 3 and parts[0].isdigit() and parts[1].isdigit():
            table[int(parts[0])] = (int(parts[1]), parts[2].strip())
    return table


async def descendants(pid: int) -> dict[int, str]:
    """The running descendants of ``pid``, each with its start time."""
    table = await _table()
    children: dict[int, list[int]] = {}
    for child, (parent, _) in table.items():
        children.setdefault(parent, []).append(child)
    found: dict[int, str] = {}
    todo = [pid]
    while todo:
        for child in children.get(todo.pop(), []):
            found[child] = table[child][1]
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


def _own_group(process: asyncio.subprocess.Process) -> bool:
    """Whether ``process``'s group is still its own: it runs, or no process took its pid (a pid that names a live
    group is never reused)."""
    return hasattr(os, "killpg") and (process.returncode is None or not _alive(process.pid))


def _group_alive(process: asyncio.subprocess.Process) -> bool:
    """Whether any process is left in ``process``'s own group."""
    if not _own_group(process):
        return False
    try:
        os.killpg(process.pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


async def _signal(tree: dict[int, str], signum: int, *, process: asyncio.subprocess.Process) -> None:
    """``signum`` to each process of ``tree`` that still has its start time (not a reused pid) and to the group."""
    table = await _table()
    for pid, started in tree.items():
        if table.get(pid, (0, None))[1] == started:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, signum)
    if _own_group(process):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signum)


async def _gone(process: asyncio.subprocess.Process, pids: list[int], *, seconds: float) -> bool:
    """Whether ``process``, ``pids`` and ``process``'s group have all exited within ``seconds``."""
    deadline = time.monotonic() + seconds
    while True:
        if process.returncode is None:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(process.wait(), timeout=_POLL_SECONDS)
        if process.returncode is not None and not any(_alive(p) for p in pids) and not _group_alive(process):
            return True
        if time.monotonic() >= deadline:
            return False
        await asyncio.sleep(_POLL_SECONDS)


async def end_tree(process: asyncio.subprocess.Process, *, grace: float) -> None:
    """Wait ``grace`` for ``process`` (its stdin already closed, a session leader), its descendants and its process
    group to exit; then terminate, kill. Descendants are read only while ``process`` runs, as its pid may be reused."""
    tree = await descendants(process.pid) if process.returncode is None else {}
    if await _gone(process, list(tree), seconds=grace):
        return
    for signum in (signal.SIGTERM, getattr(signal, "SIGKILL", signal.SIGTERM)):
        if process.returncode is None:
            tree |= await descendants(process.pid)
            with contextlib.suppress(ProcessLookupError):
                process.send_signal(signum)
        await _signal(tree, signum, process=process)
        if await _gone(process, list(tree), seconds=grace):
            return
