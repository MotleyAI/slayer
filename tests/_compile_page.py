"""Run the ``slayer compile`` examples of a docs page and compare each with the SQL or error line shown after it.

A titled ``yaml`` / ``json`` block (```` ```yaml title="retail.ossie.yaml" ````) is a file the commands read. A shell
block holds at most one ``slayer compile`` command (``uvx --from <spec>`` and ``cat <file> |`` may lead it); the next
block is its output: ``sql`` for the SQL it prints, ``text`` for the one error line it fails with. A shell block right
after a ``<!-- compile-check: no-output -->`` line shows a command without its output, and is not run.
"""

from __future__ import annotations

import contextlib
import re
import shlex
import tempfile
from pathlib import Path

from pydantic import BaseModel

from tests._cli_inprocess import CliResult, run_cli_in_process

SHELL_LANGS = frozenset({"bash", "sh", "shell", "console", "zsh"})
FILE_LANGS = frozenset({"yaml", "yml", "json"})
OUTPUT_LANGS = frozenset({"sql", "text"})
_FENCE = re.compile(r"^(?P<indent>[ \t]*)(?P<fence>`{3,}|~{3,})(?P<info>[^`]*)$")
_TITLE = re.compile(r'title="(?P<title>[^"]+)"')
_COMPILE = re.compile(r"(?:^|\s)slayer\s+compile(?:\s|$)")
NO_OUTPUT = "<!-- compile-check: no-output -->"


class Fence(BaseModel):
    line: int
    lang: str
    title: str | None
    body: str
    #: Marked as shown without its output.
    no_output: bool = False


class Command(BaseModel):
    line: int
    argv: list[str]
    stdin_file: str | None = None
    via_uvx: bool = False


def fences(text: str) -> list[Fence]:
    lines, out, i = text.splitlines(), [], 0
    while i < len(lines):
        m = _FENCE.match(lines[i])
        if m is None:
            i += 1
            continue
        info, fence, indent = m["info"].strip(), m["fence"], len(m["indent"])
        close = re.compile(rf"^[ \t]*{re.escape(fence[0])}{{{len(fence)},}}\s*$")
        j = i + 1
        while j < len(lines) and not close.match(lines[j]):
            j += 1
        title = _TITLE.search(info)
        above = next((line.strip() for line in reversed(lines[:i]) if line.strip()), "")
        out.append(Fence(line=i + 1, lang=(info.split() or [""])[0].strip("{}.").lower(),
                         title=title["title"] if title else None,
                         body="\n".join(line[indent:] for line in lines[i + 1:j]), no_output=above == NO_OUTPUT))
        i = j + 1
    return out


def _logical_lines(fence: Fence) -> list[tuple[int, str]]:
    """The block's commands, continuation lines and lines inside an open quote joined, prompts dropped, with their
    page lines."""
    out: list[tuple[int, str]] = []
    pending: tuple[int, str] | None = None
    quoted = False
    for offset, raw in enumerate(fence.body.splitlines(), start=fence.line + 1):
        text = raw.strip() if quoted else raw.strip().removeprefix("$ ")
        start, joined = pending if pending is not None else (offset, "")
        joined = f"{joined}\n{text}" if quoted else f"{joined} {text.removesuffix(chr(92)).strip()}".strip()
        quoted = _quote_open(joined)
        pending = (start, joined) if quoted or text.endswith("\\") else None
        if pending is None and joined:
            out.append((start, joined))
    if pending is not None:
        out.append((pending[0], f"{pending[1]} \\"))
    return out


def _quote_open(text: str) -> bool:
    """Whether ``text`` ends inside a quoted string."""
    try:
        shlex.split(text, comments=True)
    except ValueError:
        return True
    return False


def _command(line: int, text: str) -> Command | str:
    """The command's ``slayer`` argv (and the file piped to it), or why the runner cannot run it."""
    if text.endswith("\\"):
        return f"cannot run {text!r}: its last line continues with \\"
    tokens = shlex.split(text, comments=True)
    stdin_file = None
    if tokens[:1] == ["cat"] and len(tokens) > 2 and tokens[2] == "|":
        stdin_file, tokens = tokens[1], tokens[3:]
    via_uvx = tokens[:2] == ["uvx", "--from"]
    if via_uvx:
        tokens = tokens[3:]
    if tokens[:2] != ["slayer", "compile"]:
        return f"cannot run {text!r}: lead it with slayer, uvx --from <spec> slayer or cat <file> |"
    return Command(line=line, argv=tokens[1:], stdin_file=stdin_file, via_uvx=via_uvx)


def _run(command: Command, *, workdir: Path) -> CliResult:
    stdin = (workdir / command.stdin_file).read_text(encoding="utf-8") if command.stdin_file else ""
    with contextlib.chdir(workdir):
        return run_cli_in_process(command.argv, stdin=stdin)


def _problem(result: CliResult, expected: Fence) -> str | None:
    if expected.lang == "sql":
        if result.returncode != 0:
            return f"exited {result.returncode}: {result.stderr.strip()}"
        return None if result.stdout.strip() == expected.body.strip() else (
            f"printed SQL differs from the sql block at line {expected.line}:\n{result.stdout}")
    errors = [line for line in result.stderr.splitlines() if line.strip() and not line.startswith("warning: ")]
    if result.returncode != 1 or len(errors) != 1:
        return f"expected one error line, got exit {result.returncode}: {result.stderr.strip()}"
    return None if errors[0] == expected.body.strip() else (
        f"error line differs from the text block at line {expected.line}: {errors[0]}")


def checked_commands(text: str) -> list[tuple[Command, Fence]]:
    """Every runnable compile command of the page with the block it is compared with."""
    blocks = fences(text)
    out = []
    for n, fence in enumerate(blocks):
        if fence.lang not in SHELL_LANGS or fence.no_output:
            continue
        for line, joined in _logical_lines(fence):
            command = _command(line, joined) if _COMPILE.search(joined) else None
            if isinstance(command, Command) and n + 1 < len(blocks) and blocks[n + 1].lang in OUTPUT_LANGS:
                out.append((command, blocks[n + 1]))
    return out


def page_failures(path: str, text: str) -> list[str]:
    """``<path>:<line>: <why>`` for every compile command that does not print what the page shows after it."""
    blocks = fences(text)
    failures: list[str] = []
    with tempfile.TemporaryDirectory(prefix="slayer-compile-page-") as tmp:
        workdir = Path(tmp)
        for fence in blocks:
            if fence.lang in FILE_LANGS and fence.title:
                (workdir / fence.title).write_text(fence.body + "\n", encoding="utf-8")
        for n, fence in enumerate(blocks):
            if fence.lang not in SHELL_LANGS:
                continue
            if fence.no_output:
                if n + 1 < len(blocks) and blocks[n + 1].lang in OUTPUT_LANGS:
                    failures.append(f"{path}:{fence.line}: marked no-output, but an output block follows")
                continue
            found = [(line, joined) for line, joined in _logical_lines(fence) if _COMPILE.search(joined)]
            if len(found) > 1:
                failures.append(f"{path}:{fence.line}: one slayer compile command per block, found {len(found)}")
                continue
            for line, joined in found:
                command = _command(line, joined)
                if isinstance(command, str):
                    failures.append(f"{path}:{line}: {command}")
                    continue
                expected = blocks[n + 1] if n + 1 < len(blocks) else None
                if expected is None or expected.lang not in OUTPUT_LANGS:
                    failures.append(f"{path}:{line}: no sql or text block follows the command")
                    continue
                problem = _problem(_run(command, workdir=workdir), expected)
                if problem is not None:
                    failures.append(f"{path}:{line}: {problem}")
    return failures
