"""Release gate: a freshly installed ``slayer`` carries the typing marker and runs the README's queries through its
CLI and MCP server; the same wheel installed without extras compiles Ossie queries offline on every Tier-1 dialect.

Run from the repo root: ``python -m scripts.release_gate --slayer <bin> --wheel <path> [--base-slayer <bin>]``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shlex
import subprocess
import sys
import tempfile
import time
import zipfile
from email.parser import HeaderParser
from pathlib import Path
from typing import Any

import anyio
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.types import CallToolResult
from pydantic import BaseModel, ValidationError

from scripts.doc_examples import REPO_ROOT, DocQuery, load_page
from slayer.sql.dialects import tier1_dialects

REQUIRED_JOINS = ("customers", "stores")
CHILD_PATH = "/usr/local/bin:/usr/bin:/bin"
PASSTHROUGH_ENV = ("LANG", "LC_ALL", "TMPDIR")
COMMAND_TIMEOUT = 900.0
MCP_HANDSHAKE_LIMIT = 10.0
TRAMPOLINE = "'''exec' "
BASE_COMPILE = "base compile"
TYPED = "typed"
TYPED_MARKER = "slayer/py.typed"
CORPUS = REPO_ROOT / "tests" / "fixtures" / "ossie_corpus" / "compliance"
#: (kind, vendored model, query flags): one Ossie Layer 2 and one Layer 3 case.
COMPILE_CASES = (
    ("layer 2", CORPUS / "query" / "scott" / "scott_model.ossie.yaml",
     ("--sql", "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno")),
    ("layer 3", CORPUS / "wide_table" / "retail" / "retail_model.ossie.yaml",
     ("--json", json.dumps({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}),
      "--conformance", "ossie")),
)
#: Imported first by the base leg's interpreter: every network connection refused.
NO_NETWORK = """\
import socket


def _refused(*args, **kwargs):
    raise OSError("the release gate's base compile opens no network connection")


socket.socket.connect = socket.socket.connect_ex = _refused
socket.create_connection = socket.getaddrinfo = _refused
"""
PROBE = (
    "import json, os, sys, slayer; "
    "print(json.dumps({'package': slayer.__file__, 'path': [os.path.abspath(p) for p in sys.path]}))"
)


class GateFailure(Exception):
    def __init__(self, check: str, reason: str) -> None:
        super().__init__(f"{check}: {reason}")
        self.check = check
        self.reason = reason


class ProbeResult(BaseModel):
    package: str
    path: list[str]


class Options(BaseModel):
    slayer: Path
    wheel: Path
    #: The same wheel installed without extras.
    base_slayer: Path | None = None
    checkout: Path
    mcp_start_timeout: float
    mcp_call_timeout: float
    mcp_handshake_limit: float = MCP_HANDSHAKE_LIMIT


def _parse_args(argv: list[str] | None) -> Options:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--slayer", required=True, help="The freshly installed slayer binary.")
    parser.add_argument("--base-slayer", default=None, help="The same wheel's slayer, installed without extras.")
    parser.add_argument("--wheel", required=True, help="The built wheel it was installed from.")
    parser.add_argument("--checkout", default=str(REPO_ROOT), help="Source checkout the install must not use.")
    parser.add_argument("--mcp-start-timeout", type=float, default=300.0, help="Seconds for MCP start-up.")
    parser.add_argument("--mcp-call-timeout", type=float, default=300.0, help="Seconds per MCP tool call.")
    parser.add_argument(
        "--mcp-handshake-limit", type=float, default=MCP_HANDSHAKE_LIMIT,
        help="Seconds allowed from launch to the initialize + tools/list answers.",
    )
    ns = parser.parse_args(argv)
    return Options(
        slayer=Path(ns.slayer).absolute(),
        base_slayer=Path(ns.base_slayer).absolute() if ns.base_slayer else None,
        wheel=Path(ns.wheel).absolute(),
        checkout=Path(ns.checkout).resolve(),
        mcp_start_timeout=ns.mcp_start_timeout,
        mcp_call_timeout=ns.mcp_call_timeout,
        mcp_handshake_limit=ns.mcp_handshake_limit,
    )


def _child_env(home: Path) -> dict[str, str]:
    """A clean environment: no venv, no PYTHONPATH, its own HOME, no usage reporting."""
    env = {k: os.environ[k] for k in PASSTHROUGH_ENV if k in os.environ}
    env.update(PATH=CHILD_PATH, HOME=str(home), SLAYER_USAGE_REPORTING="off", DO_NOT_TRACK="1")
    return env


def _leg_dir(root: Path, name: str) -> Path:
    path = root / name
    path.mkdir()
    return path


def _run(
    argv: list[str], *, check: str, leg: Path, env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run ``argv`` in ``leg`` with a clean environment (``env`` added); a failure to start or finish raises
    ``check``."""
    try:
        return subprocess.run(
            argv, cwd=leg, env={**_child_env(leg), **(env or {})}, capture_output=True, text=True,
            timeout=COMMAND_TIMEOUT, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise GateFailure(check, reason=f"{shlex.join(argv)}: {type(exc).__name__}: {exc}") from exc


def _error(result: subprocess.CompletedProcess[str]) -> str:
    lines = [line for line in (result.stderr + "\n" + result.stdout).splitlines() if line.strip()]
    return f"exit code {result.returncode}: {lines[-1].strip() if lines else 'no output'}"


def _wheel_version(wheel: Path) -> str:
    try:
        with zipfile.ZipFile(wheel) as zf:
            metadata = [n for n in zf.namelist() if n.count("/") == 1 and n.endswith(".dist-info/METADATA")]
            if len(metadata) != 1:
                raise GateFailure("provenance", reason=f"{wheel.name} has {len(metadata)} dist-info METADATA files")
            version = HeaderParser().parsestr(zf.read(metadata[0]).decode("utf-8"))["Version"]
    except (OSError, zipfile.BadZipFile) as exc:
        raise GateFailure("provenance", reason=f"cannot read {wheel}: {exc}") from exc
    if not version:
        raise GateFailure("provenance", reason=f"{wheel.name} metadata has no Version")
    return version


def _interpreter(slayer: Path) -> list[str]:
    """The entry point's interpreter: its shebang, or the target of the ``/bin/sh`` exec trampoline."""
    try:
        lines = slayer.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as exc:
        raise GateFailure("provenance", reason=f"cannot read {slayer}: {exc}") from exc
    if not lines or not lines[0].startswith("#!"):
        raise GateFailure("provenance", reason=f"{slayer} has no shebang")
    if lines[0] == "#!/bin/sh" and len(lines) > 1 and lines[1].startswith(TRAMPOLINE):
        return shlex.split(lines[1])[1:2]
    return shlex.split(lines[0][2:])


def check_provenance(
    opts: Options, *, leg: Path, slayer: Path | None = None, check: str = "provenance",
) -> ProbeResult:
    """The install (``slayer``, else ``opts.slayer``) reports the wheel's version and imports nothing from the
    checkout; a failure names ``check``."""
    slayer = slayer or opts.slayer
    expected = f"slayer {_wheel_version(opts.wheel)}"
    result = _run([str(slayer), "--version"], check=check, leg=leg)
    reported = result.stdout.strip()
    if result.returncode != 0 or reported != expected:
        raise GateFailure(check, reason=f"slayer --version printed {reported!r}, expected {expected!r}")
    probe = _run([*_interpreter(slayer), "-c", PROBE], check=check, leg=leg)
    if probe.returncode != 0:
        raise GateFailure(check, reason=f"the install's interpreter cannot import slayer: {_error(probe)}")
    try:
        found = ProbeResult.model_validate_json(probe.stdout)
    except ValidationError as exc:
        raise GateFailure(check, reason=f"unreadable probe output {probe.stdout[:200]!r}: {exc}") from exc
    for label, entry in [("package", found.package), *(("import path entry", p) for p in found.path)]:
        try:
            inside = Path(entry).resolve().is_relative_to(opts.checkout)
        except (OSError, ValueError) as exc:
            raise GateFailure(check, reason=f"{label} {entry!r} is not a usable path: {exc}") from exc
        if inside:
            raise GateFailure(check, reason=f"{label} {entry} lies inside the checkout {opts.checkout}")
    return found


def typed_failures(opts: Options, *, package: str) -> list[GateFailure]:
    """The wheel and the install at ``package`` (the probed ``slayer.__file__``) both carry the typing marker."""
    failures: list[GateFailure] = []
    try:
        with zipfile.ZipFile(opts.wheel) as zf:
            in_wheel = TYPED_MARKER in zf.namelist()
    except (OSError, zipfile.BadZipFile) as exc:
        failures.append(GateFailure(TYPED, reason=f"cannot read {opts.wheel}: {exc}"))
    else:
        if not in_wheel:
            failures.append(GateFailure(TYPED, reason=f"{opts.wheel.name} has no {TYPED_MARKER}"))
    marker = Path(package).parent / "py.typed"
    if not marker.is_file():
        failures.append(GateFailure(TYPED, reason=f"the installed package has no {marker}"))
    return failures


def readme_queries() -> list[DocQuery]:
    queries = load_page("README.md").checked_queries()
    if not queries:
        raise GateFailure("readme", reason="README.md yields no checked query")
    return queries


def rows_failure(text: str) -> str | None:
    """Why ``text`` is not a non-empty JSON row list, bare or in the ``data`` envelope; ``None`` when it is."""
    try:
        payload: Any = json.loads(text)
    except ValueError:
        return f"response is not JSON: {text[:200]!r}"
    rows = payload.get("data") if isinstance(payload, dict) else payload
    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        return f"response is not a JSON row list: {text[:200]!r}"
    return None if rows else "returned no rows"


def joins_failure(text: str) -> str | None:
    """Why ``text`` is not a dataset whose ``relationships_to`` has every required relationship; ``None`` when it is."""
    try:
        payload: Any = json.loads(text)
    except ValueError:
        return f"response is not JSON: {text[:200]!r}"
    joins = payload.get("relationships_to") if isinstance(payload, dict) else None
    if not isinstance(joins, list):
        return f"response has no relationships_to list: {text[:200]!r}"
    missing = [j for j in REQUIRED_JOINS if j not in joins]
    return f"orders does not join to {', '.join(missing)}" if missing else None


def cli_leg(opts: Options, queries: list[DocQuery], *, leg: Path) -> list[GateFailure]:
    slayer = str(opts.slayer)
    try:
        demo = _run([slayer, "datasources", "create", "demo", "--ingest"], check="cli demo", leg=leg)
        if demo.returncode != 0:
            return [GateFailure("cli demo", reason=_error(demo))]
    except GateFailure as failure:
        return [failure]
    failures: list[GateFailure] = []
    for q in queries:
        try:
            result = _run([slayer, "query", json.dumps(q.query), "--format", "json"], check="cli query", leg=leg)
        except GateFailure as failure:
            failures.append(failure)
            continue
        reason = _error(result) if result.returncode != 0 else rows_failure(result.stdout)
        if reason is not None:
            failures.append(GateFailure("cli query", reason=f"README.md:{q.line}: {reason}"))
    try:
        result = _run([slayer, "inspect", "orders", "--type", "dataset", "--format", "json"], check="cli joins", leg=leg)
    except GateFailure as failure:
        return [*failures, failure]
    reason = _error(result) if result.returncode != 0 else joins_failure(result.stdout)
    if reason is not None:
        failures.append(GateFailure("cli joins", reason=reason))
    return failures


def _tool_text(result: CallToolResult) -> str:
    """The single text content item of a successful tool result."""
    texts = [c.text for c in result.content if getattr(c, "type", None) == "text"]
    if result.is_error:
        raise ValueError(f"tool error: {texts[0] if texts else 'no detail'}")
    if len(result.content) != 1 or len(texts) != 1:
        raise ValueError(f"expected one text content item, got {len(result.content)} item(s)")
    return texts[0]


async def _call(session: ClientSession, opts: Options, *, tool: str, arguments: dict[str, Any]) -> str:
    result = await session.call_tool(tool, arguments, read_timeout_seconds=opts.mcp_call_timeout)
    return _tool_text(result)


async def mcp_leg(opts: Options, queries: list[DocQuery], *, leg: Path) -> list[GateFailure]:
    params = StdioServerParameters(command=str(opts.slayer), args=["mcp", "--demo"], env=_child_env(leg), cwd=leg)
    failures: list[GateFailure] = []
    started = False
    handshake_timed_out = False
    launched = time.monotonic()
    try:
        async with stdio_client(params) as (read, write), ClientSession(
            read, write, read_timeout_seconds=opts.mcp_start_timeout,
        ) as session:
            try:
                with anyio.fail_after(max(0.0, opts.mcp_handshake_limit - (time.monotonic() - launched))):
                    await session.initialize()
                    started = True
                    await session.list_tools()
            except TimeoutError:
                handshake_timed_out = True
            else:
                await _mcp_checks(session, opts, queries, failures=failures)
    except Exception as exc:  # noqa: BLE001 — any server lifecycle failure stops the leg
        if not handshake_timed_out:  # tearing down a hung server is no failure of its own
            failures.append(GateFailure("mcp transport" if started else "mcp start",
                                        reason=f"{type(exc).__name__}: {exc}"))
    if handshake_timed_out:
        failures.append(GateFailure(
            "mcp handshake", reason=f"initialize + tools/list took over {opts.mcp_handshake_limit:g}s",
        ))
    return failures


async def _mcp_checks(
    session: ClientSession, opts: Options, queries: list[DocQuery], *, failures: list[GateFailure],
) -> None:
    for q in queries:
        try:
            text = await _call(session, opts, tool="query", arguments={"query": q.query, "format": "json"})
            reason = rows_failure(text)
        except Exception as exc:  # noqa: BLE001 — any call failure is the check's failure
            reason = f"{type(exc).__name__}: {exc}"
        if reason is not None:
            failures.append(GateFailure("mcp query", reason=f"README.md:{q.line}: {reason}"))
    try:
        text = await _call(session, opts, tool="inspect",
                           arguments={"entity_type": "dataset", "reference": "orders", "format": "json"})
        reason = joins_failure(text)
    except Exception as exc:  # noqa: BLE001
        reason = f"{type(exc).__name__}: {exc}"
    if reason is not None:
        failures.append(GateFailure("mcp joins", reason=reason))


def base_compile_leg(opts: Options, *, leg: Path) -> list[GateFailure]:
    """On the install without extras, ``slayer compile`` prints SQL for each compile case on every Tier-1 dialect,
    every network connection refused."""
    slayer = str(opts.base_slayer or opts.slayer)
    guard = _leg_dir(leg, "no_network")
    (guard / "sitecustomize.py").write_text(NO_NETWORK, encoding="utf-8")
    failures: list[GateFailure] = []
    for dialect in sorted(min(d.ds_type_aliases) for d in tier1_dialects()):
        for kind, model, query in COMPILE_CASES:
            argv = [slayer, "compile", "--model", str(model), "--dialect", dialect, *query]
            try:
                result = _run(argv, check=BASE_COMPILE, leg=leg, env={"PYTHONPATH": str(guard)})
            except GateFailure as failure:
                failures.append(GateFailure(BASE_COMPILE, reason=f"{dialect}: {kind}: {failure.reason}"))
                continue
            if result.returncode != 0:
                failures.append(GateFailure(BASE_COMPILE, reason=f"{dialect}: {kind}: {_error(result)}"))
            elif not result.stdout.strip():
                failures.append(GateFailure(BASE_COMPILE, reason=f"{dialect}: {kind}: printed no SQL"))
    return failures


def _base_legs(opts: Options, *, workdir: Path) -> list[GateFailure]:
    if opts.base_slayer is None:
        return []
    try:
        check_provenance(opts, leg=_leg_dir(workdir, "base_provenance"), slayer=opts.base_slayer,
                         check="base provenance")
    except GateFailure as failure:
        return [failure]
    return base_compile_leg(opts, leg=_leg_dir(workdir, "base_compile"))


def run_gate(opts: Options, *, workdir: Path) -> list[GateFailure]:
    try:
        probe = check_provenance(opts, leg=_leg_dir(workdir, "provenance"))
    except GateFailure as failure:
        return [failure]
    typed = typed_failures(opts, package=probe.package)
    try:
        queries = readme_queries()
    except GateFailure as failure:
        return [*typed, failure]
    return [
        *typed,
        *cli_leg(opts, queries, leg=_leg_dir(workdir, "cli")),
        *asyncio.run(mcp_leg(opts, queries, leg=_leg_dir(workdir, "mcp"))),
        *_base_legs(opts, workdir=workdir),
    ]


def main(argv: list[str] | None = None) -> int:
    opts = _parse_args(argv)
    with tempfile.TemporaryDirectory(prefix="slayer-release-gate-") as tmp:
        failures = run_gate(opts, workdir=Path(tmp))
    for failure in failures:
        print(f"release gate: {failure.check}: {failure.reason}", file=sys.stderr)
    if failures:
        return 1
    print(f"Release gate passed for {opts.wheel.name}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
