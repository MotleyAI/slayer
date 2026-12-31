"""CLI entry point for SLayer."""

import argparse
import asyncio
import contextlib
import copy
import decimal
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import threading
import unicodedata
import warnings
from collections.abc import Callable, Coroutine, Generator, Sequence
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from types import FrameType
from typing import Any, ClassVar, Literal, NoReturn, TypedDict, TypeVar, cast
from urllib.parse import parse_qs, urlparse

import yaml
from pydantic import BaseModel, Field, ValidationError

from slayer import usage_reporting
from slayer import otel
from slayer.async_utils import run_sync
from slayer.api.query_runner import run_statement
from slayer.core.enums import Conformance, McpFlavor, McpToolset, ResultBinding, strict_choice
from slayer.mcp.texts import ABLATION_SWITCHES
from slayer.core.deprecation import (
    DeprecatedInputFutureWarning,
    deprecated_input,
    deprecations_ignored,
    warnings_on_one_line,
    unshown,
)
from slayer.core.document_text import parse_document_text
from slayer.core.errors import (
    MissingDriverError, OssieQueryError, SlayerError, UnresolvedEnvironmentVariableError, UntoldKindError,
)
from slayer.core.minting import mint
from slayer.core.markdown import link_targets
from slayer.core.models import DatasourceConfig, SlayerDataset, refuse_document_index_input
from slayer.core.format import encode_json, read_parameters
from slayer.core.ossie_conformance import NATIVE_OSSIE, STATEMENT_OSSIE
from slayer.core.recommend import render_recommendation_markdown
from slayer.core.time_points import host_clock
from slayer.core.vocabulary import ENTITY_KINDS, respelled_token
from slayer.core.warnings import DeprecatedInputWarning, SlayerWarning
from slayer.database.offline import (
    compile_targets, offline_datasource, offline_document, require_driver, require_driver_as_written,
)
from slayer.cube.converter import CubeToSlayerConverter
from slayer.cube.parser import parse_cube_project
from slayer.cube.report import CubeConversionIssue, CubeConversionResult, CubeIssueCategory
from slayer.dbt.converter import DbtToSlayerConverter
from slayer.dbt.parser import parse_dbt_project
from slayer.lookml.importer import LookmlImportResult, import_project as import_lookml_project, models_by_datasource
from slayer.lookml.importer import write_report as write_lookml_report
from slayer.lookml.resolver import resolve_project as resolve_lookml_project
from slayer.importers.physical import UndecidableIdentifierCaseError
from slayer.demo import (
    DEMO_NAME,
    DemoSetupError,
    build_jaffle_shop,
    ensure_demo_datasource,
    ingest_demo_datasets,
    resolve_demo_db_path,
)
from slayer.engine.cardinality.inference import CardinalityVerdict, RelationshipCardinalityReport
from slayer.live_schema.schema_scope import split_spelling_list
from slayer.live_schema import ingestion as engine_ingestion
from slayer.live_schema.ingestion import (
    _empty_ingest_message,
    _ingest_result_is_empty,
    print_ingest_result,
)
from slayer.engine.cardinality.relationship_safety import RelationshipSafetyFinding, audit_relationship_safety
from slayer.facade.bind import is_loopback
from slayer.flight.cli import add_flight_serve_subparser, run_flight_serve
from slayer.engine.profiling import (
    refresh_all_table_backed_sampled,
    refresh_table_backed_dataset_sampled,
)
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.engine.slayer_sql import dataset_input, statement_queries
from slayer.live_schema.schema_drift import (
    REPORT_ONLY_FINDINGS,
    CompleteMemberFinding,
    DriftReportEntry,
    EditDatasetDelete,
    IdempotentIngestResult,
    NarrowedAccessFinding,
    RetypeFinding,
    SourceNotCheckedFinding,
    UntypedFinding,
)
from slayer.inspect.service import KIND_HINT, VALID_ENTITY_TYPES, InspectService
from slayer.memories.service import MemoryService
from slayer.osi.exporter import OsiExportError, export_ontology, export_ontology_mapping, export_osi
from slayer.osi.importer import OsiImportResult, import_osi
from slayer.ontology.documents import document_name
from slayer.ontology.findings import OntologyFinding
from slayer.live_schema.range_key_check import RangeKeyFinding
from slayer.osi.yaml_writer import dump_yaml
from slayer.storage.yaml_storage import YAMLStorage
from slayer.pg_facade.cli import add_pg_serve_subparser
from slayer.pg_facade.server import run_pg_serve
from slayer.memories.help_rows import help_links, stored_help_rows, without_help_rows
from slayer.search.service import SearchService, cypher_filter_deprecation
from slayer.storage import migrations as _mig
from slayer.storage.base import StorageBackend, default_storage_path, resolve_storage, storage_base_dir
from slayer.storage.document_loading import DocumentLoadFailures
from slayer.storage.upgrade import upgrade_store
from slayer.live_schema.type_refinement import (
    has_refineable_fields,
    has_sqlite_widenable_fields,
    refine_dict_with_live_schema,
)
from slayer.usage_reporting import control as usage_reporting_control
from slayer.otel import control as otel_control

_DATASOURCE_NAME_HELP = "Datasource name"
_FORMAT_HELP = "Output format (default: text)."
_ABORTED = "Aborted; storage unchanged."
_JSON_SUFFIX = ".json"
_HIDDEN_SUFFIX = " [hidden]"
_JSON_OR_FILE = "JSON|@file"
_STORAGE_HELP = (
    "Storage path: directory for YAML storage, or .db/.sqlite file for SQLite storage "
    "(default: $SLAYER_STORAGE, else the platform data directory)"
)
_INGEST_ON_STARTUP_HELP = (
    "Ingest every datasource when the server starts (env: SLAYER_INGEST_ON_STARTUP). "
    "New tables and columns become datasets and fields, and your edits stay. "
    "A datasource that fails is reported, and the server starts anyway. See docs/concepts/ingestion.md."
)
_ALWAYS_LOAD_QUERY_HELP = (
    "Keep the MCP query tool always loaded in Claude Code, so the agent never has to find it "
    "through tool search (env: SLAYER_MCP_ALWAYS_LOAD_QUERY)."
)


_READ_ONLY_STORAGE_HELP = (
    "Serve the --storage store without changing it (env: SLAYER_READ_ONLY_STORAGE). "
    "Tools and routes that write are hidden. Your databases are read-only either way. "
    "Refused with --demo or --ingest-on-startup."
)


_FLAVOR_ENV = "SLAYER_MCP_FLAVOR"
_TOOLSET_ENV = "SLAYER_MCP_TOOLSET"
_FLAVOR_HELP = (
    "The query language the MCP query tool takes: json (default; a statement is also accepted) or sql (statements "
    f"only) (env: {_FLAVOR_ENV})."
)
_TOOLSET_HELP = (
    "The MCP tools served: all (default) or query, the tools for answering questions "
    f"(env: {_TOOLSET_ENV})."
)


def _env_flag(name: str) -> bool:
    """Whether env var ``name`` is ``1`` / ``true`` / ``yes`` (case- and whitespace-insensitive)."""
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes"}


def _flavor(value: str) -> McpFlavor:
    return strict_choice(McpFlavor, value.strip().lower(), name="flavor")


def _toolset(value: str) -> McpToolset:
    return strict_choice(McpToolset, value.strip().lower(), name="toolset")


def _choice_arg(parse: Callable[[str], Any]) -> Callable[[str], Any]:
    """``parse`` as an argparse ``type``: a refusal is a usage error carrying its message."""
    def typed(value: str) -> Any:
        try:
            return parse(value)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(str(exc)) from None

    return typed


def _env_choice(parse: Callable[[str], Any], name: str, default: Any) -> Any:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return parse(raw)
    except ValueError as exc:
        _fail(f"{name}: {exc}")


class ToolConfig(TypedDict):
    always_load_query: bool
    read_only_storage: bool
    flavor: McpFlavor
    toolset: McpToolset
    function_names: bool | None
    capability_list: bool | None


class _ServerFlags(ToolConfig):
    ingest_on_startup: bool


def add_tool_config_args(parser: argparse.ArgumentParser) -> None:
    """Register the flags that change the MCP tool surface."""
    parser.add_argument("--always-load-query", action="store_true", help=_ALWAYS_LOAD_QUERY_HELP)
    parser.add_argument("--read-only-storage", action="store_true", help=_READ_ONLY_STORAGE_HELP)
    parser.add_argument("--flavor", type=_choice_arg(_flavor), default=None, metavar="{json,sql}",
                        help=_FLAVOR_HELP)
    parser.add_argument("--toolset", type=_choice_arg(_toolset), default=None, metavar="{all,query}",
                        help=_TOOLSET_HELP)
    parser.add_argument("--function-names", action=argparse.BooleanOptionalAction, default=None,
                        help="sql flavour only: list the function names on the `sql` argument (default off).")
    parser.add_argument("--capability-list", action=argparse.BooleanOptionalAction, default=None,
                        help="sql flavour only: add the capability list to the server instructions (default on).")


def tool_config(args: argparse.Namespace) -> ToolConfig:
    """``create_mcp_server``'s tool-config keyword arguments, each from its CLI flag or env var; an ablation switch
    outside the sql flavour fails."""
    config: ToolConfig = {
        "always_load_query": getattr(args, "always_load_query", False) or _env_flag("SLAYER_MCP_ALWAYS_LOAD_QUERY"),
        "read_only_storage": getattr(args, "read_only_storage", False) or _env_flag("SLAYER_READ_ONLY_STORAGE"),
        "flavor": getattr(args, "flavor", None) or _env_choice(_flavor, _FLAVOR_ENV, McpFlavor.JSON),
        "toolset": getattr(args, "toolset", None) or _env_choice(_toolset, _TOOLSET_ENV, McpToolset.ALL),
        "function_names": getattr(args, "function_names", None),
        "capability_list": getattr(args, "capability_list", None),
    }
    switches = {"function_names": config["function_names"], "capability_list": config["capability_list"]}
    given = [ABLATION_SWITCHES[name] for name, value in switches.items() if value is not None]
    if given and config["flavor"] is not McpFlavor.SQL:
        _fail(f"{', '.join(given)}: an ablation switch of --flavor sql only.")
    return config


def _server_flags(args) -> _ServerFlags:
    """``ingest_on_startup`` and the tool config, each from its CLI flag or env var."""
    return _ServerFlags(
        ingest_on_startup=getattr(args, "ingest_on_startup", False) or _env_flag("SLAYER_INGEST_ON_STARTUP"),
        **tool_config(args),
    )


def _server_storage(args, flags: _ServerFlags) -> StorageBackend:
    """The server's store; under read-only storage a startup write is refused before any store opens."""
    if not flags["read_only_storage"]:
        return _resolve_storage(args)
    if getattr(args, "demo", False):
        _fail("--read-only-storage cannot be combined with --demo, which writes to the store.")
    if flags["ingest_on_startup"]:
        _fail("--read-only-storage cannot be combined with --ingest-on-startup, which writes to the store.")
    storage = resolve_storage(_storage_path(args), read_only=True)
    usage_reporting.observe_storage(storage)
    return storage


class RefreshSamplesResult(BaseModel):
    """Result envelope for ``slayer datasources refresh-samples``. ``errors``
    accumulates per-field profile / persist failures (best-effort);
    ``unresolved_datasets`` lists any user-specified ``--dataset`` names
    that didn't resolve in the requested scope — those are reported as
    a hard error so typos fail fast."""

    errors: list[str] = Field(default_factory=list)
    unresolved_datasets: list[str] = Field(default_factory=list)


class _RefreshSamplesArgs(argparse.Namespace):
    """Parsed ``slayer datasources refresh-samples`` arguments."""

    data_source: str | None
    datasets: list[str] | None


class _ExportOsiArgs(argparse.Namespace):
    """Parsed ``slayer export-osi`` arguments."""

    datasource: str | None
    ontology: str | None
    mapping: str | None
    datasets: list[str] | None
    out: str
    no_extensions: bool
    layout: str


def _add_storage_arg(parser):
    """Add the --storage flag to a parser."""
    parser.add_argument("--storage", default=None, help=_STORAGE_HELP)


def _add_document_commands(subparsers, *, command: str, kind: str, per_datasource: bool, epilog: str) -> None:
    """The ``list|show|create|replace|delete`` group of Ossie ontology or mapping documents."""
    parser = subparsers.add_parser(command, help=f"Manage Ossie {kind} documents", epilog=epilog,
                                   formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="document_command")
    commands = {
        "list": sub.add_parser("list", help=f"List stored {kind} documents"),
        "show": sub.add_parser("show", help=f"Print a stored {kind}'s text"),
        "create": sub.add_parser("create", help=f"Store a {kind} document under its own name"),
        "replace": sub.add_parser("replace", help=f"Replace a stored {kind}"),
        "delete": sub.add_parser("delete", help=f"Delete a stored {kind}"),
    }
    for name in ("show", "replace", "delete"):
        commands[name].add_argument("name", help=f"The {kind}'s name")
    for name in ("create", "replace"):
        commands[name].add_argument("file", help=f"The {kind} document (YAML or JSON)")
    commands["delete"].add_argument("--yes", action="store_true", help="Skip the confirmation prompt")
    for name, parser_ in commands.items():
        if per_datasource:
            parser_.add_argument("--datasource", required=name != "list", default=None,
                                 help="The datasource the mapping belongs to" + (" (list: only its)" if name == "list"
                                                                                  else ""))
        _add_storage_arg(parser_)


def _storage_path(args) -> str:
    """The storage location, resolved once per command: --storage, then ``default_storage_path``."""
    resolved = getattr(args, "_resolved_storage_path", None)
    if resolved is None:
        resolved = args.storage or default_storage_path()
        args._resolved_storage_path = resolved
    return resolved


def _resolve_storage(args) -> StorageBackend:
    """Resolve storage backend from the --storage flag."""
    storage = resolve_storage(_storage_path(args))
    usage_reporting.observe_storage(storage)
    return storage


def _assign_usage_tokens(parser: argparse.ArgumentParser, path: tuple[str, ...] = ()) -> None:
    """Give every leaf command except ``slayer usage-reporting …`` a fixed usage token: its subcommand path."""
    groups = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    for group in groups:
        for name, sub in group.choices.items():
            if (*path, name) != ("usage-reporting",):
                _assign_usage_tokens(sub, (*path, name))
    if path and not groups:
        parser.set_defaults(usage_token=".".join(path))


def _add_debug_flags(parser: argparse.ArgumentParser, *, root: bool = True) -> None:
    """``--debug`` on every (sub)command; below the root it never resets a root-level ``--debug``."""
    parser.add_argument(
        "--debug", action="store_true", default=False if root else argparse.SUPPRESS,
        help="Show the full traceback when the command fails",
    )
    for group in (a for a in parser._actions if isinstance(a, argparse._SubParsersAction)):
        for sub in group.choices.values():
            _add_debug_flags(sub, root=False)


def _one_line(text: str) -> str:
    return " ".join(line.strip() for line in text.splitlines() if line.strip())


def _escaped(text: str) -> str:
    """``text`` with control characters escaped as in a JSON string, so it stays on one line."""
    return json.dumps(text, ensure_ascii=False)[1:-1]


_MAX_VALIDATION_FIELDS = 10


def _validation_error_line(exc: ValidationError) -> str:
    """``Error: <n> validation error(s) for <model>: <loc>: <reason>; …`` — never the rejected values."""
    errors = exc.errors(include_input=False, include_url=False, include_context=False)
    fields = [
        ".".join(_escaped(str(part)) for part in err["loc"]) + ": " + _one_line(err["msg"]) if err["loc"]
        else _one_line(err["msg"])
        for err in errors[:_MAX_VALIDATION_FIELDS]
    ]
    if len(errors) > _MAX_VALIDATION_FIELDS:
        fields.append(f"…and {len(errors) - _MAX_VALIDATION_FIELDS} more")
    noun = "error" if len(errors) == 1 else "errors"
    return f"Error: {len(errors)} validation {noun} for {exc.title}: " + "; ".join(fields)


def _error_line(exc: Exception) -> str:
    """One stderr line: a strict refusal as its own message, a validation error's fields, a SLayer error's message
    after ``Error:``, else class + message + the ``--debug`` hint."""
    if isinstance(exc, _RenderedFailure):
        return str(exc)
    if isinstance(exc, OssieQueryError):
        return _one_line(str(exc))
    if isinstance(exc, ValidationError):
        return _validation_error_line(exc)
    if isinstance(exc, SlayerError):
        return "Error: " + _one_line(str(exc))
    first = next((line.strip() for line in str(exc).splitlines() if line.strip()), "")
    detail = f"{type(exc).__name__}: {first}" if first else type(exc).__name__
    return f"Error: {detail} (rerun with --debug for the traceback)"


class _CommandFailed(SlayerError):
    """A command's own failure; raised inside an ``except``, it chains the cause for ``--debug``."""


def _fail(message: str) -> NoReturn:
    """Fail the command: the error door prints ``Error: <message>`` on one stderr line and exits 1."""
    raise _CommandFailed(message)


_OLD_COMMANDS = {"models": "datasets", "validate-models": "validate-datasets",
                 "recommend-root-model": "recommend-population"}
_OLD_FLAGS = {"--model": "--dataset", "--models": "--datasets", "--include-hidden-models": "--include-hidden-datasets"}


def _respelled_argv(argv: Sequence[str]) -> list[str]:
    """``argv`` with its pre-2.0 command, flags and ``inspect --type`` kinds respelled, one deprecation each."""
    reported: list[DeprecatedInputWarning] = []
    out = list(argv)
    command_at = next((i for i, token in enumerate(out) if not token.startswith("-")), None)
    if command_at is not None:
        out[command_at] = respelled_token(out[command_at], _OLD_COMMANDS, reported)
    if command_at is not None and out[command_at] == "compile":
        return out  # a 2.x command: its --model is its own
    inspecting = command_at is not None and out[command_at] == "inspect"
    end = out.index("--") if "--" in out else len(out)
    for i in range(end):
        flag, eq, value = out[i].partition("=")
        flag = respelled_token(flag, _OLD_FLAGS, reported) if flag.startswith("--") else flag
        if inspecting and flag == "--type":
            if eq:
                value = respelled_token(value, ENTITY_KINDS, reported)
            elif i + 1 < end:
                out[i + 1] = respelled_token(out[i + 1], ENTITY_KINDS, reported)
        out[i] = f"{flag}{eq}{value}"
    return out


def main():
    parser = _build_parser()
    _assign_usage_tokens(parser)
    _add_debug_flags(parser)
    with warnings_on_one_line():
        args = parser.parse_args(_respelled_argv(sys.argv[1:]))
        token = getattr(args, "usage_token", None)
        guard = _TerminationGuard(token=token) if args.command in _SERVER_COMMANDS else None
        try:
            if args.command == "query":
                _check_query_forms(args)  # a misused command is refused, like a parse error, before it is counted
            elif args.command == "compile":
                _check_compile_forms(args)
            _run_command(parser, args, token=token, guard=guard)
        except Exception as exc:
            if args.debug:
                raise
            print(_error_line(exc), file=sys.stderr)
            sys.exit(1)
        finally:
            if guard is not None:
                guard.restore()


def _run_command(
    parser: argparse.ArgumentParser, args, *, token: str | None, guard: "_TerminationGuard | None",
) -> None:
    host_clock()  # Validates SLAYER_NOW before any command's side effects.
    if args.command == "usage-reporting":
        _run_usage_reporting(args)
        return
    if token is not None:
        usage_reporting.start()
        if args.command != "otel":  # the otel diagnostics report on OTel and must not start it
            otel.start()
    try:
        with usage_reporting.counting(surface="cli", token=token):
            _guarded_dispatch(parser, args, guard=guard)
    finally:
        usage_reporting.flush()
        otel.shutdown()
    if guard is not None:
        guard.finish()


_SIGNAL_POLL_SECONDS = 0.1


class _TerminationGuard:
    """SIGTERM / SIGINT handling for a server command, through phases before → running → closing → after."""

    active: ClassVar["_TerminationGuard | None"] = None  # the guard whose handlers are installed

    def __init__(self, *, token: str | None) -> None:
        self.phase: Literal["before", "running", "closing", "after"] = "before"
        self.signum: int | None = None
        self.signalled = threading.Event()
        self.forcing = False
        self.abandoned = False  # the command worker was left running on a signal
        self.lock = threading.Lock()
        self.stop: Callable[[], object] | None = None  # the running server's stop
        self.token = token
        self.prior: dict[int, Callable[[int, FrameType | None], Any]] = {}
        self.replaced: dict[int, Callable[[int, FrameType | None], Any] | int | signal.Handlers] = {}
        for signum in (signal.SIGTERM, signal.SIGINT):
            previous = signal.getsignal(signum)
            if previous is signal.SIG_IGN or previous is None:
                continue
            self.replaced[signum] = previous
            if callable(previous) and previous is not signal.default_int_handler:
                self.prior[signum] = previous
            signal.signal(signum, self._handle)
        _TerminationGuard.active = self

    def _handle(self, signum: int, frame: FrameType | None) -> None:
        if self.forcing:
            os._exit(128 + signum)
        if self.signum is not None:
            if self.phase != "closing":
                self._force(signum)
            return
        self.signum = signum
        prior = self.prior.get(signum)
        if prior is not None:
            with contextlib.suppress(BaseException):  # a failing prior handler must not skip spool or exit
                prior(signum, frame)
        self.signalled.set()

    def _force(self, signum: int) -> NoReturn:
        self.forcing = True
        if self.phase in ("before", "running"):
            usage_reporting.record(surface="cli", token=self.token)
        _exit_now(128 + signum)

    def register(self, stop: Callable[[], object] | None) -> bool:
        """Register a server's ``stop``; False if a signal already arrived, so the server must not start."""
        with self.lock:
            if self.signum is not None:
                return False
            self.stop = stop
            return True

    def unregister(self) -> None:
        with self.lock:
            self.stop = None

    def run(self, command: Callable[[], None]) -> None:
        """Run ``command`` in a worker the main thread waits on; a signal stops its server or abandons it."""
        self.phase = "running"
        failure: list[BaseException] = []
        began = threading.Event()
        done = threading.Event()

        def target() -> None:
            try:
                if self.signum is None:  # a signal can land during ``start()``
                    began.set()
                    command()
            except BaseException as exc:  # noqa: BLE001  # NOSONAR(S5754) — re-raised on the main thread
                failure.append(exc)
            finally:
                done.set()

        if self.signum is not None:
            return
        threading.Thread(target=target, name="slayer-command", daemon=True).start()
        _wait_for(done, interrupt=self.signalled)
        if self.signum is not None:
            _wait_for(done, interrupt=began)  # a worker that skipped the command ends at once
            with self.lock:
                stop = self.stop
            if not done.is_set():
                if _stop_server(stop):  # a failed stop may never release the worker
                    _wait_for(done)
                else:
                    self.abandoned = True
            return
        if failure:
            raise failure[0]

    def close(self) -> None:
        self.phase = "closing"

    def finish(self) -> None:
        """Turn a normal end into exit 128 + signal number if a signal arrived."""
        self.phase = "after"
        if self.signum is None:
            self.restore()  # later signals go to the original handlers; re-check one that came first
            if self.signum is None:
                return
            for signum in self.replaced:  # it raced the restore: keep forcing on further signals
                signal.signal(signum, self._handle)
        if self.abandoned:  # interpreter teardown with a live daemon worker is unsafe
            self.forcing = True
            _exit_now(128 + self.signum)
        sys.exit(128 + self.signum)

    def restore(self) -> None:
        """Put back the handlers this guard replaced."""
        for signum, handler in self.replaced.items():
            signal.signal(signum, handler)
        if _TerminationGuard.active is self:
            _TerminationGuard.active = None


def _guarded_dispatch(parser: argparse.ArgumentParser, args, *, guard: _TerminationGuard | None) -> None:
    if guard is None:
        _dispatch(parser, args)
        return
    try:
        guard.run(lambda: _dispatch(parser, args))
    finally:
        guard.close()


def _exit_now(code: int) -> NoReturn:
    """Spool, wait (bounded) for an in-flight send, then exit without interpreter teardown."""
    usage_reporting.flush()
    usage_reporting.shutdown()
    for stream in (sys.stdout, sys.stderr):
        with contextlib.suppress(Exception):
            stream.flush()
    os._exit(code)


def _serve_until_terminated(*, run: Callable[[], object], stop: Callable[[], object] | None) -> None:
    """Run a server's blocking ``run`` with ``stop`` registered for a termination signal; none starts after one."""
    guard = _TerminationGuard.active
    if guard is None:
        run()
        return
    if not guard.register(stop):
        return
    try:
        run()
    finally:
        guard.unregister()


def _stop_server(stop: Callable[[], object] | None) -> bool:
    """Run ``stop`` in its own thread and wait for it; whether it returned normally."""
    if stop is None:
        return False
    stopped = threading.Event()
    done = threading.Event()

    def stopping() -> None:
        try:
            stop()
        except BaseException as exc:  # noqa: BLE001  # NOSONAR(S5754) — the signal still decides the exit
            print(f"slayer: server stop failed: {exc!r}", file=sys.stderr)  # no traceback on a signal stop
        else:
            stopped.set()
        finally:
            done.set()

    threading.Thread(target=stopping, name="slayer-server-stop", daemon=True).start()
    _wait_for(done)
    return stopped.is_set()


def _wait_for(done: threading.Event, *, interrupt: threading.Event | None = None) -> None:
    """Wait for ``done`` or ``interrupt``, waking periodically so a signal another thread took gets handled."""
    while not done.is_set() and not (interrupt is not None and interrupt.is_set()):
        done.wait(_SIGNAL_POLL_SECONDS)


class _VersionAction(argparse.Action):
    """``--version``: the package metadata is read only when asked, so its absence breaks no other command."""

    def __init__(self, option_strings: list[str], dest: str = argparse.SUPPRESS, **kwargs: Any) -> None:
        super().__init__(option_strings=option_strings, dest=dest, default=argparse.SUPPRESS, nargs=0,
                         help="Show the version and exit.", **kwargs)

    def __call__(self, parser: argparse.ArgumentParser, namespace: argparse.Namespace,
                 values: Any, option_string: str | None = None) -> None:
        try:
            installed = version("motley-slayer")
        except PackageNotFoundError:
            installed = "unknown"
        print(f"slayer {installed}")
        parser.exit()


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        value = 0
    if value <= 0:
        raise argparse.ArgumentTypeError(f"{text!r} is not a positive integer")
    return value


def _add_eval_parser(subparsers) -> None:
    """``slayer eval``: questions with graded answers, answered by coding agents over SLayer's MCP tools."""
    parser = subparsers.add_parser(
        "eval",
        help="Run agent evals: questions with graded answers, answered by coding agents over SLayer's tools",
        description="Run the evals of the given files: each case's question is put to each agent, which answers it "
                    "with a read-only SLayer MCP server; the answer is graded. See docs/concepts/evals.md.",
        epilog="""\
examples:
  slayer eval evals.yaml --storage slayer.db
  slayer eval agents.yaml evals.yaml --select 'revenue*' --agents claude
  slayer eval evals.yaml --concurrency 2 --output trials.jsonl
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("files", nargs="+", metavar="FILE", help="Eval files (YAML) declaring agents and evals")
    parser.add_argument("--select", nargs="+", default=None, metavar="SELECTOR",
                        help="Evals or eval.case names to run, globs allowed (default: all)")
    parser.add_argument("--agents", default=None, metavar="NAMES",
                        help="Comma-separated agent names: run each selected eval with only these of its agents")
    parser.add_argument("--concurrency", type=_positive_int, default=4, help="Trials run at once (default: 4)")
    parser.add_argument("--output", default="eval_trials.jsonl",
                        help="The JSON Lines file of trial records, emptied first (default: eval_trials.jsonl)")
    _add_storage_arg(parser)


def _run_eval(args) -> None:
    try:
        from slayer.evals.declaration import DeclarationProblems  # ALLOW(import-not-top): optional evals extra — slayer/cli.py loads on every command
        from slayer.evals.runner import run_evals  # ALLOW(import-not-top): optional evals extra — slayer/cli.py loads on every command
    except ImportError as exc:
        if (exc.name or "").partition(".")[0] not in ("acp", "litellm"):
            raise
        _fail("slayer eval needs the evals extra: pip install 'motley-slayer[evals]'")
    agents = None if args.agents is None else [a.strip() for a in args.agents.split(",") if a.strip()]
    try:
        code = run_sync(run_evals(
            files=[Path(f) for f in args.files], storage=os.path.abspath(_storage_path(args)),
            selectors=args.select, agents=agents, concurrency=args.concurrency, output=Path(args.output),
        ))
    except DeclarationProblems as exc:
        for problem in exc.problems:
            print(f"Error: {_one_line(str(problem))}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        print(f"Interrupted; the finished trials are in {args.output}", file=sys.stderr)
        sys.exit(130)
    if code:
        sys.exit(code)


def _add_compile_parser(subparsers) -> None:
    """``slayer compile``: Ossie models and one query to SQL, with no store and no connection."""
    parser = subparsers.add_parser(
        "compile",
        help="Compile a query over Ossie models to SQL, with no store and no connection",
        description="Print a query's SQL for a Tier-1 database from Ossie models alone: no store, no connection, "
                    "no driver. See docs/interfaces/compile.md.",
        epilog="""\
examples:
  # A Layer 3 query, as Snowflake SQL
  slayer compile --model retail.ossie.yaml --dialect snowflake \\
      --json '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}' --conformance ossie

  # A Layer 2 statement, as BigQuery SQL
  slayer compile --model scott.ossie.yaml --dialect bigquery \\
      --sql 'SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno'

  # Straight from PyPI, nothing installed
  uvx --from motley-slayer slayer compile --model retail.ossie.yaml --dialect duckdb --json @query.json
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--model", action="append", required=True, metavar="FILE|-",
                        help="An Ossie semantic-model document (YAML or JSON), or - for standard input, which may hold "
                             "several YAML documents separated by --- (repeatable)")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--dialect", choices=compile_targets(), metavar="TYPE",
                        help="The Tier-1 database to compile for, by its datasource type or an alias")
    target.add_argument("--datasource", metavar="FILE",
                        help="A datasource document (YAML or JSON) of a Tier-1 type: its SQL settings apply")
    query = parser.add_mutually_exclusive_group(required=True)
    query.add_argument("--json", metavar="QUERY|@file|-", help="A JSON query (Ossie Layer 3 or native)")
    query.add_argument("--sql", metavar="STATEMENT|@file|-", help="A SLayer SQL statement (Ossie Layer 2 or native)")
    parser.add_argument("--connect", action="store_true",
                        help="With --datasource: read its database as slayer query --dry-run does (needs its driver)")
    parser.add_argument("--conformance", choices=[c.value for c in Conformance], default=Conformance.SLAYER.value,
                        help="slayer (default) or ossie: accept only Ossie queries, with Ossie's error codes")
    parser.add_argument("--result-binding", choices=[b.value for b in ResultBinding], default=None,
                        help="With --json under ossie: json (default) or sql (names may repeat)")
    parser.add_argument("--parameters", default=None, metavar=_JSON_OR_FILE,
                        help="With --sql: a JSON array of the values of its positional placeholders")
    parser.add_argument("--variables", action="append", default=None, metavar="KEY=VALUE",
                        help="Set a runtime variable (repeatable)")
    parser.add_argument("--variables-json", default=None,
                        help="Set runtime variables from a JSON object string. Mutually exclusive with --variables.")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="slayer",
        description="SLayer — a lightweight semantic layer for AI agents",
        epilog="""\
common workflows:
  # 1. Create a datasource config, ingest datasets, start the server
  slayer ingest --datasource my_postgres
  slayer serve

  # 2. Query from the command line
  slayer query '{"population": "orders", "metrics": ["count(orders.*)"]}'

  # 3. Start the MCP server for AI agents
  slayer mcp

  # 4. Use SQLite storage instead of YAML files
  slayer serve --storage slayer.db
  slayer ingest --datasource my_pg --storage slayer.db

conceptual help:
  # SLayer's concepts ship as help topics — list and read them with inspect:
  slayer inspect --type help
  slayer inspect help:intro --type help
  slayer search --question "how do transforms work" --kind help

docs: https://docs.motley.ai/slayer/
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action=_VersionAction)
    subparsers = parser.add_subparsers(dest="command")

    # ── serve ─────────────────────────────────────────────────────────
    serve_parser = subparsers.add_parser(
        "serve",
        help="Start the REST API server",
        epilog="""\
examples:
  slayer serve
  slayer serve --port 8080 --storage ./my_data
  slayer serve --storage slayer.db

  # Let other machines connect (the server has no sign-in)
  slayer serve --host 0.0.0.0

  # Instant demo: add the Jaffle Shop demo database, then serve
  slayer serve --demo
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    serve_parser.add_argument(
        "--host", default="127.0.0.1",
        help="Bind address (default: 127.0.0.1, this machine only). "
             "Pass 0.0.0.0 or a private address to let other machines connect.",
    )
    serve_parser.add_argument("--port", type=int, default=5143, help="Port number (default: 5143)")
    serve_parser.add_argument(
        "--demo",
        action="store_true",
        help="Add the Jaffle Shop demo database and its datasets before serving. An existing demo database is reused.",
    )
    serve_parser.add_argument(
        "--ingest-on-startup",
        action="store_true",
        help=_INGEST_ON_STARTUP_HELP,
    )
    add_tool_config_args(serve_parser)
    serve_parser.add_argument(
        "--graphiql", action="store_true",
        help="Also serve the GraphiQL page at GET /graphql.",
    )
    _add_storage_arg(serve_parser)

    # ── flight-serve ──────────────────────────────────────────────────
    # Arrow Flight SQL endpoint.
    add_flight_serve_subparser(subparsers)
    # Storage flag is shared with the rest of the subcommands.
    flight_parser = subparsers._name_parser_map["flight-serve"]
    _add_storage_arg(flight_parser)

    # ── pg-serve ──────────────────────────────────────────────────────
    # Postgres wire-protocol endpoint, BI-tool compatible.
    add_pg_serve_subparser(subparsers)
    pg_parser = subparsers._name_parser_map["pg-serve"]
    _add_storage_arg(pg_parser)

    # ── mcp ───────────────────────────────────────────────────────────
    mcp_parser = subparsers.add_parser(
        "mcp",
        help="Start the MCP server (stdio transport for AI agents)",
        epilog="""\
examples:
  slayer mcp
  slayer mcp --storage slayer.db

  # Add to Claude Code:
  claude mcp add slayer -- slayer mcp --storage ./slayer_data

  # Instant demo: add the Jaffle Shop demo database, then serve over MCP
  slayer mcp --demo
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    mcp_parser.add_argument(
        "--demo",
        action="store_true",
        help="Add the Jaffle Shop demo database and its datasets before serving. An existing demo database is reused.",
    )
    mcp_parser.add_argument(
        "--ingest-on-startup",
        action="store_true",
        help=_INGEST_ON_STARTUP_HELP,
    )
    add_tool_config_args(mcp_parser)
    _add_storage_arg(mcp_parser)

    # ── query ─────────────────────────────────────────────────────────
    query_parser = subparsers.add_parser(
        "query",
        help="Execute a query from JSON",
        epilog="""\
examples:
  # Inline JSON
  slayer query '{"population": "orders", "metrics": ["count(orders.*)"]}'

  # From a file
  slayer query @query.json

  # Preview SQL without executing
  slayer query '{"population": "orders", "metrics": ["count(orders.*)"]}' --dry-run

  # Show execution plan
  slayer query @query.json --explain

  # Output as JSON
  slayer query @query.json --format json

  # Run a saved query by name, refined with an extra dimension
  slayer query monthly_revenue --refine '{"dimensions": ["orders.status"]}'

  # Accept only a standard Ossie query, with Ossie's error codes
  slayer query --json '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}' --conformance ossie

  # Run a SLayer SQL statement, with a value for its $1
  slayer query --sql 'SELECT status, COUNT(*) AS orders FROM jaffle_shop.orders WHERE status = $1 GROUP BY status' --parameters '["completed"]'

  # A statement from a file, or from standard input
  slayer query --sql @statement.sql
  cat statement.sql | slayer query --sql -
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    query_parser.add_argument(
        "query_json",
        nargs="?",
        default=None,
        help=(
            "A query as JSON (e.g. '{\"population\": ...}'), @file.json to read "
            "one from a file, or the name of a saved query to run it. Omit it with --json or --sql."
        ),
    )
    query_parser.add_argument(
        "--json",
        default=None,
        metavar="QUERY|@file|-",
        help="A JSON query instead of the positional one: its text, @file, or - for standard input.",
    )
    query_parser.add_argument(
        "--sql",
        default=None,
        metavar="STATEMENT|@file|-",
        help="Run a SLayer SQL statement instead of a JSON query: the statement, @file, or - to read standard input.",
    )
    query_parser.add_argument(
        "--parameters",
        default=None,
        metavar=_JSON_OR_FILE,
        help=('With --sql: the values for the statement\'s $1, $2, … or ? placeholders, as a JSON array. '
              'To send a date, time, timestamp, timestamptz or decimal, give {"type": "date", "value": "2024-01-31"}.'),
    )
    query_parser.add_argument(
        "--data-source",
        default=None,
        help="With --sql: the datasource whose tables the statement reads.",
    )
    _add_storage_arg(query_parser)
    query_parser.add_argument(
        "--format",
        choices=["json", "table", "box"],
        default="table",
        help="Output format (default: table). box draws an aligned table; --explain ignores it",
    )
    query_parser.add_argument(
        "--formatted",
        action="store_true",
        help="Show each number in its column's display format (e.g. $193.65K), in JSON output as a string",
    )
    query_parser.add_argument("--dry-run", action="store_true", help="Generate SQL without executing")
    query_parser.add_argument("--explain", action="store_true", help="Run the database's EXPLAIN on the query")
    query_parser.add_argument(
        "--conformance",
        choices=[*(c.value for c in Conformance), NATIVE_OSSIE, STATEMENT_OSSIE],
        default=Conformance.SLAYER.value,
        help=("slayer (default) or ossie. ossie accepts only standard Ossie queries and SQL, and returns Ossie's error "
              f"codes and column names. {NATIVE_OSSIE} and {STATEMENT_OSSIE} are old names for ossie."),
    )
    query_parser.add_argument(
        "--result-binding",
        choices=[b.value for b in ResultBinding],
        default=None,
        help=("With --conformance ossie and a JSON query: json (default) names each column by its full name, sql names "
              "it as SQL does, so two columns can share a name"),
    )
    query_parser.add_argument(
        "--refine",
        default=None,
        metavar=_JSON_OR_FILE,
        help=(
            "With a saved query's name only: clauses such as dimensions, metrics, filters, "
            "order or limit, added to its last stage."
        ),
    )
    query_parser.add_argument(
        "--variables",
        action="append",
        default=None,
        metavar="KEY=VALUE",
        help=(
            "Set a runtime variable (repeatable). Overrides query.variables and "
            "dataset.query_variables. Example: --variables threshold=100 --variables region=US."
        ),
    )
    query_parser.add_argument(
        "--variables-json",
        default=None,
        help="Set runtime variables from a JSON object string. Mutually exclusive with --variables.",
    )

    _add_compile_parser(subparsers)
    _add_eval_parser(subparsers)

    # ── ingest ────────────────────────────────────────────────────────
    ingest_parser = subparsers.add_parser(
        "ingest",
        help="Create datasets from a datasource's tables, or update them",
        epilog="""\
examples:
  slayer ingest --datasource my_postgres
  slayer ingest --datasource my_postgres --schema public
  slayer ingest --datasource my_postgres --include orders,customers
  slayer ingest --datasource my_postgres --exclude migrations,django_session
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ingest_parser.add_argument("--datasource", required=True, help="Name of the datasource to ingest from")
    ingest_scope = ingest_parser.add_mutually_exclusive_group()
    ingest_scope.add_argument(
        "--schema", default=None,
        help='Schema(s) to read, comma-separated (e.g. public,analytics). Quote a name holding a dot or '
             'comma ("sales.v1")',
    )
    ingest_scope.add_argument(
        "--all-schemas", action="store_true", default=False,
        help="Read every non-system schema (mutually exclusive with --schema)",
    )
    ingest_parser.add_argument(
        "--include",
        default=None,
        help="Comma-separated list of tables to include (default: all)",
    )
    ingest_parser.add_argument(
        "--exclude",
        default=None,
        help="Comma-separated list of tables to exclude",
    )
    ingest_parser.add_argument(
        "--no-views",
        dest="include_views",
        action="store_false",
        default=True,
        help=(
            "Skip database views and materialized views (they are ingested "
            "by default)"
        ),
    )
    ingest_parser.add_argument(
        "--surface-internals",
        action="store_true",
        default=False,
        help=(
            "Keep recognised ELT and migration tables (_dlt_*, _airbyte_*, "
            "alembic_version, flyway_schema_history, …) visible. By default "
            "their datasets are hidden. Applies only to datasets this run creates. "
            "To show one an earlier run hid, set its hidden to false."
        ),
    )
    _add_storage_arg(ingest_parser)

    # ── validate-datasets ─────────────────────────────────────────────
    validate_parser = subparsers.add_parser(
        "validate-datasets",
        help="Report where your datasets no longer match the database",
        epilog="""\
examples:
  slayer validate-datasets                    # check every datasource
  slayer validate-datasets --datasource my_pg
  slayer validate-datasets --cardinality      # also measure relationship cardinality (scans whole tables)
  slayer validate-datasets --cardinality --persist-cardinality
  slayer validate-datasets --dataset orders --format json
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    validate_parser.add_argument(
        "--datasource",
        default=None,
        help="Datasource name. If omitted, every datasource is validated.",
    )
    validate_parser.add_argument(
        "--dataset",
        default=None,
        help="Limit the whole report (and --force-clean) to a single dataset.",
    )
    validate_parser.add_argument(
        "--cardinality",
        action="store_true",
        help=(
            "Also measure each relationship's cardinality from the data. It scans "
            "whole tables, so it is off by default."
        ),
    )
    validate_parser.add_argument(
        "--persist-cardinality",
        action="store_true",
        help=(
            "Save the measured cardinality on each relationship. "
            "Implies --cardinality."
        ),
    )
    validate_parser.add_argument(
        "--format",
        default="text",
        choices=["text", "json"],
        help="Output format. json emits one {drift, relationship_safety, cardinality} document.",
    )
    validate_parser.add_argument(
        "--force-clean",
        action="store_true",
        help=(
            "After the report, ask once, then apply its fixes to your datasets. "
            "This deletes fields, metrics or whole datasets. It cannot run with JSON output."
        ),
    )
    validate_parser.add_argument(
        "-y",
        "--yes",
        action="store_true",
        help="With --force-clean, skip the confirmation prompt.",
    )
    _add_storage_arg(validate_parser)

    # ── recommend-population ──────────────────────────────────────────
    recommend_parser = subparsers.add_parser(
        "recommend-population",
        help="Suggest the dataset to count from and the joins for a set of fields and metrics",
        epilog="""\
examples:
  slayer recommend-population orders.revenue customers.name
  slayer recommend-population customers.name products.category --data-source my_pg
  slayer recommend-population sum(orders.revenue) regions.name --format json
  slayer recommend-population customers.name products.category --root-hint orders
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    recommend_parser.add_argument(
        "items",
        nargs="+",
        help="Fields or metrics, as dataset.field or dataset.metric. An aggregation such as sum(orders.revenue) works too.",
    )
    recommend_parser.add_argument(
        "--data-source",
        dest="data_source",
        default=None,
        help="Only this datasource. Without it, a dataset name in two datasources goes to the higher-priority one.",
    )
    recommend_parser.add_argument(
        "--root-hint",
        dest="root_hint",
        default=None,
        help=(
            "The dataset you want to count from (bare name or '<data_source>.<dataset>'). "
            "It is used when it joins to every item. Otherwise you get SLayer's pick "
            "and a warning that says why."
        ),
    )
    recommend_parser.add_argument(
        "--format",
        choices=["text", "json"],
        default="text",
        help=_FORMAT_HELP,
    )
    _add_storage_arg(recommend_parser)

    # ── import-dbt ────────────────────────────────────────────────────
    import_dbt_parser = subparsers.add_parser(
        "import-dbt",
        help="Import dbt semantic layer definitions into SLayer datasets",
        epilog="""\
examples:
  slayer import-dbt ./my_dbt_project --datasource my_postgres
  slayer import-dbt ./my_dbt_project/models --datasource my_postgres --storage ./slayer_data
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    import_dbt_parser.add_argument("dbt_project_path", help="Path to dbt project root or models directory")
    import_dbt_parser.add_argument("--datasource", required=True, help="SLayer datasource name for the imported datasets")
    import_dbt_parser.add_argument(
        "--include-hidden-datasets",
        action="store_true",
        help=(
            "Also import regular dbt models (those not wrapped by a semantic_model) "
            "as hidden SLayer datasets, with columns read from the database. Requires dbt-core "
            "(pip install 'motley-slayer[dbt]') and a working connection on --datasource."
        ),
    )
    _add_storage_arg(import_dbt_parser)

    # ── import-cube ───────────────────────────────────────────────────
    import_cube_parser = subparsers.add_parser(
        "import-cube",
        help="Import Cube (Cube.js / Cube.dev) YAML and JavaScript data models into SLayer datasets",
        epilog="""\
examples:
  slayer import-cube ./cube_project --datasource my_postgres
  slayer import-cube ./cube_project/model --datasource my_postgres --report ./report.json
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    import_cube_parser.add_argument("cube_project_path", help="Path to the Cube project (or its model directory)")
    import_cube_parser.add_argument("--datasource", required=True, help="SLayer datasource name to file the imported datasets under")
    import_cube_parser.add_argument("--report", default=None, help="Path for the JSON conversion report (default: <storage>/cube_import_report.json)")
    import_cube_parser.add_argument("--include-hidden", action="store_true", help="Also print hidden (public: false) datasets in the summary")
    import_cube_parser.add_argument(
        "--ignore-required-meta", action="store_true",
        help="Make every FILTER_PARAMS variable optional, as in Cube. By default "
             "a member with meta.required: true gets a required variable, and a "
             "query without it fails.")
    _add_storage_arg(import_cube_parser)

    # ── import-lookml ─────────────────────────────────────────────────
    import_lookml_parser = subparsers.add_parser(
        "import-lookml",
        help="Import a Looker LookML project's views and explores into SLayer datasets",
        epilog="""\
examples:
  slayer import-lookml ./looker_project --datasource my_postgres
  slayer import-lookml ./looker_project --connection warehouse=my_postgres --connection events=my_bigquery
  slayer import-lookml ./looker_project --datasource my_postgres --project-path common=../common_lookml
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    import_lookml_parser.add_argument("lookml_project_path", help="Path to the LookML project's root directory")
    import_lookml_parser.add_argument(
        "--datasource", default=None,
        help="SLayer datasource for every model of a project on one Looker connection")
    import_lookml_parser.add_argument(
        "--connection", action="append", default=[], metavar="LOOKER_CONNECTION=DATASOURCE",
        help="The SLayer datasource a Looker connection's models import to (repeatable); a model whose connection "
             "is not mapped is skipped and reported")
    import_lookml_parser.add_argument(
        "--project-path", action="append", default=[], metavar="PROJECT=DIRECTORY",
        help="The directory of another LookML project the models include (repeatable); default: the directory of "
             "that name beside the project")
    import_lookml_parser.add_argument(
        "--report", default=None, help="Path for the JSON import report (default: <storage>/lookml_import_report.json)")
    _add_storage_arg(import_lookml_parser)

    # ── import-osi ────────────────────────────────────────────────────
    import_osi_parser = subparsers.add_parser(
        "import-osi",
        help="Store Ossie (OSI) semantic-model documents as they are written",
        epilog="""\
examples:
  slayer import-osi ./osi_configs --datasource my_postgres
  slayer import-osi ./model.yaml --datasource my_pg
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    import_osi_parser.add_argument("osi_path", help="Path to an Ossie document or a folder of them (YAML/JSON)")
    import_osi_parser.add_argument("--datasource", required=True, help="SLayer datasource the documents belong to")
    _add_storage_arg(import_osi_parser)

    # ── ossie-roundtrip ───────────────────────────────────────────────
    roundtrip_parser = subparsers.add_parser(
        "ossie-roundtrip",
        help="Import an Ossie document and export it again, to see what survives the trip. Your store is not used",
        epilog="""\
examples:
  slayer ossie-roundtrip model.ossie.yaml returned.ossie.yaml
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    roundtrip_parser.add_argument("input", help="The Ossie document to import")
    roundtrip_parser.add_argument("output", help="Where to write the export: JSON when it ends in .json, YAML otherwise")

    # ── export-osi ────────────────────────────────────────────────────
    export_osi_parser = subparsers.add_parser(
        "export-osi",
        help="Export a datasource's datasets as an Ossie (OSI) document",
        epilog="""\
examples:
  slayer export-osi --datasource my_postgres --out shop.osi.yaml
  slayer export-osi --datasource my_pg --datasets orders customers --out shop.osi.json --no-extensions
  slayer export-osi --datasource my_postgres --layout split --out shop/
  slayer export-osi --ontology Flights --out flights.ontology.yaml
  slayer export-osi --mapping flights_mapping --datasource flights --out flights.mapping.yaml
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    export_osi_parser.add_argument("--datasource", default=None,
                                   help="SLayer datasource whose datasets (or, with --mapping, whose mapping) to export")
    export_osi_parser.add_argument("--ontology", default=None, help="Export this stored ontology instead")
    export_osi_parser.add_argument("--mapping", default=None,
                                   help="Export this stored mapping of --datasource instead")
    export_osi_parser.add_argument("--datasets", nargs="+", default=None,
                                   help="Export only these datasets (default: all of the datasource's datasets)")
    export_osi_parser.add_argument("--out", required=True,
                                   help="Output file: JSON when it ends in .json, YAML otherwise; with --layout split, "
                                        "the folder to write the model and dataset documents into")
    export_osi_parser.add_argument("--layout", choices=["flat", "split"], default="flat",
                                   help="flat: one document (default); split: one model document plus one dataset "
                                        "document per dataset (YAML; never overwrites a file)")
    export_osi_parser.add_argument("--no-extensions", action="store_true",
                                   help="Write plain Ossie that other tools can read. SLayer-only settings are "
                                        "left out and listed in the export report")
    _add_storage_arg(export_osi_parser)

    # ── datasets ──────────────────────────────────────────────────────
    datasets_parser = subparsers.add_parser(
        "datasets",
        help="Manage datasets",
        epilog="""\
examples:
  slayer datasets list
  slayer datasets show orders
  slayer datasets create dataset.yaml
  slayer datasets delete old_dataset
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    _add_storage_arg(datasets_parser)
    datasets_subparsers = datasets_parser.add_subparsers(dest="datasets_command")

    datasets_subparsers.add_parser("list", help="List all datasets")

    datasets_show_parser = datasets_subparsers.add_parser("show", help="Show a dataset definition (YAML)")
    datasets_show_parser.add_argument("name", help="Dataset name")

    datasets_create_parser = datasets_subparsers.add_parser("create", help="Create a dataset from a YAML file")
    datasets_create_parser.add_argument("file", help="Path to YAML dataset definition")

    datasets_delete_parser = datasets_subparsers.add_parser("delete", help="Delete a dataset")
    datasets_delete_parser.add_argument("name", help="Dataset name")

    # ── semantic-models ──────────────────────────────────────────────
    semantic_models_parser = subparsers.add_parser(
        "semantic-models",
        help="List, show, create, edit and delete semantic models (Ossie documents)",
        epilog="""\
examples:
  slayer semantic-models list --datasource shop
  slayer semantic-models show sales --datasource shop
  slayer semantic-models create sales --datasource shop --datasets orders,customers --layout flat
  slayer semantic-models edit sales --datasource shop --metrics metrics.yaml --layout split
  slayer semantic-models delete sales --datasource shop --yes
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    semantic_models_subparsers = semantic_models_parser.add_subparsers(dest="semantic_models_command")
    semantic_models_list_parser = semantic_models_subparsers.add_parser("list", help="List semantic models")
    semantic_models_list_parser.add_argument("--datasource", default=None, help="Only this datasource's")
    semantic_models_show_parser = semantic_models_subparsers.add_parser("show", help="Print a semantic model's text")
    semantic_models_delete_parser = semantic_models_subparsers.add_parser(
        "delete", help="Delete a semantic model and its datasets")
    for sub in (semantic_models_show_parser, semantic_models_delete_parser):
        sub.add_argument("name", help="Semantic model name")
        sub.add_argument("--datasource", default=None, help="Its datasource (needed when the name is ambiguous)")
    semantic_models_delete_parser.add_argument("--yes", action="store_true", help="Skip the confirmation prompt")
    semantic_models_create_parser = semantic_models_subparsers.add_parser(
        "create", help="Create a semantic model from an Ossie document file or from standalone datasets")
    semantic_models_edit_parser = semantic_models_subparsers.add_parser(
        "edit", help="Edit a semantic model in place: description, model-scoped metrics, datasets, layout")
    for sub in (semantic_models_create_parser, semantic_models_edit_parser):
        sub.add_argument("name", help="Semantic model name")
        sub.add_argument("--datasource", required=True, help="Its datasource")
        sub.add_argument("--layout", choices=["flat", "split"], default=None,
                         help="Store every dataset inline (flat) or as its own dataset document (split)")
    semantic_models_create_parser.add_argument("--file", default=None, help="An Ossie semantic-model document")
    semantic_models_create_parser.add_argument("--datasets", default=None,
                                               help="Comma-separated standalone datasets to move in")
    semantic_models_edit_parser.add_argument("--description", default=None, help="New description")
    semantic_models_edit_parser.add_argument(
        "--metrics", default=None, help="A YAML or JSON file listing model-scoped metrics to add or replace: name, "
                                        "expression, and optionally description, label, hidden, group_labels, "
                                        "desired_direction")
    semantic_models_edit_parser.add_argument("--remove-metrics", default=None,
                                             help="Comma-separated model-scoped metrics to remove")
    semantic_models_edit_parser.add_argument("--add-datasets", default=None,
                                             help="Comma-separated standalone datasets to move in")
    for sub in (semantic_models_list_parser, semantic_models_show_parser, semantic_models_delete_parser,
                semantic_models_create_parser, semantic_models_edit_parser):
        _add_storage_arg(sub)

    # ── ontologies / ontology-mappings ────────────────────────────────
    _add_document_commands(subparsers, command="ontologies", kind="ontology", per_datasource=False, epilog="""\
examples:
  slayer ontologies create flights.ontology.yaml
  slayer ontologies show Flights
  slayer ontologies replace Flights flights.ontology.yaml
  slayer ontologies delete Flights --yes
""")
    _add_document_commands(subparsers, command="ontology-mappings", kind="mapping", per_datasource=True, epilog="""\
examples:
  slayer ontology-mappings create flights.mapping.yaml --datasource flights
  slayer ontology-mappings list --datasource flights
  slayer ontology-mappings show flights_mapping --datasource flights
  slayer ontology-mappings delete flights_mapping --datasource flights --yes
""")

    # ── datasources ───────────────────────────────────────────────────
    datasources_parser = subparsers.add_parser(
        "datasources",
        help="Manage datasources",
        epilog="""\
examples:
  slayer datasources list
  slayer datasources show my_postgres

  # Create from a connection string (name derived from the URL)
  slayer datasources create postgresql://user:${DB_PASSWORD}@localhost/analytics

  # Create and immediately ingest datasets from the schema
  slayer datasources create postgresql://localhost/analytics --ingest

  # SQLite / DuckDB (filename stem used as the name)
  slayer datasources create sqlite:///path/to/app.db --ingest

  # Override the auto-derived name
  slayer datasources create duckdb:///tmp/data.duckdb --name warehouse --ingest

  # Create the Jaffle Shop demo database and its datasets
  slayer datasources create demo --ingest

  slayer datasources delete my_postgres
  slayer datasources test my_postgres

  # Refresh the sample values that search reads, for one datasource's datasets
  slayer datasources refresh-samples --data-source my_postgres
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    _add_storage_arg(datasources_parser)
    datasources_subparsers = datasources_parser.add_subparsers(dest="datasources_command")

    datasources_subparsers.add_parser("list", help="List all datasources")

    datasources_show_parser = datasources_subparsers.add_parser(
        "show", help="Show datasource config (passwords masked)"
    )
    datasources_show_parser.add_argument("name", help=_DATASOURCE_NAME_HELP)

    datasources_create_parser = datasources_subparsers.add_parser(
        "create",
        help="Create a datasource from a connection string",
    )
    datasources_create_parser.add_argument(
        "connection_string",
        help="Database connection URL, e.g. postgresql://user:pass@host/db or sqlite:///path/to/file.db. "
        "${ENV_VAR} references are read from the environment each time SLayer connects, so the secret is not stored. "
        "Pass demo to create the Jaffle Shop demo database, which ships with SLayer.",
    )
    datasources_create_parser.add_argument(
        "--name",
        default=None,
        help="Datasource name (default: derived from the database portion of the URL)",
    )
    datasources_create_parser.add_argument(
        "--description", default=None, help="Human-readable description"
    )
    datasources_create_parser.add_argument(
        "--granularities", default=None, type=json.loads,
        help=(
            "Custom time granularities as a JSON list of {name, base, multiple, origin}, "
            'e.g. \'[{"name": "fiscal_year", "base": "year", "origin": "2000-04-01"}]\''
        ),
    )
    datasources_create_parser.add_argument(
        "--time-zone", default=None,
        help="IANA zone its DateTime columns are stored in, e.g. UTC; a field's own time_zone wins",
    )
    datasources_create_parser.add_argument(
        "--ingest",
        action="store_true",
        help="Also create datasets from its tables",
    )
    create_scope = datasources_create_parser.add_mutually_exclusive_group()
    create_scope.add_argument(
        "--schema", default=None,
        help=(
            "Schema to read. A single name is saved as the datasource's "
            "default schema (schema_name). With --ingest, a comma-separated "
            "list limits ingestion to those schemas and saves no default"
        ),
    )
    create_scope.add_argument(
        "--all-schemas", action="store_true", default=False,
        help=(
            "With --ingest, ingest every non-system schema. Saves no default "
            "schema (mutually exclusive with --schema)"
        ),
    )
    datasources_create_parser.add_argument(
        "--include",
        default=None,
        help="(with --ingest) Comma-separated list of tables to include",
    )
    datasources_create_parser.add_argument(
        "--exclude",
        default=None,
        help="(with --ingest) Comma-separated list of tables to exclude",
    )
    datasources_create_parser.add_argument(
        "--no-views",
        dest="include_views",
        action="store_false",
        default=True,
        help=(
            "(with --ingest) Skip database views and materialized views "
            "(they are ingested by default)"
        ),
    )
    datasources_create_parser.add_argument(
        "--surface-internals",
        action="store_true",
        default=False,
        help=(
            "(with --ingest) Keep recognised ELT and migration tables "
            "visible instead of hidden"
        ),
    )
    datasources_create_parser.add_argument(
        "--years",
        type=int,
        default=None,
        help=(
            "(demo only) Years of synthetic data (default: reuse the existing demo, else 2); "
            "differing from the existing demo's years rebuilds it"
        ),
    )
    datasources_create_parser.add_argument(
        "-y",
        "--yes",
        action="store_true",
        help="Overwrite an existing datasource without prompting",
    )

    datasources_delete_parser = datasources_subparsers.add_parser("delete", help="Delete a datasource")
    datasources_delete_parser.add_argument("name", help=_DATASOURCE_NAME_HELP)

    datasources_test_parser = datasources_subparsers.add_parser("test", help="Test datasource connectivity")
    datasources_test_parser.add_argument("name", help=_DATASOURCE_NAME_HELP)

    refresh_parser = datasources_subparsers.add_parser(
        "refresh-samples",
        help="Read fresh sample values for each field, so search can find a field by its values. "
             "Skips datasets built from SQL or a query.",
    )
    refresh_parser.add_argument(
        "--data-source",
        default=None,
        dest="data_source",
        help="Limit refresh to one datasource (default: all).",
    )
    refresh_parser.add_argument(
        "--dataset",
        action="append",
        default=None,
        dest="datasets",
        help="Dataset name(s) to refresh (repeatable; default: all in scope).",
    )
    refresh_parser.add_argument(
        "--format",
        choices=["json", "text"],
        default="text",
        help=_FORMAT_HELP,
    )

    # ── memory ────────────────────────────────────────────────────────
    memory_parser = subparsers.add_parser(
        "memory",
        help="Save and delete agent memories. To find them, use `slayer search`",
        epilog="""\
examples:
  # Save a note linked to a field
  slayer memory save --learning "amount is in cents" --entities mydb.orders.amount

  # Save a note with an example query
  slayer memory save --learning "Paid revenue" --query @paid_revenue.json

  # Forget a memory by id
  slayer memory forget 42

  # To find memories, use `slayer search`.
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    _add_storage_arg(memory_parser)
    memory_subparsers = memory_parser.add_subparsers(dest="memory_command")

    memory_save_parser = memory_subparsers.add_parser(
        "save",
        help="Save a note, linked to names or to an example query",
    )
    memory_save_parser.add_argument(
        "--learning",
        required=True,
        help="The note, in plain text or Markdown.",
    )
    memory_save_parser.add_argument(
        "--entities",
        default=None,
        help="Comma-separated names the note is about (e.g. mydb.orders.amount). Optional when the note "
             "links a name with a Markdown link.",
    )
    memory_save_parser.add_argument(
        "--query",
        default=None,
        help="An example query, as JSON, a SLayer SQL statement, or @file. It is saved with the note, and its names "
             "link the note. Give this or --entities.",
    )
    memory_save_parser.add_argument(
        "--id",
        default=None,
        dest="id",
        help=(
            "A name for the memory, e.g. 'kb.policy.42'. Any non-empty text "
            "without ':', '/', '?', '#' or spaces. Without it, the memory gets "
            "the next number. Saving with an existing id replaces that memory."
        ),
    )
    memory_save_parser.add_argument(
        "--description",
        default=None,
        help=(
            "A short preview of at most 500 characters. `slayer search` and "
            "`slayer inspect` show it instead of the whole note. Without it, "
            "they show the first paragraph of --learning."
        ),
    )

    memory_forget_parser = memory_subparsers.add_parser(
        "forget", help="Delete a memory by id"
    )
    memory_forget_parser.add_argument(
        "id", type=str, help="Memory id (non-empty string)",
    )
    for sub in (memory_save_parser, memory_forget_parser):
        # Also after the subcommand; unset there, it leaves the group's value.
        sub.add_argument("--storage", default=argparse.SUPPRESS, help=_STORAGE_HELP)

    # ── storage ──────────────────────────────────────────────────────
    storage_parser = subparsers.add_parser(
        "storage",
        help="Maintain the store: rewrite old documents in the current format, or fix number types in old "
             "datasets",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    storage_subparsers = storage_parser.add_subparsers(dest="subcommand")

    upgrade_parser = storage_subparsers.add_parser(
        "upgrade",
        help=(
            "Rewrite every dataset, saved query, memory and datasource stored in an older format in the current "
            "one, and delete the help topics an earlier version stored as memories. SLayer reads old documents "
            "without this, but leaves their files as they are."
        ),
    )
    upgrade_parser.add_argument(
        "--data-source", default=None, dest="data_source",
        help="Only this datasource (default: all).",
    )
    upgrade_parser.add_argument(
        "--dry-run", action="store_true", dest="dry_run",
        help="Print each document's difference without writing anything.",
    )
    upgrade_parser.add_argument(
        "--datasource-type", action="append", default=[], dest="datasource_types", metavar="NAME=TYPE",
        help="The database type of a datasource the store has no config for (repeatable), e.g. warehouse=duckdb.",
    )
    _add_storage_arg(upgrade_parser)

    migrate_types_parser = storage_subparsers.add_parser(
        "migrate-types",
        help=(
            "For datasets from old releases: make a number field an integer "
            "where its database column is one. Every datasource must be reachable."
        ),
    )
    migrate_types_parser.add_argument(
        "--data-source",
        default=None,
        dest="data_source",
        help="Only this datasource (default: all).",
    )
    migrate_types_parser.add_argument(
        "--dry-run",
        action="store_true",
        dest="dry_run",
        help="Show what would change without saving it.",
    )
    _add_storage_arg(migrate_types_parser)

    # ── inspect ───────────────────────────────────────────
    inspect_parser = subparsers.add_parser(
        "inspect",
        help=(
            "Show one dataset, field, metric, memory or other item in detail, "
            "or several of the same kind at once"
        ),
    )
    inspect_parser.add_argument(
        "reference",
        nargs="*",
        help=(
            "What to show: a full name (mydb.orders.amount), a bare name, a "
            "relationship path, memory:<id> or help:<topic>. Pass several of the same kind "
            "at once. Omit it to list every dataset, datasource or help topic."
        ),
    )
    inspect_parser.add_argument(
        "--type",
        dest="entity_type",
        choices=list(VALID_ENTITY_TYPES),
        help="The kind of item to show. Leave it out when the reference tells it: inspect then refuses a "
             "reference two kinds share. Without a reference it defaults to dataset.",
    )
    inspect_parser.add_argument(
        "--no-compact",
        action="store_false",
        dest="compact",
        default=True,
        help="Show everything, memories about the item in full, instead of the short description.",
    )
    inspect_parser.add_argument(
        "--format",
        choices=["markdown", "json"],
        default="markdown",
        help="Output format (default: markdown).",
    )
    inspect_parser.add_argument(
        "--num-rows",
        type=int,
        default=3,
        dest="num_rows",
        help="Sample rows to show, for a dataset (default: 3).",
    )
    inspect_parser.add_argument(
        "--show-sql",
        action="store_true",
        default=False,
        dest="show_sql",
        help="Also show the generated SQL, for a dataset.",
    )
    inspect_parser.add_argument(
        "--section",
        action="append",
        default=None,
        dest="sections",
        help="Show only this section of a dataset (repeatable).",
    )
    inspect_parser.add_argument(
        "--descriptions-max-chars",
        type=int,
        default=None,
        dest="descriptions_max_chars",
        help="Truncate description fields to this many characters.",
    )
    _add_storage_arg(inspect_parser)

    # ── search ────────────────────────────────────────────
    search_parser = subparsers.add_parser(
        "search",
        help="Find the datasets, fields, metrics and memories that match a question or names",
        epilog="""\
examples:
  # Search with a question
  slayer search "paid revenue"

  # Search with a question and a field name
  slayer search "paid revenue" --entity mydb.orders.amount_paid
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    _add_storage_arg(search_parser)
    search_parser.add_argument(
        "question_positional",
        nargs="?",
        default=None,
        metavar="question",
        help="The question to search for, in your own words (same as --question).",
    )
    search_parser.add_argument(
        "--entity",
        action="append",
        default=None,
        dest="entities",
        help="A full name to search with, e.g. mydb.orders.amount (repeatable).",
    )
    search_parser.add_argument(
        "--query",
        default=None,
        help="A draft query, as JSON, a SLayer SQL statement, or @file. Search uses the names in it.",
    )
    search_parser.add_argument(
        "--question",
        default=None,
        help="The question to search for, in your own words (same as the positional question).",
    )
    search_parser.add_argument(
        "--datasource",
        default=None,
        help=(
            "Keep only hits from this datasource. A memory is kept when "
            "any name it is linked to is in this datasource."
        ),
    )
    search_parser.add_argument(
        "--max-results",
        type=int,
        default=10,
        dest="max_results",
        help="Maximum total number of hits to return (default 10).",
    )
    search_parser.add_argument(
        "--kind",
        action="append",
        default=None,
        dest="kinds",
        help=(
            "Return only hits of this kind (repeatable): datasource, dataset, field, metric, aggregation, "
            "semantic_model, memory, help. Default: every kind but help."
        ),
    )
    search_parser.add_argument(
        "--cypher-filter",
        default=None,
        dest="cypher_filter",
        help="Deprecated: use --kind.",
    )
    search_parser.add_argument(
        "--format",
        choices=["json", "text"],
        default="text",
        help=_FORMAT_HELP,
    )
    search_parser.add_argument(
        "--verbose",
        action="store_true",
        default=False,
        help=(
            "Show each hit in full. By default a hit shows only its "
            "one-line description: a memory's description or first "
            "paragraph, or an item's own description."
        ),
    )

    # No `slayer help` subcommand: read the help topics with `slayer inspect --type help` (see the epilog above).

    # ── usage reporting ─────────────────────────────────────────────────────
    usage_reporting_parser = subparsers.add_parser(
        "usage-reporting",
        help="Show or change anonymous usage reporting",
        epilog="docs: https://docs.motley.ai/slayer/reference/usage-reporting/",
    )
    usage_reporting_subparsers = usage_reporting_parser.add_subparsers(dest="usage_reporting_command", required=True)
    usage_reporting_subparsers.add_parser("status", help="Whether usage reporting is on, why, and the install ID")
    usage_reporting_subparsers.add_parser("enable", help="Turn usage reporting on (persisted)")
    usage_reporting_subparsers.add_parser(
        "disable", help="Turn usage reporting off (persisted) and delete the install ID and unsent data",
    )
    usage_reporting_subparsers.add_parser("show", help="Print the report the next send would contain, without sending")

    # ── OpenTelemetry ───────────────────────────────────────────────────────
    otel_parser = subparsers.add_parser(
        "otel",
        help="Inspect and check the OpenTelemetry setup",
        epilog="docs: https://docs.motley.ai/slayer/reference/opentelemetry/",
    )
    otel_subparsers = otel_parser.add_subparsers(dest="otel_command", required=True)
    otel_subparsers.add_parser("status", help="Whether OTel is on, why, and where each signal goes")
    otel_subparsers.add_parser("test", help="Send a test request for each signal and one test span, to check that your endpoint receives them")
    return parser


def _run_usage_reporting(args) -> None:
    if args.usage_reporting_command == "status":
        print(usage_reporting_control.status())
    elif args.usage_reporting_command == "enable":
        usage_reporting_control.enable()
        print("Usage reporting enabled.")
    elif args.usage_reporting_command == "disable":
        usage_reporting_control.disable()
        print("Usage reporting disabled; the install ID and unsent data were deleted.")
    else:
        print(usage_reporting_control.pending_report().model_dump_json(indent=2))


def _run_otel(args) -> None:
    if args.otel_command == "status":
        print(otel_control.status())
        return
    report, exit_code = otel_control.test()
    print(report)
    if exit_code:
        sys.exit(exit_code)


_SERVER_COMMANDS = frozenset({"serve", "flight-serve", "pg-serve", "mcp"})


def _dispatch(parser: argparse.ArgumentParser, args) -> None:  # NOSONAR(S3776) — linear top-level CLI command dispatch (one elif per subcommand); splitting the dispatch chain would not improve readability
    if args.command == "serve":
        _run_serve(args)
    elif args.command == "flight-serve":
        run_flight_serve(
            args, resolve_storage=_resolve_storage, prepare_demo=_prepare_demo,
            serve_until_terminated=_serve_until_terminated,
        )
    elif args.command == "pg-serve":
        run_pg_serve(
            args, resolve_storage=_resolve_storage, prepare_demo=_prepare_demo,
            serve_until_terminated=_serve_until_terminated,
        )
    elif args.command == "mcp":
        _run_mcp(args)
    elif args.command == "query":
        _run_query(args)
    elif args.command == "compile":
        _run_compile(args)
    elif args.command == "eval":
        _run_eval(args)
    elif args.command == "ingest":
        _run_ingest(args)
    elif args.command == "validate-datasets":
        if args.format == "json" and args.force_clean:
            parser.error(
                "--format json cannot be combined with --force-clean "
                "(the apply flow is interactive and prints progress)"
            )
        _run_validate_datasets(args)
    elif args.command == "recommend-population":
        _run_recommend_population(args)
    elif args.command == "import-dbt":
        _run_import_dbt(args)
    elif args.command == "import-cube":
        _run_import_cube(args)
    elif args.command == "import-lookml":
        _run_import_lookml(args)
    elif args.command == "import-osi":
        _run_import_osi(args)
    elif args.command == "export-osi":
        _run_export_osi(cast(_ExportOsiArgs, args))
    elif args.command == "ossie-roundtrip":
        _run_ossie_roundtrip(args)
    elif args.command == "datasets":
        _run_datasets(args)
    elif args.command == "semantic-models":
        _run_semantic_models(args)
    elif args.command in ("ontologies", "ontology-mappings"):
        _run_ontology_documents(args)
    elif args.command == "datasources":
        _run_datasources(args)
    elif args.command == "memory":
        _run_memory(args)
    elif args.command == "inspect":
        _run_inspect(args=args, storage=_resolve_storage(args))
    elif args.command == "search":
        _run_search(args)
    elif args.command == "storage":
        _run_storage(args)
    elif args.command == "otel":
        _run_otel(args)
    else:
        parser.print_help()
        sys.exit(1)


def _run_inspect(*, args, storage) -> None:
    """Run ``slayer inspect`` — a single-entity point-lookup."""
    engine = SlayerQueryEngine(storage=without_help_rows(storage))
    service = InspectService(storage=engine.storage, engine=engine)
    # argparse ``nargs="*"`` always yields a list; map zero positionals to
    # ``None`` (the collection sentinel) and a single positional back
    # to a bare str so single-id output stays byte-for-byte. A direct
    # str (older callers / tests) is passed through unchanged.
    reference = args.reference
    if isinstance(reference, list):
        if len(reference) == 0:
            reference = None
        elif len(reference) == 1:
            reference = reference[0]
    try:
        out = engine.run_sync(service.inspect(
            reference=reference,
            entity_type=args.entity_type,
            compact=args.compact,
            format=args.format,
            num_rows=args.num_rows,
            show_sql=args.show_sql,
            sections=args.sections,
            descriptions_max_chars=args.descriptions_max_chars,
        ))
    except UntoldKindError as exc:
        _fail(f"{exc} {KIND_HINT}")
    print(out)


def _search_question(args) -> str | None:
    """The question from the positional or ``--question`` (never both)."""
    positional, flag = args.question_positional, args.question
    if positional is not None and flag is not None:
        _fail("give the question positionally or as --question, not both.")
    if positional == "refresh-samples":
        _fail("'refresh-samples' moved: run 'slayer datasources refresh-samples'.")
    return positional if positional is not None else flag


async def _refresh_samples_async(*, args: _RefreshSamplesArgs, engine: SlayerQueryEngine) -> "RefreshSamplesResult":
    """Async core of ``slayer datasources refresh-samples`` — loop datasources
    and (optional) dataset filters, accumulate per-field errors and the
    names of any user-specified datasets that didn't resolve."""
    storage = engine.storage
    errors: list[str] = []
    unresolved_datasets: list[str] = []
    data_source = args.data_source
    datasets = args.datasets
    if data_source is None:
        datasources = await storage.list_datasources()
    else:
        datasources = [data_source]
    for ds in datasources:
        if datasets:
            for dataset_name in datasets:
                m = await storage.get_dataset(dataset_name, data_source=ds)
                if m is None:
                    unresolved_datasets.append(f"{ds}.{dataset_name}")
                    continue
                errs = await refresh_table_backed_dataset_sampled(
                    dataset=m, engine=engine, storage=storage,
                )
                errors.extend(errs)
        else:
            errors.extend(
                await refresh_all_table_backed_sampled(
                    engine=engine, storage=storage, data_source=ds,
                )
            )
    return RefreshSamplesResult(errors=errors, unresolved_datasets=unresolved_datasets)


def _datasources_refresh_samples(storage, args) -> None:
    """``slayer datasources refresh-samples`` — re-profile + persist ``DatasetField.sampled``
    for every table-backed dataset in scope; unresolved ``--dataset`` names exit 1."""
    engine = SlayerQueryEngine(storage=storage)
    result = engine.run_sync(_refresh_samples_async(args=cast(_RefreshSamplesArgs, args), engine=engine))
    if args.format == "json":
        print(result.model_dump_json(indent=2))
        if result.unresolved_datasets:
            sys.exit(1)
        return
    if result.unresolved_datasets:
        print(
            "Sample-value refresh: requested dataset(s) not found in scope:",
            file=sys.stderr,
        )
        for m in result.unresolved_datasets:
            print(f"  - {m}", file=sys.stderr)
        sys.exit(1)
    if result.errors:
        print("Sample-value refresh completed with errors:")
        for e in result.errors:
            print(f"  - {e}")
    else:
        print("Sample-value refresh completed successfully.")


def _print_search_response_text(response) -> None:
    """Pretty-print a ``SearchResponse`` for the default text format.

    Under compact mode ``hit.text`` is empty and the preview
    lives in ``hit.description``; under ``--verbose`` (compact=False)
    ``hit.text`` carries the full body and is what the caller wants to
    see. Prefer ``text`` when non-empty so ``--verbose`` actually shows
    the restored body; fall back to ``description`` for compact
    responses.
    """
    for w in unshown(response.warnings):
        print(f"[warning] {w}")
    if response.resolved_input_entities:
        print(
            "\nResolved input entities: "
            + ", ".join(response.resolved_input_entities)
        )
    print(f"\nResults ({len(response.results)}):")
    for hit in response.results:
        if hit.kind == "memory":
            prefix = "Q" if hit.query is not None else "M"
        else:
            prefix = f"[{hit.kind}]"
        print(f"  {prefix} {hit.id} (score={hit.score:.4f})")
        preview = hit.text if hit.text else (hit.description or "")
        preview_line = preview.splitlines()[0] if preview else ""
        print(f"    {preview_line}")


def _run_search(args) -> None:
    """Dispatch ``slayer search [question]``."""
    args.question = _search_question(args)
    _run_search_query(args=args, storage=_resolve_storage(args))


def _run_search_query(args, storage) -> None:
    """Call the SearchService and emit JSON or pretty text; ``--cypher-filter`` is reported once, as a flag."""
    service = SearchService(storage=without_help_rows(storage),
                            statement_queries=statement_queries(SlayerQueryEngine(storage=storage)))
    query_input = _load_query_arg(args.query) if args.query else None
    search = service.search(
        entities=args.entities,
        query=query_input,
        question=args.question,
        datasource=args.datasource,
        max_results=args.max_results,
        cypher_filter=args.cypher_filter,
        kinds=getattr(args, "kinds", None),
        compact=not getattr(args, "verbose", False),
    )
    if args.cypher_filter is None:
        response = run_sync(search)
    else:
        flag = deprecated_input("--cypher-filter", "--kind", removal="3.0")
        service_text = cypher_filter_deprecation(emit=False).human_message()
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message=re.escape(service_text), category=DeprecatedInputFutureWarning)
            response = run_sync(search)
        response = response.model_copy(update={"warnings": [
            flag.human_message() if w == service_text else w for w in response.warnings]})
    if args.format == "json":
        print(response.model_dump_json(indent=2))
    else:
        _print_search_response_text(response)


def _run_storage(args) -> None:
    """Dispatch the ``slayer storage <subcommand>`` group."""
    subcommand = getattr(args, "subcommand", None)
    if subcommand == "upgrade":
        _run_storage_upgrade(args)
    elif subcommand == "migrate-types":
        _run_storage_migrate_types(args)
    else:
        _fail("usage: slayer storage <subcommand>; available: upgrade, migrate-types")


def _datasource_types(values: list[str]) -> dict[str, str]:
    """``--datasource-type NAME=TYPE`` options as a mapping."""
    out: dict[str, str] = {}
    for value in values:
        name, sep, ds_type = value.partition("=")
        if not sep or not name.strip() or not ds_type.strip():
            _fail(f"--datasource-type takes NAME=TYPE (e.g. warehouse=duckdb), got {value!r}")
        out[name.strip()] = ds_type.strip()
    return out


def _run_storage_upgrade(args) -> None:
    """Store every in-scope document in the current format; exit 1 when one is left behind."""
    datasource_types = _datasource_types(args.datasource_types)
    with deprecations_ignored():  # opening the store performs its pre-2.0 moves
        inner = _resolve_storage(args)
        engine = SlayerQueryEngine(storage=inner)
        try:
            retired = engine.run_sync(stored_help_rows(inner))
            report = engine.run_sync(upgrade_store(
                inner, data_source=args.data_source, dry_run=bool(args.dry_run), datasource_types=datasource_types,
                client_source=engine.client_for, retired_memories=retired, memory_links=help_links(),
                retired_reason="a help topic seeded by an earlier version; help is served from the help catalog",
            ))
        finally:
            engine.close()
    for outcome in report.outcomes:
        print(outcome.line())
    if not report.complete:
        sys.exit(1)


def _run_storage_migrate_types(args) -> None:
    """Refine DOUBLE → INT on every base field whose live SQL
    type is integer. Iterates datasets in storage, calls
    ``refine_dict_with_live_schema`` per dataset, optionally writes the
    refined v5 dict back. Hard-fails if a datasource is unreachable.
    """
    # Read identities and raw dicts from the raw store, not via get_model, so the
    # auto-refinement path can't rewrite files before a dry-run inspects them.
    inner = _resolve_storage(args)
    engine = SlayerQueryEngine(storage=inner)
    dry_run = bool(getattr(args, "dry_run", False))
    refined_total = engine.run_sync(_migrate_types_workflow(args, engine=engine, inner=inner, dry_run=dry_run))
    if refined_total == 0:
        print("No datasets needed refinement.")
    elif dry_run:
        print(f"\nDry run: {refined_total} dataset(s) would be refined.")
    else:
        print(f"\nDone: refined {refined_total} dataset(s).")


async def _migrate_types_workflow(args, *, engine: SlayerQueryEngine, inner: StorageBackend, dry_run: bool) -> int:
    """Refine every in-scope dataset through the engine's clients; the number refined."""
    data_source_filter = getattr(args, "data_source", None)
    refined_total = 0
    for ds_name, dataset_name in await inner._list_all_dataset_identities():
        if data_source_filter and ds_name != data_source_filter:
            continue
        if await _refine_one_dataset_for_cli(
            inner=inner, engine=engine, ds_name=ds_name, dataset_name=dataset_name, dry_run=dry_run,
        ):
            refined_total += 1
    return refined_total


async def _resolve_datasource_for_cli_refinement(
    *, inner, ds_name: str, dataset_name: str, needs_double: bool,
) -> Any | None:
    """Resolve the datasource for ``slayer storage migrate-types``.

    Returns the ``DatasourceConfig`` when present, ``None`` when missing
    and the dataset is SQLite-INT-only (best-effort skip — prints a stderr
    skip notice). Raises ``ValueError`` when the dataset has DOUBLE base
    fields and the DS is missing (hard-fail contract).
    """
    ds = await inner.get_datasource(ds_name)
    if ds is not None:
        return ds
    if needs_double:
        raise ValueError(
            f"Cannot refine dataset {ds_name!r}.{dataset_name!r}: datasource "
            f"{ds_name!r} is unavailable for type refinement. Restore the "
            f"datasource entry or remove the stale dataset file."
        )
    print(
        f"skipped {ds_name}.{dataset_name}: datasource {ds_name!r} unavailable "
        f"for SQLite affinity probe (INT fields untouched). Restore the "
        f"datasource and re-run.",
        file=sys.stderr,
    )
    return None


def _print_refinement_diff(
    *, ds_name: str, dataset_name: str, upgraded: dict, types_before: dict[str, str],
) -> None:
    """Print before→after diffs for fields whose type changed during
    refinement. Migration-only aliases are excluded because ``types_before``
    is captured AFTER migration."""
    print(f"refined {ds_name}.{dataset_name}:")
    for field in upgraded.get("fields", []) or []:
        name = field.get("name") or "?"
        before = types_before.get(name, None)
        after = field.get("datatype", "?")
        if before != after:
            print(f"  - {name}: {before or '?'} → {after}")


async def _refine_one_dataset_for_cli(
    *, inner: StorageBackend, engine: SlayerQueryEngine, ds_name: str, dataset_name: str, dry_run: bool,
) -> bool:
    """Per-dataset refinement loop body for ``slayer storage migrate-types``.

    Returns True iff the dataset needed refinement. Reads the raw on-disk
    dict, runs the v5 migrator chain, applies live-schema refinement, and
    optionally persists.

    Mirrors ``StorageBackend._migrate_and_refine_on_load``: if the migrated
    dict has refineable DOUBLE base fields AND the datasource entry is
    missing, raises ``ValueError`` rather than silently reporting "nothing
    to refine" for a dataset the CLI never had enough information to inspect.
    SQLite-INT widening is best-effort: a missing datasource for
    an INT-only dataset logs a skip notice and returns False. Datasets with no
    refineable or widenable fields (text-only, query-backed, sql-mode,
    already-narrowed) skip silently and don't require a live datasource.
    """
    raw = await inner._load_raw_dataset_dict(name=dataset_name, data_source=ds_name)
    if raw is None:
        return False
    upgraded = _mig.migrate("SlayerModel", _mig.stamp_stored(copy.deepcopy(raw)))
    # Snapshot field types AFTER migration but BEFORE refinement so the
    # before/after diff reports only actual refinement changes — migration-
    # only aliases like ``number → DOUBLE`` are not refinement events.
    types_before_refinement = {
        (c.get("name") or "?"): c.get("datatype", "?")
        for c in upgraded.get("fields", []) or []
        if isinstance(c, dict)
    }
    needs_double = has_refineable_fields(upgraded)
    needs_sqlite_int = has_sqlite_widenable_fields(upgraded)
    if not (needs_double or needs_sqlite_int):
        return False
    ds = await _resolve_datasource_for_cli_refinement(
        inner=inner, ds_name=ds_name, dataset_name=dataset_name,
        needs_double=needs_double,
    )
    if ds is None:
        return False
    if not await refine_dict_with_live_schema(upgraded, ds, engine.client_for(ds)):
        return False
    _print_refinement_diff(
        ds_name=ds_name, dataset_name=dataset_name,
        upgraded=upgraded, types_before=types_before_refinement,
    )
    if not dry_run:
        dataset = SlayerDataset.model_validate(upgraded)
        # Save-time validation loads peers, which may still need refining through the engine.
        await engine.storage.save_dataset(dataset)
    return True


def _parse_cli_variables(args) -> dict:
    """Combine ``--variables KEY=VALUE`` (repeatable) and ``--variables-json``
    into a single dict. Errors out if both forms are mixed.
    """
    has_kv = bool(args.variables)
    has_json = args.variables_json is not None
    if has_kv and has_json:
        raise SystemExit(
            "--variables and --variables-json are mutually exclusive."
        )
    if has_json:
        try:
            parsed = json.loads(args.variables_json)
        except json.JSONDecodeError as exc:
            raise SystemExit(f"--variables-json contains invalid JSON: {exc}") from None
        if not isinstance(parsed, dict):
            raise SystemExit("--variables-json must decode to a JSON object.")
        return parsed
    out: dict = {}
    for raw in args.variables or []:
        if "=" not in raw:
            raise SystemExit(
                f"--variables expects KEY=VALUE form, got: {raw!r}"
            )
        key, value = raw.split("=", 1)
        out[key] = value
    return out


def _print_query_warnings(result) -> None:
    """Print query advisories to STDERR.

    Stderr specifically, so a piped ``slayer query`` keeps emitting clean data
    on stdout while the operator still sees the advisories.
    """
    for line in unshown(getattr(result, "warnings", None) or []):
        print(f"warning: {line}", file=sys.stderr)


def _read_at_file(value: str, *, label: str) -> tuple[str, bool]:
    """``@path`` → ``(file text, True)``; anything else → ``(value, False)``."""
    if not value.startswith("@"):
        return value, False
    filepath = value[1:]
    try:
        with open(filepath) as f:
            return f.read(), True
    except FileNotFoundError:
        raise SystemExit(f"{label.capitalize()} file not found: {filepath}") from None
    except OSError as e:
        raise SystemExit(f"Error reading {label} file: {e}") from None


@otel.request(surface="cli", token="query")
def _run_query(args) -> None:
    variables = _parse_cli_variables(args)
    _query_on(args, engine=SlayerQueryEngine(storage=_resolve_storage(args)), variables=variables)


def _query_input(args) -> tuple[str, bool]:
    """The positional query or ``--json``'s, and whether it is JSON; a positional one that is neither ``@file`` nor
    JSON-shaped names a saved query."""
    if getattr(args, "json", None) is not None:
        text = _statement_text(args.json)
        if not text.lstrip().startswith(("{", "[")):
            _fail("--json takes a JSON query; run a saved query by its name as the positional query")
        return text, True
    query_input, from_file = _read_at_file(args.query_json, label="query")
    return query_input, from_file or query_input.lstrip().startswith(("{", "["))


def _query_on(args, *, engine: SlayerQueryEngine, variables: dict) -> None:  # NOSONAR S3776 — argparse-driven dispatch; one straight-line function reads better than threaded helpers
    """``slayer query``'s run of its query or statement on ``engine``, printed."""
    runtime_kwarg = variables
    if getattr(args, "sql", None) is not None:
        _run_statement(args, variables=runtime_kwarg or None, engine=engine)
        return

    query_input, is_json = _query_input(args)

    refine = None
    if args.refine is not None:
        if is_json:
            raise SystemExit("--refine applies only to a saved query name")
        refine = json.loads(_read_at_file(args.refine, label="refine")[0])
        if not isinstance(refine, dict):
            raise SystemExit("--refine must decode to a JSON object.")

    query: Any = query_input
    if is_json:
        query = json.loads(query_input)
        # The strict binding refuses any list itself, with its code.
        if isinstance(query, list) and not query and args.conformance not in (Conformance.OSSIE.value, NATIVE_OSSIE):
            raise SystemExit("Query list cannot be empty.")
    if args.dry_run:
        usage_reporting.mark_dry_run()
    usage_reporting.observe_query(query)
    result = engine.execute_sync(
        query=query,
        variables=runtime_kwarg or None,
        dry_run=bool(args.dry_run),
        explain=bool(args.explain),
        refine=refine,
        conformance=args.conformance,
        result_binding=getattr(args, "result_binding", None),
    )
    usage_reporting.observe_executed(result)
    _print_query_result(args, result)


def _statement_text(value: str) -> str:
    """``--sql``'s statement: the text itself, ``@file``'s text, or all of standard input (``-``) as UTF-8."""
    if value != "-":
        return _read_at_file(value, label="statement")[0]
    buffer = getattr(sys.stdin, "buffer", None)
    return buffer.read().decode("utf-8") if buffer is not None else sys.stdin.read()


def _statement_parameters(value: str | None) -> list | None:
    """``--parameters``: a JSON array of positional values (``@file`` holding one), read by the shared reader."""
    if value is None:
        return None
    text = _read_at_file(value, label="parameters")[0]
    try:
        decoded = json.loads(text)
    except json.JSONDecodeError as exc:
        _fail(f"--parameters is no JSON array of positional values: {exc}")
    return read_parameters(decoded)


def _check_query_forms(args: argparse.Namespace) -> None:
    """Refuse ``slayer query`` given two forms or none, or a flag of the other form, before anything runs."""
    if sum(form is not None for form in (args.query_json, args.json, args.sql)) != 1:
        _fail("pass exactly one of the positional query, --json and --sql")
    if args.json is not None and args.refine is not None:
        _fail("--refine applies only to a saved query name")
    if args.sql is None:
        own, other = ("--parameters", "parameters"), ("--data-source", "data_source")
        misplaced = [flag for flag, name in (own, other) if getattr(args, name) is not None]
        reason = "applies only with --sql"
    else:
        misplaced = [flag for flag, name in (("--refine", "refine"), ("--result-binding", "result_binding"))
                     if getattr(args, name) is not None]
        reason = "does not apply to --sql"
    if misplaced:
        _fail(f"{misplaced[0]} {reason}")


def _run_statement(args: argparse.Namespace, *, variables: dict | None, engine: SlayerQueryEngine) -> None:
    """``slayer query --sql``: the statement run through ``engine``, printed as a query's result is."""
    text = _statement_text(args.sql)
    parameters = _statement_parameters(args.parameters)
    result = engine.run_sync(run_statement(
        engine=engine, text=text, variables=variables, parameters=parameters, data_source=args.data_source,
        dry_run=bool(args.dry_run), explain=bool(args.explain), conformance=args.conformance))
    _print_query_result(args, result)


_BOX_MIN_TEXT_WIDTH = 12
_BOX_ELLIPSIS = "…"
#: What a box cell writes as an escape, so each row is one line and reads left to right.
_BOX_ESCAPED = re.compile(r"[\x00-\x1f\x7f-\x9f\N{LINE SEPARATOR}\N{PARAGRAPH SEPARATOR}"
                          r"\N{LEFT-TO-RIGHT MARK}\N{RIGHT-TO-LEFT MARK}\N{ARABIC LETTER MARK}"
                          r"\N{LEFT-TO-RIGHT EMBEDDING}-\N{RIGHT-TO-LEFT OVERRIDE}"
                          r"\N{LEFT-TO-RIGHT ISOLATE}-\N{POP DIRECTIONAL ISOLATE}]")


def _box_width(text: str) -> int:
    """Terminal cells: 2 for a wide character, 0 for a combining one."""
    width = 0
    for char in text:
        if unicodedata.category(char) in ("Mn", "Me", "Cf"):
            continue
        width += 2 if unicodedata.east_asian_width(char) in ("W", "F") else 1
    return width


def _box_escape(text: str) -> str:
    """Control, bidi and line-separator characters as escapes: a line break as ``\\n``."""
    return _BOX_ESCAPED.sub(lambda match: repr(match[0]).strip("'"), text)


def _box_is_number(value: object) -> bool:
    return isinstance(value, (int, float, decimal.Decimal)) and not isinstance(value, bool)


def _box_cut(text: str, width: int) -> str:
    if _box_width(text) <= width:
        return text
    kept = ""
    room = width - _box_width(_BOX_ELLIPSIS)
    for char in text:
        room -= _box_width(char)
        if room < 0:
            break
        kept += char
    return kept + _BOX_ELLIPSIS


def _box_line(cells: list[str], widths: list[int], numeric: list[bool]) -> str:
    padded = []
    for cell, width, number in zip(cells, widths, numeric):
        text = _box_cut(text=cell, width=width)
        space = " " * (width - _box_width(text))
        padded.append(space + text if number else text + space)
    return "│ " + " │ ".join(padded) + " │"


def _box_border(corners: str, widths: list[int]) -> str:
    """``corners``: the left corner, the joint and the right corner."""
    left, joint, right = corners
    return left + joint.join("─" * (width + 2) for width in widths) + right


def _box_layout(result: SlayerResponse, names: list[str],
                rows: list[list[str]]) -> tuple[list[bool], list[int], list[int]]:
    """Per column: whether it holds numbers, its width, and the least width it may shrink to."""
    values = result.positional_rows()
    numeric, widths, least = [], [], []
    for i, (name, number_format) in enumerate(zip(names, result.column_formats())):
        raw = [row[i] for row in values]
        cells = [row[i] for row in rows]
        # With --formatted, a column with a number format already holds text.
        number = number_format is not None or all(value is None or _box_is_number(value) for value in raw)
        width = max(_box_width(name), *(_box_width(cell) for cell in cells))
        # A text column may still hold some numbers, which are never cut.
        numbers = [_box_width(cell) for cell, value in zip(cells, raw) if _box_is_number(value)]
        numeric.append(number)
        widths.append(width)
        least.append(width if number else min(width, max(_box_width(name), _BOX_MIN_TEXT_WIDTH, *numbers)))
    return numeric, widths, least


def _box_fit(widths: list[int], least: list[int]) -> list[int]:
    """On a terminal, lower one shared limit until the table fits, or until text is at its least width."""
    if not sys.stdout.isatty():
        return widths
    room = shutil.get_terminal_size().columns - (3 * len(widths) + 1)
    limit = max(room, _BOX_MIN_TEXT_WIDTH)
    while sum(widths) > room and limit >= _BOX_MIN_TEXT_WIDTH:
        widths = [max(smallest, min(width, limit)) for width, smallest in zip(widths, least)]
        limit -= 1
    return widths


def _print_box(result: SlayerResponse) -> None:
    """The rows as a table with borders: numbers to the right, long text cut to fit a terminal."""
    names = [_box_escape(name) for name in result.columns]
    rows = [[_box_escape(cell) for cell in cells] for cells in result.text_rows()]
    numeric, widths, least = _box_layout(result=result, names=names, rows=rows)
    widths = _box_fit(widths=widths, least=least)
    print(_box_border(corners="┌┬┐", widths=widths))
    print(_box_line(cells=names, widths=widths, numeric=numeric))
    print(_box_border(corners="├┼┤", widths=widths))
    for row in rows:
        print(_box_line(cells=row, widths=widths, numeric=numeric))
    print(_box_border(corners="└┴┘", widths=widths))
    print(f"{result.row_count} row(s)")


def _print_text_result(args: argparse.Namespace, result: SlayerResponse) -> None:
    """A result as text: a box, or `` | ``-separated lines, which an --explain plan always uses."""
    if args.explain:
        print(f"SQL:\n{result.sql}\n")
        print("Query Plan:")
    if not result.data and not result.rows:
        print("No results.")
        return
    if args.format == "box" and not args.explain:
        _print_box(result)
        return
    print(" | ".join(result.columns))
    print(" | ".join("-" * len(c) for c in result.columns))
    for cells in result.text_rows():
        print(" | ".join(cells))
    if not args.explain:
        print(f"\n{result.row_count} row(s)")


def _print_query_result(args: argparse.Namespace, result: SlayerResponse) -> None:
    """A query's or statement's result on stdout, its warnings on stderr."""
    _print_query_warnings(result)

    if args.dry_run:
        print(result.sql)
        return

    if args.formatted:
        result = result.displayed()
    if args.format == "json":
        positional = getattr(args, "result_binding", None) == ResultBinding.SQL.value
        print(encode_json({"columns": result.columns, "rows": result.rows} if positional else result.data, indent=2))
    else:
        _print_text_result(args=args, result=result)


#: What a scratch datasource name is minted from.
_COMPILE_DATASOURCE = "compile"
_STDIN = "standard input"


def _check_compile_forms(args: argparse.Namespace) -> None:
    """Refuse ``slayer compile`` given a flag of the other query form or target, or two readers of standard input,
    before any document is read."""
    if args.sql is not None and args.result_binding is not None:
        _fail("--result-binding does not apply to --sql")
    if args.sql is None and args.parameters is not None:
        _fail("--parameters applies only with --sql")
    if args.connect and args.datasource is None:
        _fail("--connect applies only with --datasource")
    readers = [flag for flag, values in (("--model", args.model), ("--json", [args.json]), ("--sql", [args.sql]))
               for value in values if value == "-"]
    if len(readers) > 1:
        _fail(f"standard input is read once, but {' and '.join(dict.fromkeys(readers))} each name -")


_DOCUMENT_SEPARATOR = re.compile(r"^---[ \t]*(?:#[^\r\n]*)?\r?$", re.MULTILINE)


def _holds_a_document(text: str) -> bool:
    """Whether ``text`` is more than whitespace and comments; one that does not read holds one, its import says why."""
    try:
        return parse_document_text(text) is not None
    except ValueError:
        return True


class _ModelInput(BaseModel):
    """One ``--model`` document: how the user gave it, its text, and their file (``None`` for standard input)."""

    label: str
    text: str
    path: str | None = None


def _model_inputs(paths: Sequence[str]) -> list[_ModelInput]:
    """Each ``--model`` document; ``-`` is standard input, split at its ``---`` separators."""
    out: list[_ModelInput] = []
    for path in paths:
        if path != "-":
            out.append(_ModelInput(label=path, text=_read_document(path), path=path))
            continue
        documents = [d for d in _DOCUMENT_SEPARATOR.split(_statement_text("-")) if _holds_a_document(d)]
        if not documents:
            _fail("--model - read no document from standard input")
        out += [_ModelInput(label=_STDIN if len(documents) == 1 else f"{_STDIN} (document {n})", text=text)
                for n, text in enumerate(documents, start=1)]
    return out


def _document_data(text: str) -> dict:
    """A document's top level; empty for one that does not read (its import reports why)."""
    try:
        data = parse_document_text(text)
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def _declared_name(text: str) -> str | None:
    name = _document_data(text).get("name")
    return name if isinstance(name, str) else None


def _declared_names(text: str) -> list[str]:
    """The model and dataset names a document declares."""
    data = _document_data(text)
    datasets = data.get("datasets")
    entries = [data, *(d for d in datasets if isinstance(d, dict))] if isinstance(datasets, list) else [data]
    return [n for e in entries if isinstance(n := e.get("name"), str)]


def _datasource_document(path: str) -> dict:
    """``--datasource``'s document, whose type must be a compile target."""
    try:
        data = parse_document_text(_read_document(path))
    except ValueError as exc:
        _fail(f"--datasource {path}: {exc}")
    if not isinstance(data, dict):
        _fail(f"--datasource {path} holds no datasource document")
    if data.get("type") not in compile_targets():
        _fail(f"--datasource {path} is of type {data.get('type')!r}, not a Tier-1 type: "
              f"{', '.join(compile_targets())}")
    return data


def _write_datasource_document(*, data: dict, name: str, storage: YAMLStorage) -> None:
    os.makedirs(storage.datasources_dir, exist_ok=True)
    with open(os.path.join(storage.datasources_dir, f"{name}.yaml"), "w", encoding="utf-8") as fh:
        yaml.safe_dump({**data, "name": name}, fh, sort_keys=False, allow_unicode=True)


async def _stored_datasource(*, data: dict, name: str, path: str, storage: YAMLStorage) -> DatasourceConfig:
    """``data`` stored as the scratch store's datasource ``name``, read back as a YAML store reads its datasources."""
    await asyncio.to_thread(_write_datasource_document, data=data, name=name, storage=storage)
    with deprecations_ignored():  # an older document is upgraded on read; there is no store to upgrade
        read = await storage.get_datasource(name)
    if read is None:
        _fail(f"--datasource {path} holds no datasource document")
    return read


@contextlib.contextmanager
def _compile_driver(path: str) -> Generator[None]:
    """A missing driver re-raised naming the ``--datasource`` file, hinting the ``uvx`` run that installs it."""
    try:
        yield
    except MissingDriverError as exc:
        hint = f"uvx --from 'motley-slayer[{exc.install_extra}]' slayer compile …" if exc.install_extra else exc.hint
        raise MissingDriverError(datasource_name=path, ds_type=exc.ds_type, missing=exc.missing, hint=hint,
                                 detail=exc.detail, install_extra=exc.install_extra) from exc


async def _connected_datasource(*, data: dict, name: str, path: str, storage: YAMLStorage) -> None:
    """``--connect``'s datasource stored, its variables read and its driver checked first from the document as
    written."""
    with _compile_driver(path):
        probed = require_driver_as_written(document=data, name=name)
    read = await _stored_datasource(data=data, name=name, path=path, storage=storage)
    try:
        connected = read.resolve_env_vars()
    except UnresolvedEnvironmentVariableError as exc:
        _fail(f"--datasource {path}: unresolved environment variable(s): {', '.join(exc.variables)}")
    if not probed:
        with _compile_driver(path):
            require_driver(connected)


async def _compile_store(args: argparse.Namespace, *, data: dict | None, inputs: Sequence[_ModelInput], name: str,
                         storage: YAMLStorage, scratch: str, engine: SlayerQueryEngine) -> None:
    """The scratch store filled: the target's datasource ``name``, then every ``--model`` document under its own
    name, imported from the user's file (standard input's from a scratch copy)."""
    if data is None:
        await storage.save_datasource(offline_datasource(name=name, ds_type=args.dialect))
    elif args.connect:
        await _connected_datasource(data=data, name=name, path=args.datasource, storage=storage)
    else:
        read = await _stored_datasource(data=offline_document(document=data, name=name), name=name, path=args.datasource,
                                        storage=storage)
        await storage.save_datasource(offline_datasource(
            name=name, ds_type=data["type"], settings=read.model_dump(exclude_none=True)))
    names = [n for i in inputs if (n := _declared_name(i.text)) is not None]
    clashes = sorted({n for n in names if names.count(n) > 1})
    if clashes:
        _fail(f"two --model documents are named {', '.join(repr(n) for n in clashes)}")
    folder = Path(scratch, "stdin")
    for n, model in enumerate(inputs):
        path = Path(model.path) if model.path is not None else folder / f"stdin_{n}.ossie.yaml"
        if model.path is None:
            folder.mkdir(exist_ok=True)
            path.write_text(model.text, encoding="utf-8")
        result = await import_osi(storage=engine.storage, path=path, data_source=name, engine=engine)
        if result.refused or not result.stored:
            _fail(_import_failure(result=result, label=model.label, copy=None if model.path is not None else path.name))


def _import_failure(*, result: OsiImportResult, label: str, copy: str | None) -> str:
    """A refused ``--model`` document's reasons, named as the user gave it; ``copy``, its scratch file's name, never
    shown."""
    reasons = [r.replace(copy, label) if copy is not None else r for refusal in result.refused for r in refusal.reasons]
    if not reasons:
        return f"--model {label}: {result.render_report()}"
    return f"--model {label} is refused: " + "; ".join(reasons)


class _ShownAs(BaseModel):
    """Internal names, each shown to the user as the text given for it."""

    names: dict[str, str]

    def __call__(self, text: str) -> str:
        for name, shown in self.names.items():
            text = text.replace(repr(name), shown).replace(f'"{name}"', shown)
        return text


class _ShownStream:
    """A text stream writing through ``shown``."""

    def __init__(self, inner: Any, shown: _ShownAs) -> None:
        self._inner, self._shown = inner, shown

    def write(self, text: str) -> int:
        return self._inner.write(self._shown(text))

    def __getattr__(self, attribute: str) -> Any:
        return getattr(self._inner, attribute)


class _RenderedFailure(SlayerError):
    """A failure whose error line is already rendered."""


@contextlib.contextmanager
def _output_shown_as(*, shown: _ShownAs, debug: bool) -> Generator[None]:
    """Within the block, stderr and the command's error line show names through ``shown``."""
    inner = sys.stderr
    sys.stderr = _ShownStream(inner=inner, shown=shown)
    try:
        yield
    except Exception as exc:
        if debug:
            raise
        raise _RenderedFailure(shown(_error_line(exc))) from exc
    finally:
        sys.stderr = inner


def _compile_query_args(args: argparse.Namespace) -> argparse.Namespace:
    """``slayer compile``'s query as ``slayer query --dry-run`` takes it."""
    return argparse.Namespace(
        query_json=None, json=args.json, sql=args.sql, parameters=args.parameters, data_source=None, refine=None,
        dry_run=True, explain=False, format="table", conformance=args.conformance,
        result_binding=args.result_binding, variables=args.variables, variables_json=args.variables_json,
    )


@otel.request(surface="cli", token="compile")
def _run_compile(args: argparse.Namespace) -> None:
    """``slayer compile``: the documents in a scratch store, removed on exit, then ``slayer query``'s dry run on an
    offline engine (a connected one with ``--connect``); the configured storage is never opened."""
    variables = _parse_cli_variables(args)
    data = _datasource_document(args.datasource) if args.datasource is not None else None
    inputs = _model_inputs(args.model)
    name = mint(base=_COMPILE_DATASOURCE, taken=[n for i in inputs for n in _declared_names(i.text)])
    target = f"--datasource {args.datasource}" if data is not None else f"--dialect {args.dialect}"
    with tempfile.TemporaryDirectory(prefix="slayer-compile-") as scratch, \
            _output_shown_as(shown=_ShownAs(names={name: target}), debug=args.debug):
        storage = YAMLStorage(base_dir=os.path.join(scratch, "store"), embeddings=False)
        engine = SlayerQueryEngine(storage=storage, offline=not args.connect)
        try:
            engine.run_sync(_compile_store(args, data=data, inputs=inputs, name=name, storage=storage,
                                           scratch=scratch, engine=engine))
            _query_on(_compile_query_args(args), engine=engine, variables=variables)
        finally:
            engine.close()


def _prepare_demo(args, storage, *, stream=None):
    """Ensure the Jaffle Shop demo is set up for a long-running server; raises ``DemoSetupError``.

    Writes status messages to ``stream`` (default: stderr) so stdio-based
    transports (``slayer mcp``) remain protocol-safe.
    """
    out = stream if stream is not None else sys.stderr
    storage_path = _storage_path(args)
    try:
        ds, datasets, db_built = ensure_demo_datasource(
            storage,
            storage_path=storage_path,
            ingest_datasets=True,
            assume_yes=True,
            stream=out,
        )
    except Exception as e:
        raise DemoSetupError(str(e)) from e

    state = "generated" if db_built else "reused"
    print(
        f"Demo ready: {state} {ds.database}; datasource '{ds.name}', "
        f"{len(datasets)} dataset(s) available.",
        file=out,
    )


def _run_serve(args):
    from slayer.api.server import create_app  # ALLOW(import-not-top): boot-path seam — tests inject fakes via sys.modules at call time; keeps FastAPI off non-serve commands

    graphiql = getattr(args, "graphiql", False)
    flags = _server_flags(args)
    storage = _server_storage(args, flags)
    if getattr(args, "demo", False):
        _prepare_demo(args, storage)
    app = create_app(storage=storage, host=args.host, graphiql=graphiql, **flags)

    import uvicorn  # ALLOW(import-not-top): boot-path seam — tests inject fakes via sys.modules at call time; keeps uvicorn off non-serve commands

    server = uvicorn.Server(uvicorn.Config(app, host=args.host, port=args.port))
    if not is_loopback(args.host):
        print(
            f"Warning: serving on {args.host}, which is not loopback; the server has no sign-in, "
            "so anyone who can reach this address can query the data.",
            file=sys.stderr,
        )

    def stop() -> None:
        server.should_exit = True

    _serve_until_terminated(run=server.run, stop=stop)


def _run_mcp(args):
    from slayer.mcp.server import create_mcp_server  # ALLOW(import-not-top): boot-path seam — tests inject fakes via sys.modules at call time; keeps the mcp SDK off non-mcp commands

    flags = _server_flags(args)
    storage = _server_storage(args, flags)
    demo_setup = (lambda: _prepare_demo(args, storage)) if getattr(args, "demo", False) else None
    mcp = create_mcp_server(storage=storage, demo_setup=demo_setup, **flags)
    _serve_until_terminated(run=mcp.run, stop=None)


def _parse_csv_arg(value):
    if not value:
        return None
    return [t for t in (s.strip() for s in value.split(",")) if t]


@otel.request(surface="cli", token="ingest")
def _run_ingest(args):
    engine = SlayerQueryEngine(storage=_resolve_storage(args))
    engine.run_sync(_ingest_workflow(args, engine))


async def _ingest_workflow(args, engine: SlayerQueryEngine) -> None:
    storage = engine.storage
    ds = await storage.get_datasource(args.datasource)
    if ds is None:
        storage_path = _storage_path(args)
        _fail(f"Datasource '{args.datasource}' not found in {storage_path}")

    result = await _ingest_and_print(engine=engine, ds=ds, args=args)
    # A skip means we declined to ingest a perfectly valid object, so it fails
    # the command — `--exclude <name>` is the documented way to make it green.
    # No live object and no model change (e.g. every schema skipped) fails too.
    if (
        result is None
        or result.errors
        or result.skipped
        or not (result.objects or result.additions or result.to_delete)
    ):
        sys.exit(1)


async def _ingest_and_print(*, engine: SlayerQueryEngine, ds: DatasourceConfig, args) -> IdempotentIngestResult | None:
    """Run the idempotent ingest with the CLI scope flags and print it; None when it reported nothing."""
    client = engine.client_for(ds)
    result = await engine_ingestion.ingest_datasource_idempotent(
        datasource=ds,
        storage=engine.storage,
        client=client,
        schemas=split_spelling_list(args.schema) or None if args.schema else None,
        all_schemas=getattr(args, "all_schemas", False),
        include_tables=_parse_csv_arg(args.include),
        exclude_tables=_parse_csv_arg(args.exclude),
        include_views=getattr(args, "include_views", True),
        surface_internals=getattr(args, "surface_internals", False),
    )
    if _ingest_result_is_empty(result):
        print(await _empty_ingest_message(
            schema_name=args.schema or "",
            client=client,
            retry_hint="Try re-running with --schema set to one of these.",
        ))
        return None
    print_ingest_result(result, data_source=ds.name)
    return result


_DriftEntryT = TypeVar("_DriftEntryT", bound=DriftReportEntry)
_T = TypeVar("_T")

_REMOVE_SECTIONS = (
    ("fields", "drop fields"),
    ("metrics", "drop metrics"),
    ("aggregations", "drop aggregations"),
    ("relationships", "drop relationships"),
)


def _format_edit_entry_lines(entry: EditDatasetDelete) -> list[str]:
    lines = [f"EDIT DATASET: {entry.dataset_name} (datasource: {entry.data_source})"]
    for attr, label in _REMOVE_SECTIONS:
        values = getattr(entry.remove, attr)
        if values:
            lines.append(f"  {label}: {', '.join(values)}")
    if entry.remove_filters:
        lines.append("  remove filters: " + "; ".join(entry.remove_filters))
    return lines


_FINDING_KINDS = (NarrowedAccessFinding, RetypeFinding, UntypedFinding, OntologyFinding, RangeKeyFinding,
                  CompleteMemberFinding, SourceNotCheckedFinding)


def _finding_line(
    entry: NarrowedAccessFinding | RetypeFinding | UntypedFinding | OntologyFinding | RangeKeyFinding
    | CompleteMemberFinding | SourceNotCheckedFinding,
) -> str:
    """A report-only finding's one line."""
    if isinstance(entry, NarrowedAccessFinding):
        return (f"NARROWED ACCESS: {entry.dataset_name} (datasource: {entry.data_source}) "
                f"reads {', '.join(entry.narrowed_by)}")
    if isinstance(entry, RetypeFinding):
        return f"RE-TYPE: {entry.summary}"
    if isinstance(entry, UntypedFinding):
        return f"UNTYPED: {entry.summary}"
    if isinstance(entry, OntologyFinding):
        return f"ONTOLOGY {entry.check.upper().replace('_', ' ')}: {entry.summary}"
    if isinstance(entry, RangeKeyFinding):
        return f"RANGE KEY {entry.kind.upper().replace('_', ' ')}: {entry.summary}"
    if isinstance(entry, SourceNotCheckedFinding):
        return f"SOURCE NOT CHECKED: {entry.summary}"
    if entry.error is not None:
        return f"COMPLETE MEMBER NOT CHECKED: composite {entry.dataset_name}: {entry.error}"
    samples = ", ".join(str(s) for s in entry.samples)
    return (f"COMPLETE MEMBER: composite {entry.dataset_name}'s member {entry.member} lacks "
            f"{entry.missing} key(s) other members hold (e.g. {samples})")


def _format_validate_datasets_output(entries: Sequence[DriftReportEntry]) -> str:
    """Render a List[ToDeleteEntry] as human-readable text for CLI output."""
    if not entries:
        return "No drift detected."
    lines: list[str] = []
    for entry in entries:
        if isinstance(entry, _FINDING_KINDS):
            lines.append(_finding_line(entry))
            continue
        if entry.tool == "delete_dataset":
            lines.append(
                f"DELETE DATASET: {entry.dataset_name} (datasource: {entry.data_source})"
            )
        else:
            lines.extend(_format_edit_entry_lines(entry))
        for r in entry.reasons:
            lines.append(f"    - {r.target}: {r.reason}")
    return "\n".join(lines)


def _format_cardinality_report_text(report: RelationshipCardinalityReport, *, indent: str = "") -> str:
    if not report.findings:
        return f"{indent}No relationships found."
    lines: list[str] = []
    for f in report.findings:
        detected = f.detected.value if f.detected else "-"
        stored = f.stored.value if f.stored else "-"
        lines.append(
            f"{indent}{f.dataset} -> {f.to}: detected={detected} "
            f"stored={stored} verdict={f.verdict.value}"
        )
        for c in f.unique_contradictions:
            lines.append(f"{indent}    ! {c}")
        if f.note:
            lines.append(f"{indent}    ({f.note})")
    return "\n".join(lines)


def _indent_block(text: str, *, indent: str = "  ") -> str:
    return "\n".join(f"{indent}{line}" if line else line
                     for line in text.split("\n"))


def _resolve_validate_scope(args: argparse.Namespace, storage: StorageBackend) -> None:
    """Fail fast on a typoed --datasource / --dataset.

    Either would otherwise yield an empty report, indistinguishable from
    "no drift" — and exit 0.
    """
    storage_path = _storage_path(args)
    if args.datasource:
        if run_sync(storage.get_datasource(args.datasource)) is None:
            print(
                f"Datasource '{args.datasource}' not found in {storage_path}",
                file=sys.stderr,
            )
            sys.exit(1)
    dataset = getattr(args, "dataset", None)
    if not dataset:
        return
    identities = run_sync(storage._list_all_dataset_identities())
    # Datasets are keyed by (data_source, name), so an unscoped run matches the
    # name in every datasource that has one.
    if not any(
        name == dataset and (not args.datasource or ds == args.datasource)
        for ds, name in identities
    ):
        where = f"datasource '{args.datasource}'" if args.datasource else storage_path
        print(f"Dataset '{dataset}' not found in {where}", file=sys.stderr)
        sys.exit(1)


async def _validate_each_datasource(
    engine: SlayerQueryEngine, ds_names: list[str],
) -> list[tuple[str, list[DriftReportEntry] | BaseException]]:
    """Validate every datasource concurrently, pairing each result with its name."""
    results = await asyncio.gather(
        *(engine.validate_datasets(data_source=name) for name in ds_names),
        return_exceptions=True,
    )
    return list(zip(ds_names, results))


async def _collect_drift(
    args: argparse.Namespace, engine: SlayerQueryEngine, storage: StorageBackend,
) -> tuple[list[DriftReportEntry], list[tuple[str, BaseException]]]:
    """``(entries, failures)`` for the requested scope, filtered by ``--dataset``.

    Datasources are validated concurrently but attributed one by one:
    ``validate_datasets(None)`` swallows a per-datasource failure, and a
    validation command must not report a clean bill for a datasource it never
    reached.
    """
    if args.datasource:
        ds_names = [args.datasource]
    else:
        ds_names = await storage.list_datasources()

    entries: list[DriftReportEntry] = []
    failures: list[tuple[str, BaseException]] = []
    for ds_name, result in await _validate_each_datasource(engine, ds_names):
        # gather() reports a cancelled child as a CancelledError value; that is
        # cancellation, not a datasource that failed validation.
        if isinstance(result, asyncio.CancelledError):
            raise result
        if isinstance(result, BaseException):
            failures.append((ds_name, result))
        else:
            entries.extend(result)
    return _filter_entries_by_dataset(entries, getattr(args, "dataset", None)), failures


def _filter_entries_by_dataset(entries: list[_DriftEntryT], dataset: str | None) -> list[_DriftEntryT]:
    if not dataset:
        return entries
    return [e for e in entries if e.dataset_name == dataset]


async def _collect_cardinality_report(args: argparse.Namespace, engine: SlayerQueryEngine):
    """Profile relationship arity, or ``None`` when neither cardinality flag is set."""
    persist = bool(getattr(args, "persist_cardinality", False))
    if not (persist or getattr(args, "cardinality", False)):
        return None
    try:
        return await engine.detect_relationship_cardinality(
            data_source=args.datasource,
            dataset=getattr(args, "dataset", None),
            persist=persist,
        )
    except Exception as exc:
        _fail(f"validate-datasets: cardinality profiling failed: {exc}")


async def _collect_all_datasets(args: argparse.Namespace, storage: StorageBackend) -> list:
    """Every dataset in the requested datasource scope (for the relationship-safety audit)."""
    ds_names = [args.datasource] if args.datasource else await storage.list_datasources()
    failures = DocumentLoadFailures()
    return [m for ds in ds_names for m in failures.skip(await storage.load_datasets(data_source=ds))]


async def _collect_relationship_safety_findings(args: argparse.Namespace, storage: StorageBackend) -> list[RelationshipSafetyFinding]:
    """Relationships whose arity is neither declared m:1/1:1 nor structurally proven —
    metrics crossing them broadcast."""
    findings = audit_relationship_safety(datasets=await _collect_all_datasets(args=args, storage=storage))
    if getattr(args, "dataset", None):
        findings = [f for f in findings if f.dataset == args.dataset]
    return findings


def _print_relationship_safety_section(findings: list[RelationshipSafetyFinding]) -> None:
    if not findings:
        return
    print("\nRelationship safety")
    for f in findings:
        print(f"  [{f.data_source}] {f.dataset} → {f.to}: {f.message}")


def _exit_on_scan_failures(report) -> None:
    """A contained scan failure is still work the command did not do."""
    if report is None:
        return
    failed = [
        f for f in report.findings if f.verdict is CardinalityVerdict.SCAN_FAILED
    ]
    if failed:
        print(
            f"{len(failed)} relationship(s) could not be profiled; see scan_failed above.",
            file=sys.stderr,
        )
        sys.exit(1)


def _print_validate_json(*, entries, report, relationship_safety) -> None:
    print(json.dumps({
        "drift": [e.model_dump(mode="json") for e in entries],
        "relationship_safety": [f.model_dump(mode="json") for f in relationship_safety],
        "cardinality": report.model_dump(mode="json") if report else None,
    }, indent=2))


def _print_drift_section(entries, *, headed: bool) -> None:
    """Headers only appear when a cardinality section follows."""
    body = _format_validate_datasets_output(entries)
    print("Schema drift\n" + _indent_block(body) if headed else body)


def _print_cardinality_section(report) -> None:
    print("\nJoin cardinality")
    print(_format_cardinality_report_text(report, indent="  "))


async def _apply_force_clean(
    args: argparse.Namespace, engine: SlayerQueryEngine, entries: Sequence[DriftReportEntry],
    untyped: Sequence[UntypedFinding] = (),
) -> None:
    """Prompt for and apply the drift deletes and the untyped fields' types; exits 1 on residual/errors."""
    changes = [f"{len(entries)} delete(s)"] * bool(entries) + [f"{len(untyped)} type write(s)"] * bool(untyped)
    if not _confirm(
        f"\nApply {' and '.join(changes)} to storage?",
        assume_yes=bool(getattr(args, "yes", False)),
    ):
        print(_ABORTED)
        return

    type_errors = await engine.apply_untyped_findings(untyped)
    for finding in untyped:
        print(f"Typed {finding.dataset_name}.{finding.field} as {finding.live_type.value}.")
    if type_errors:
        print(f"Type write errors ({len(type_errors)}):")
        for err in type_errors:
            print(f"  - {err}")
        if not entries:
            sys.exit(1)
    if not entries:
        return
    result = await engine.apply_drift_deletes(entries)
    print(f"\nApplied {len(result.applied)} entry/entries.")
    if result.errors:
        print(f"Errors ({len(result.errors)}):")
        for err in result.errors:
            print(f"  - {err.tool} {err.dataset_name}: {err.error}")
    # apply_drift_deletes re-validates whole datasources, so scope the residual
    # the same way the report was scoped — out-of-scope drift is not ours.
    residual = _filter_entries_by_dataset(
        result.residual, getattr(args, "dataset", None)
    )
    if residual:
        print("\nResidual drift after apply:")
        print(_format_validate_datasets_output(residual))
        sys.exit(1)
    if result.errors:
        sys.exit(1)
    print("\n✓ no remaining drift")


def _run_validate_datasets(args):
    storage = _resolve_storage(args)
    _resolve_validate_scope(args, storage)
    engine = SlayerQueryEngine(storage=storage)
    engine.run_sync(_validate_datasets_workflow(args, engine))


async def _validate_datasets_workflow(args, engine: SlayerQueryEngine) -> None:
    """Drift, relationship safety, the optional clean and cardinality profiling, all in one event loop."""
    storage = engine.storage
    entries, failures = await _collect_drift(args, engine, storage)
    as_json = getattr(args, "format", "text") == "json"
    wants_cardinality = bool(
        getattr(args, "cardinality", False)
        or getattr(args, "persist_cardinality", False)
    )

    if failures:
        # Report what we did reach, on stdout in the requested format, then
        # fail — profiling a set we could not fully validate would mislead.
        # Relationship safety is skipped: auditing a partially-loaded dataset set lies.
        if as_json:
            _print_validate_json(entries=entries, report=None, relationship_safety=[])
        else:
            _print_drift_section(entries, headed=False)
        for ds_name, exc in failures:
            print(f"Datasource '{ds_name}' failed validation: {exc}", file=sys.stderr)
        sys.exit(1)

    relationship_safety = await _collect_relationship_safety_findings(args, storage)
    if as_json:
        report = await _collect_cardinality_report(args, engine)
        _print_validate_json(entries=entries, report=report, relationship_safety=relationship_safety)
        _exit_on_scan_failures(report)
        return

    _print_drift_section(entries, headed=wants_cardinality)
    _print_relationship_safety_section(relationship_safety)
    # Clean first: profiling a dataset we are about to repair is wasted work.
    deletes = [e for e in entries if not isinstance(e, REPORT_ONLY_FINDINGS)]
    untyped = [e for e in entries if isinstance(e, UntypedFinding)]
    if bool(getattr(args, "force_clean", False)) and (deletes or untyped):
        await _apply_force_clean(args, engine, deletes, untyped)
    report = await _collect_cardinality_report(args, engine)
    if report is not None:
        _print_cardinality_section(report)
    _exit_on_scan_failures(report)


def _run_recommend_population(args):
    storage = _resolve_storage(args)
    engine = SlayerQueryEngine(storage=storage)
    rec = engine.recommend_population_sync(
        args.items, data_source=args.data_source,
        root_hint=getattr(args, "root_hint", None),
    )
    if args.format == "json":
        print(json.dumps(rec.model_dump(mode="json"), indent=2))
    else:
        print(render_recommendation_markdown(rec))


def _run_import_dbt(args):
    engine = SlayerQueryEngine(storage=_resolve_storage(args))
    engine.run_sync(_import_dbt_workflow(args, engine))


async def _import_dbt_workflow(args, engine: SlayerQueryEngine) -> None:
    storage = engine.storage
    include_hidden = bool(args.include_hidden_datasets)
    project = parse_dbt_project(
        args.dbt_project_path,
        include_regular_datasets=include_hidden,
    )

    if not project.semantic_models and not (include_hidden and project.regular_models):
        _fail(f"No semantic models found in {args.dbt_project_path}")

    ds, offline_reason = await _import_datasource(storage, args.datasource)
    if include_hidden and ds is None:
        storage_path = _storage_path(args)
        _fail(
            f"Datasource '{args.datasource}' not found in {storage_path}; "
            "required for --include-hidden-datasets."
        )

    converter = DbtToSlayerConverter(
        project=project,
        data_source=args.datasource,
        include_hidden_datasets=include_hidden,
        target_dialect=ds.type if ds is not None else None,
        offline_reason=offline_reason,
    )
    try:
        if ds is not None:
            await converter.collect_metadata(client=engine.client_for(ds))
        result = converter.convert()
    except UndecidableIdentifierCaseError as exc:
        _fail(str(exc))
    hidden_count = await _save_imported_dbt_datasets(storage=storage, datasets=result.datasets)

    # Grouped, category-keyed conversion report + a severity tally.
    if result.unconverted_metrics or result.warnings:
        print("\nConversion report:")
        print(result.render_report())

    visible_count = len(result.datasets) - hidden_count
    unconverted, dropped = result.tally()
    print(
        f"\nDone: {visible_count} datasets, {hidden_count} hidden, "
        f"{unconverted} unconverted, {dropped} dropped"
    )


async def _import_datasource(storage: StorageBackend, name: str) -> tuple[DatasourceConfig | None, str | None]:
    """``(config, offline reason)`` for an importer's ``--datasource``, best-effort."""
    try:
        ds = await storage.get_datasource(name)
    except Exception as exc:  # noqa: BLE001 — an import still completes without its datasource
        return None, f"datasource {name!r} could not be resolved: {type(exc).__name__}"
    if ds is None:
        return None, f"datasource {name!r} is not configured"
    return ds, None


async def _save_imported_dbt_datasets(*, storage: StorageBackend, datasets: list[SlayerDataset]) -> int:
    """Save and report each imported dataset; returns the hidden count."""
    hidden_count = 0
    failed = await storage.save_datasets(datasets, stop_at_first_failure=True)
    for dataset in datasets:
        if failed and dataset.name == failed[0].name:
            raise failed[0].error
        suffix = _HIDDEN_SUFFIX if dataset.hidden else ""
        if dataset.hidden:
            hidden_count += 1
        print(
            f"Imported dataset: {dataset.name}{suffix} "
            f"({len(dataset.fields)} fields, {len(dataset.metrics)} metrics)"
        )
    return hidden_count


def _run_import_cube(args):
    engine = SlayerQueryEngine(storage=_resolve_storage(args))
    engine.run_sync(_import_cube_workflow(args, engine))


async def _import_cube_workflow(args, engine: SlayerQueryEngine) -> None:
    storage = engine.storage
    project, parse_issues = parse_cube_project(args.cube_project_path)

    if not project.cubes and not project.views:
        _fail(f"No cubes or views found in {args.cube_project_path}")

    ds, offline_reason = await _import_datasource(storage, args.datasource)
    converter = CubeToSlayerConverter(
        project=project, data_source=args.datasource, parse_issues=parse_issues,
        honor_required_meta=not args.ignore_required_meta,
        target_dialect=ds.type if ds is not None else None, offline_reason=offline_reason,
    )
    try:
        if ds is not None:
            await converter.collect_metadata(client=engine.client_for(ds))
        result = converter.convert()
    except UndecidableIdentifierCaseError as exc:
        _fail(str(exc))
    failed = await storage.save_datasets(result.datasets)  # one bad dataset doesn't abort the import
    for failure in failed:
        result.report.add(CubeConversionIssue(
            category=CubeIssueCategory.SAVE_FAILED, severity="error", cube=failure.name,
            message=f"Failed to save dataset '{failure.name}': {failure.error}"))
    saved = len(result.datasets) - len(failed)

    _print_cube_import_summary(result, include_hidden=args.include_hidden)
    report_path = _write_cube_report(result, args)
    print(
        f"\nDone: {saved} of {result.report.dataset_count} datasets saved "
        f"({result.report.hidden_count} hidden, {result.report.view_count} views), "
        f"{len(result.report.issues)} report issues. Report: {report_path}"
    )


def _print_cube_import_summary(result: CubeConversionResult, *, include_hidden: bool) -> None:
    for dataset in result.datasets:
        if dataset.hidden and not include_hidden:
            continue
        suffix = _HIDDEN_SUFFIX if dataset.hidden else ""
        kind = " (view)" if (dataset.meta or {}).get("cube_kind") == "view" else ""
        print(
            f"Imported dataset: {dataset.name}{kind}{suffix} "
            f"({len(dataset.fields)} fields, {len(dataset.metrics)} metrics)"
        )
    for severity in ("error", "warning", "info"):
        for issue in result.report.by_severity(severity):
            print(f"  {severity.upper()} [{issue.category.value}/{issue.context}]: {issue.message}")


def _import_report_path(args, *, default_name: str) -> str:
    """``--report``, else ``default_name`` beside the storage."""
    return args.report or os.path.join(storage_base_dir(_storage_path(args)), default_name)


def _write_cube_report(result, args) -> str:
    report_path = _import_report_path(args, default_name="cube_import_report.json")
    # Report path is an intended, user-specified CLI output location.
    os.makedirs(os.path.dirname(report_path) or ".", exist_ok=True)  # NOSONAR(S8707)
    with open(report_path, "w", encoding="utf-8") as fh:  # NOSONAR(S8707)
        fh.write(result.report.model_dump_json(indent=2))
    return report_path


def _pairs(values: list[str], *, flag: str, what: str) -> dict[str, str]:
    """``NAME=VALUE`` arguments of ``flag`` as a mapping; a malformed one fails the command."""
    out: dict[str, str] = {}
    for value in values:
        name, sep, target = value.partition("=")
        if not sep or not name.strip() or not target.strip():
            _fail(f"{flag} takes NAME={what}; got {value!r}.")
        out[name.strip()] = target.strip()
    return out


def _run_import_lookml(args):
    connections = _pairs(args.connection, flag="--connection", what="DATASOURCE")
    project_paths = {name: Path(path) for name, path in
                     _pairs(args.project_path, flag="--project-path", what="DIRECTORY").items()}
    if args.datasource is None and not connections:
        _fail("import-lookml needs --datasource, or one --connection LOOKER_CONNECTION=DATASOURCE per connection.")
    project = resolve_lookml_project(args.lookml_project_path, project_paths=project_paths)
    if not project.lookml_files:
        _fail(f"No LookML (.lkml) files found in {args.lookml_project_path}")
    declared = sorted({m.connection or "" for m in project.models})
    if not connections and len(declared) > 1:
        _fail(f"The project's models use the Looker connections {', '.join(map(repr, declared))}; map each with "
              f"--connection LOOKER_CONNECTION=DATASOURCE.")
    engine = SlayerQueryEngine(storage=_resolve_storage(args))
    result = LookmlImportResult()
    for notice in project.notices:
        result.report.add_notice(notice)
    groups = models_by_datasource(project, datasource=args.datasource, connections=connections, report=result.report)
    try:
        engine.run_sync(import_lookml_project(engine=engine, groups=groups, result=result))
    except UndecidableIdentifierCaseError as exc:
        _fail(str(exc))
    finally:
        engine.close()
    report_path = Path(_import_report_path(args, default_name="lookml_import_report.json"))
    write_lookml_report(result.report, report_path)
    _print_lookml_import_summary(result, report_path=report_path)


def _print_lookml_import_summary(result: LookmlImportResult, *, report_path: Path) -> None:
    for dataset in result.saved:
        kind = " (explore)" if dataset.composite is not None else ""
        hidden = _HIDDEN_SUFFIX if dataset.hidden else ""
        print(f"Imported dataset: {dataset.name}{kind}{hidden} "
              f"({len(dataset.fields)} fields, {len(dataset.metrics)} metrics)")
    counts = result.report.counts()
    print(f"\nDone: {len(result.saved)} datasets saved; report: {counts['dropped']} dropped, "
          f"{counts['adapted']} adapted, {counts['unconverted']} unconverted, {counts['info']} info "
          f"({report_path}).")


def _run_import_osi(args):
    engine = SlayerQueryEngine(storage=_resolve_storage(args))
    engine.run_sync(_import_osi_workflow(args, engine))


def _export_document(args: _ExportOsiArgs) -> None:
    """``export-osi --ontology`` / ``--mapping``: the stored text, as JSON for a ``.json`` output file."""
    if args.ontology is not None and (args.datasource is not None or args.datasets or args.mapping is not None):
        _fail("--ontology exports one stored ontology; it takes no --datasource, --datasets or --mapping.")
    if args.mapping is not None and (args.datasource is None or args.datasets):
        _fail("--mapping exports one stored mapping of --datasource; give --datasource and no --datasets.")
    engine = SlayerQueryEngine(storage=_resolve_storage(args))
    try:
        if args.ontology is not None:
            text = engine.run_sync(export_ontology(storage=engine.storage, name=args.ontology))
        else:
            text = engine.run_sync(export_ontology_mapping(storage=engine.storage, data_source=str(args.datasource),
                                                           name=str(args.mapping)))
    except (OsiExportError, ValueError) as exc:
        _fail(str(exc).splitlines()[0])
    finally:
        engine.close()
    if args.out.endswith(_JSON_SUFFIX):
        text = json.dumps(parse_document_text(text), indent=2, ensure_ascii=False) + "\n"
    # The output path is an intended, user-specified CLI location.
    with open(args.out, "w", encoding="utf-8", newline="") as fh:  # NOSONAR(S8707)
        fh.write(text)
    print(f"Exported {args.ontology or args.mapping} to {args.out}")


def _write_export(result: Any, *, out: str) -> None:
    """A flat export's document written to ``out``: JSON when it ends in ``.json``, YAML otherwise."""
    if out.endswith(_JSON_SUFFIX):
        text = json.dumps(result.document, indent=2, ensure_ascii=False) + "\n"
    else:
        text = result.text or dump_yaml(result.document)
    # The output path is an intended, user-specified CLI location.
    with open(out, "w", encoding="utf-8") as fh:  # NOSONAR(S8707)
        fh.write(text)
    print(f"Exported {len(result.document['datasets'])} datasets to {out}")


def _run_export_osi(args: _ExportOsiArgs):
    if args.ontology is not None or args.mapping is not None:
        _export_document(args)
        return
    if args.datasource is None:
        _fail("export-osi needs --datasource, --ontology or --mapping.")
    engine = SlayerQueryEngine(storage=_resolve_storage(args))
    split = args.layout == "split"
    try:
        result = engine.run_sync(export_osi(engine=engine, datasource=args.datasource, datasets=args.datasets,
                                            extensions=not args.no_extensions, layout=args.layout,
                                            out=Path(args.out) if split else None))
    except OsiExportError as exc:
        _fail(str(exc))
    if split:
        print(f"Exported {len(result.document['datasets'])} datasets to {args.out} as {len(result.files)} files")
    else:
        _write_export(result, out=args.out)
    if result.entries:
        print("\nExport report:")
        print(result.render_report())


async def _import_osi_workflow(args, engine: SlayerQueryEngine) -> None:
    if await engine.storage.get_datasource(args.datasource) is None:
        _fail(f"Datasource '{args.datasource}' not found in {_storage_path(args)}.")
    try:
        result = await import_osi(storage=engine.storage, path=args.osi_path, data_source=args.datasource,
                                  engine=engine)
    except FileNotFoundError as exc:
        _fail(str(exc))
    for kind, names in (("ontology", result.ontologies), ("semantic model", result.stored),
                        ("mapping", result.mappings)):
        for name in names:
            print(f"Stored {kind}: {name}")
    if result.refused or result.entries:
        print("\nImport report:")
        print(result.render_report())
    stored = len(result.ontologies) + len(result.stored) + len(result.mappings)
    print(f"\nDone: {stored} stored, {len(result.refused)} refused")
    for refusal in result.refused:
        print(f"Refused {Path(refusal.file).name}: {'; '.join(refusal.reasons)}", file=sys.stderr)
    if result.refused:
        sys.exit(1)


def _run_ossie_roundtrip(args) -> None:
    """Import ``args.input`` into scratch storage, export it to ``args.output``; the user's storage is never opened."""
    with tempfile.TemporaryDirectory(prefix="slayer-ossie-roundtrip-") as scratch:
        engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=scratch))
        try:
            text = engine.run_sync(_roundtrip(engine, source=args.input, scratch=scratch))
        finally:
            engine.close()
    if args.output.endswith(_JSON_SUFFIX):
        text = json.dumps(parse_document_text(text), indent=2, ensure_ascii=False) + "\n"
    # The output path is an intended, user-specified CLI location.
    with open(args.output, "w", encoding="utf-8") as fh:  # NOSONAR(S8707)
        fh.write(text)
    print(f"Round-tripped {args.input} to {args.output}")


async def _roundtrip(engine: SlayerQueryEngine, *, source: str, scratch: str) -> str:
    name = "ossie_roundtrip"
    await engine.storage.save_datasource(DatasourceConfig(name=name, type="duckdb",
                                                          database=os.path.join(scratch, "scratch.duckdb")))
    try:
        result = await import_osi(storage=engine.storage, path=source, data_source=name, engine=engine)
    except FileNotFoundError as exc:
        _fail(str(exc))
    if result.refused or not result.stored:
        _fail(result.render_report())
    try:
        exported = await export_osi(engine=engine, datasource=name)
    except OsiExportError as exc:
        _fail(str(exc))
    return exported.text or dump_yaml(exported.document)


def _datasets_list(storage: StorageBackend, args) -> None:
    names = run_sync(storage.list_datasets())
    usage_reporting.observe_dataset_count(len(names))
    builtins = [m for ds in run_sync(storage.list_datasources()) for m in run_sync(storage.builtin_datasets(ds))]
    if not names and not builtins:
        print("No datasets found.")
        return
    datasets = {m.name: m for m in DocumentLoadFailures().skip(run_sync(storage.load_datasets()))}
    for name in names:
        dataset = datasets.get(name)
        if dataset is None or dataset.hidden:
            continue
        desc = f"  — {dataset.description}" if dataset.description else ""
        print(f"{name}{desc}")
    for dataset in builtins:
        print(f"{dataset.name}  — {dataset.description}")


def _datasets_show(storage: StorageBackend, args) -> None:
    dataset = run_sync(storage.get_dataset_or_builtin(args.name))
    if dataset is None:
        _fail(f"Dataset '{args.name}' not found.")
    data = dataset.model_dump(mode="json", exclude_none=True)
    print(yaml.dump(data, sort_keys=False, default_flow_style=False).rstrip())


def _datasets_create(storage, args) -> None:
    data = parse_document_text(Path(args.file).read_text(encoding="utf-8"))
    # Route through engine.save_model so query-backed datasets get cache
    # populated (and user-supplied cache fields are rejected).
    engine = SlayerQueryEngine(storage=storage)
    data = engine.run_sync(dataset_input(engine, data))
    dataset = refuse_document_index_input(SlayerDataset.model_validate(data))
    engine.run_sync(engine.save_dataset(dataset))
    print(f"Created dataset '{dataset.name}'.")


def _datasets_delete(storage: StorageBackend, args) -> None:
    if not run_sync(storage.delete_dataset(args.name)):
        _fail(f"Dataset '{args.name}' not found.")
    print(f"Deleted dataset '{args.name}'.")


_DATASETS_COMMANDS = {"list": _datasets_list, "show": _datasets_show, "create": _datasets_create, "delete": _datasets_delete}


def _run_datasets(args):
    storage = _resolve_storage(args)
    handler = _DATASETS_COMMANDS.get(args.datasets_command)
    if handler is None:
        _fail("usage: slayer datasets {list,show,create,delete}")
    handler(storage, args)


def _semantic_models_list(storage: StorageBackend, args) -> None:
    found = run_sync(storage.list_semantic_models(data_source=args.datasource))
    if not found:
        print("No semantic models found.")
    for ds, name in found:
        datasets = run_sync(storage.semantic_model_members(name, data_source=ds))
        print(f"{ds}.{name}: {', '.join(datasets) or '(no datasets)'}")


def _semantic_models_show(storage: StorageBackend, args) -> None:
    text = run_sync(storage.get_semantic_model_text(args.name, data_source=args.datasource))
    if text is None:
        _fail(f"Semantic model '{args.name}' not found.")
    print(text, end="" if text.endswith("\n") else "\n")


def _semantic_models_delete(storage: StorageBackend, args) -> None:
    if not _confirm(f"Delete semantic model '{args.name}' and its datasets?", assume_yes=args.yes):
        print(_ABORTED)
        return
    if not run_sync(storage.delete_semantic_model(args.name, data_source=args.datasource)):
        _fail(f"Semantic model '{args.name}' not found.")
    print(f"Deleted semantic model '{args.name}'.")


def _names_arg(value: str | None) -> list[str] | None:
    return [n.strip() for n in value.split(",") if n.strip()] if value else None


def _semantic_models_create(storage: StorageBackend, args) -> None:
    if (args.file is None) == (args.datasets is None):
        _fail("Give --file or --datasets.")
    content = Path(args.file).read_text(encoding="utf-8") if args.file else None
    _refused(storage.create_semantic_model(data_source=args.datasource, name=args.name, content=content,
                                           datasets=_names_arg(args.datasets), layout=args.layout))
    print(f"Created semantic model '{args.name}'.")


def _semantic_models_edit(storage: StorageBackend, args) -> None:
    metrics = None
    if args.metrics:
        metrics = parse_document_text(Path(args.metrics).read_text(encoding="utf-8"))
        if not isinstance(metrics, list):
            _fail("--metrics must hold a list of metrics.")
    edits = {"description": args.description} if args.description is not None else {}
    _refused(storage.edit_semantic_model(args.name, data_source=args.datasource, metrics=metrics,
                                         remove_metrics=_names_arg(args.remove_metrics),
                                         add_datasets=_names_arg(args.add_datasets), layout=args.layout, **edits))
    print(f"Edited semantic model '{args.name}'.")


_SEMANTIC_MODELS_COMMANDS = {"list": _semantic_models_list, "show": _semantic_models_show,
                             "create": _semantic_models_create, "edit": _semantic_models_edit,
                             "delete": _semantic_models_delete}


def _run_semantic_models(args):
    storage = _resolve_storage(args)
    handler = _SEMANTIC_MODELS_COMMANDS.get(args.semantic_models_command)
    if handler is None:
        _fail("usage: slayer semantic-models {list,show,create,edit,delete}")
    handler(storage, args)


def _refused(call: Coroutine[Any, Any, _T]) -> _T:
    """Run ``call``; a refusal fails the command on one line listing every reason."""
    try:
        return run_sync(call)
    except ValueError as exc:
        reasons = getattr(exc, "reasons", None)
        _fail(str(exc).splitlines()[0] + (f" {'; '.join(map(str, reasons))}" if reasons else ""))


def _own_name(text: str) -> str:
    try:
        return document_name(text)
    except ValueError as exc:
        _fail(f"The document has no name to store it under: {exc}")


def _read_document(path: str) -> str:
    try:
        with open(path, encoding="utf-8", newline="") as fh:  # NOSONAR(S8707) — the file the CLI user names
            return fh.read()
    except OSError as exc:
        _fail(f"Cannot read {path}: {exc.strerror or exc}")


def _ontologies_list(storage: StorageBackend, _args) -> None:
    names = run_sync(storage.list_ontologies())
    print("\n".join(names) if names else "No ontologies found.")


def _ontologies_show(storage: StorageBackend, args) -> None:
    text = _refused(storage.get_ontology_text(args.name))
    if text is None:
        _fail(f"Ontology '{args.name}' not found.")
    sys.stdout.write(text)


def _ontologies_save(storage: StorageBackend, args) -> None:
    text = _read_document(args.file)
    name = args.name if getattr(args, "name", None) else _own_name(text)
    notes: list[SlayerWarning] = []
    _refused(storage.save_ontology_text(name=name, text=text, warnings_out=notes))
    print(f"Stored ontology '{name}'.")
    _print_save_warnings(notes)
    _refresh_concepts(storage)


def _ontologies_delete(storage: StorageBackend, args) -> None:
    if not _confirm(f"Delete ontology '{args.name}'?", assume_yes=args.yes):
        print(_ABORTED)
        return
    if not _refused(storage.delete_ontology(args.name)):
        _fail(f"Ontology '{args.name}' not found.")
    print(f"Deleted ontology '{args.name}'.")
    _refresh_concepts(storage)


def _mappings_list(storage: StorageBackend, args) -> None:
    identities = run_sync(storage.list_ontology_mappings(args.datasource))
    if not identities:
        print("No ontology mappings found.")
    for ds, name in identities:
        problems = run_sync(storage.ontology_mapping_problems(name, ds))
        print(f"{ds}.{name}" + (f"  (unresolved: {'; '.join(problems)})" if problems else ""))


def _mappings_show(storage: StorageBackend, args) -> None:
    text = _refused(storage.get_ontology_mapping_text(args.name, args.datasource))
    if text is None:
        _fail(f"Mapping '{args.name}' not found in datasource '{args.datasource}'.")
    sys.stdout.write(text)


def _mappings_save(storage: StorageBackend, args) -> None:
    text = _read_document(args.file)
    name = args.name if getattr(args, "name", None) else _own_name(text)
    warnings_out: list[SlayerWarning] = []
    notes = _refused(storage.save_ontology_mapping_text(data_source=args.datasource, name=name, text=text,
                                                        warnings_out=warnings_out))
    print(f"Stored mapping '{name}' in datasource '{args.datasource}'.")
    for note in notes:
        print(note)
    _print_save_warnings(warnings_out)
    _refresh_concepts(storage, data_source=args.datasource)


def _refresh_concepts(storage: StorageBackend, *, data_source: str | None = None) -> None:
    for warning in run_sync(SearchService(storage=storage).refresh_after_concept_change(data_source)):
        print(f"Warning: {warning}")


def _print_save_warnings(notes: list[SlayerWarning]) -> None:
    for note in notes:
        print(f"Warning: {note.human_message()}")


def _mappings_delete(storage: StorageBackend, args) -> None:
    if not _confirm(f"Delete mapping '{args.name}' of datasource '{args.datasource}'?", assume_yes=args.yes):
        print(_ABORTED)
        return
    if not _refused(storage.delete_ontology_mapping(args.name, args.datasource)):
        _fail(f"Mapping '{args.name}' not found in datasource '{args.datasource}'.")
    print(f"Deleted mapping '{args.name}'.")
    _refresh_concepts(storage, data_source=args.datasource)


_DOCUMENT_COMMANDS = {
    "ontologies": {"list": _ontologies_list, "show": _ontologies_show, "create": _ontologies_save,
                   "replace": _ontologies_save, "delete": _ontologies_delete},
    "ontology-mappings": {"list": _mappings_list, "show": _mappings_show, "create": _mappings_save,
                          "replace": _mappings_save, "delete": _mappings_delete},
}


def _run_ontology_documents(args) -> None:
    commands = _DOCUMENT_COMMANDS[args.command]
    handler = commands.get(args.document_command)
    if handler is None:
        _fail(f"usage: slayer {args.command} {{{','.join(commands)}}}")
    handler(_resolve_storage(args), args)


def _datasources_list(storage: StorageBackend, args) -> None:
    names = run_sync(storage.list_datasources())
    if not names:
        usage_reporting.observe_datasources([])
        print("No datasources found.")
        return
    loaded = []
    for name in names:
        try:
            ds = run_sync(storage.get_datasource(name))
        except ValueError:  # a document that fails to load: an error in place of its type
            print(f"{name}  (ERROR: invalid datasource config)")
            continue
        ds_type = ds.type if ds and ds.type else "unknown"
        print(f"{name}  ({ds_type})")
        if ds is not None:
            loaded.append(ds)
    usage_reporting.observe_datasources(loaded)


def _datasource_or_exit(storage: StorageBackend, name: str) -> DatasourceConfig:
    ds = run_sync(storage.get_datasource(name))
    if ds is None:
        _fail(f"Datasource '{name}' not found.")
    return ds


def _datasources_show(storage, args) -> None:
    data = _datasource_or_exit(storage, args.name).shown(mask="********")
    print(yaml.dump(data, sort_keys=False, default_flow_style=False).rstrip())


def _datasources_delete(storage, args) -> None:
    if not run_sync(storage.delete_datasource(args.name)):
        _fail(f"Datasource '{args.name}' not found.")
    print(f"Deleted datasource '{args.name}'.")


def _datasources_test(storage, args) -> None:
    ds = _datasource_or_exit(storage, args.name)
    engine = SlayerQueryEngine(storage=storage)
    try:
        engine.run_sync(engine.client_for(ds).ping())
        print(f"OK — connected to '{args.name}' ({ds.type}).")
    except Exception as e:
        print(f"FAILED — {e}", file=sys.stderr)
        sys.exit(1)


def _datasources_create(storage, args) -> None:
    _run_datasources_create(args, storage)


_DATASOURCES_COMMANDS = {
    "list": _datasources_list, "show": _datasources_show, "create": _datasources_create,
    "delete": _datasources_delete, "test": _datasources_test,
    "refresh-samples": _datasources_refresh_samples,
}


def _run_datasources(args):
    storage = _resolve_storage(args)
    handler = _DATASOURCES_COMMANDS.get(args.datasources_command)
    if handler is None:
        _fail("usage: slayer datasources {list,show,create,delete,test,refresh-samples}")
    handler(storage, args)


def _parse_connection_string(url: str) -> tuple[str, str]:
    """Parse a database URL into (type, derived_name).

    - Strips any ``+driver`` suffix from the scheme (``mysql+pymysql`` → ``mysql``).
    - Normalizes ``postgresql`` → ``postgres``.
    - For file-based backends (sqlite, duckdb), the derived name is the file stem.
    - For networked backends, the derived name is the database portion of the path.

    Raises ``ValueError`` if the scheme is missing or no name can be derived.
    """
    parsed = urlparse(url)
    if not parsed.scheme:
        raise ValueError(f"Connection string '{url}' is missing a scheme (e.g. postgresql://…)")

    ds_type = parsed.scheme.split("+", 1)[0].lower()
    if ds_type == "postgresql":
        ds_type = "postgres"

    if ds_type in ("sqlite", "duckdb"):
        # Path may start with ``/`` (netloc empty) or be relative.
        raw_path = parsed.path or parsed.netloc
        if not raw_path:
            raise ValueError(
                f"Cannot derive a name from '{url}': no file path provided. Pass --name explicitly."
            )
        stem = os.path.splitext(os.path.basename(raw_path.rstrip("/")))[0]
        if not stem:
            raise ValueError(
                f"Cannot derive a name from '{url}': empty filename. Pass --name explicitly."
            )
        return ds_type, stem

    # Snowflake connection_name sentinel URL has no path segment —
    # all routing lives in the query string + the TOML profile. Use the
    # connection_name itself as the derived datasource name fallback so
    # ``slayer datasources create "snowflake://?connection_name=default"``
    # works without --name.
    if ds_type == "snowflake":
        connection_name = ""
        if parsed.query:
            params = parse_qs(parsed.query)
            connection_name = (params.get("connection_name") or [""])[0]
        if connection_name:
            return ds_type, connection_name
        # Inline form: snowflake://user:pw@account/db/schema?warehouse=... —
        # take the first path segment (database) like other networked dialects.

    # Networked: take the first non-empty path segment (Postgres/MySQL/ClickHouse all put db there).
    segments = [s for s in parsed.path.split("/") if s]
    if not segments:
        raise ValueError(
            f"Cannot derive a name from '{url}': no database in path. Pass --name explicitly."
        )
    return ds_type, segments[0]


def _confirm(prompt: str, *, assume_yes: bool) -> bool:
    """Yes/no prompt. Returns True if user confirms or ``assume_yes`` is set.

    Aborts (returns False) on a non-tty when ``assume_yes`` is not set — the caller
    should treat that as a declined confirmation.
    """
    if assume_yes:
        return True
    if not sys.stdin.isatty():
        print(f"{prompt} (non-interactive session; pass --yes to proceed)")
        return False
    try:
        answer = input(f"{prompt} [y/N] ").strip().lower()
    except EOFError:
        return False
    return answer in ("y", "yes")


@otel.request(surface="cli", token="datasources.create")  # NOSONAR(S6418) — usage-operation name, not a secret
def _run_datasources_create(args, storage):
    if (args.connection_string or "").strip().lower() == "demo":
        _run_datasources_create_demo(args, storage)
        return

    try:
        ds_type, derived_name = _parse_connection_string(args.connection_string)
    except ValueError as e:
        _fail(str(e))

    name = args.name or derived_name
    schema_list = split_spelling_list(args.schema) if args.schema else None
    # Persist ``schema_name`` only for a single explicit schema — a multi-schema
    # or --all-schemas request has no one default schema to record (D-7).
    persisted_schema = schema_list[0] if (schema_list and len(schema_list) == 1) else None
    try:
        ds = DatasourceConfig.model_validate(
            {
                "name": name,
                "type": ds_type,
                "connection_string": args.connection_string,
                "description": args.description,
                "schema_name": persisted_schema,
                "granularities": getattr(args, "granularities", None) or [],
                "time_zone": getattr(args, "time_zone", None),
            }
        )
    except ValueError as e:
        _fail(str(e))

    existing = run_sync(storage.get_datasource(name))
    if existing is not None and not _confirm(
        f"Datasource '{name}' already exists. Overwrite?", assume_yes=args.yes
    ):
        print("Aborted.", file=sys.stderr)
        sys.exit(1)

    try:
        run_sync(storage.save_datasource(ds))
    except ValueError as e:
        _fail(str(e))
    print(f"Created datasource '{ds.name}' ({ds.type}).")

    if args.ingest:
        _create_ingest_and_report(args=args, ds=ds, storage=storage)


def _create_ingest_and_report(*, args, ds, storage) -> None:
    """Idempotently ingest a freshly-created datasource; exit stays 0 on any reported outcome."""
    engine = SlayerQueryEngine(storage=storage)
    live_ds = run_sync(storage.get_datasource(ds.name)) or ds
    try:
        engine.run_sync(_ingest_and_print(engine=engine, ds=live_ds, args=args))
    except Exception as e:
        _fail(f"Ingestion failed: {e}")


def _ingest_scope_flags(args) -> list[str]:
    """The ingestion-scope flags given on ``datasources create``."""
    given = {
        "--schema": getattr(args, "schema", None) is not None,
        "--all-schemas": getattr(args, "all_schemas", False),
        "--include": getattr(args, "include", None) is not None,
        "--exclude": getattr(args, "exclude", None) is not None,
        "--no-views": not getattr(args, "include_views", True),
        "--surface-internals": getattr(args, "surface_internals", False),
    }
    return [flag for flag, on in given.items() if on]


def _run_datasources_create_demo(args, storage):  # NOSONAR S3776 — linear demo-bootstrap flow (build → confirm → save → optional ingest); branches are sequential UX guards, not nested logic
    scope = _ingest_scope_flags(args)
    if scope:
        _fail(f"{', '.join(scope)} cannot be used with the demo, which always ingests all of its tables.")
    storage_path = _storage_path(args)
    name = args.name or DEMO_NAME
    db_path = resolve_demo_db_path(storage_path)
    try:
        ds = DatasourceConfig.model_validate(
            {
                "name": name,
                "type": "duckdb",
                "database": db_path,
                "description": args.description or "Jaffle Shop demo (synthetic data via jafgen)",
                "granularities": getattr(args, "granularities", None) or [],
                "time_zone": getattr(args, "time_zone", None),
            }
        )
    except ValueError as e:
        _fail(str(e))

    try:
        years = None if args.years is None else max(1, args.years)
        db_built = build_jaffle_shop(db_path=db_path, years=years, stream=sys.stderr)
    except Exception as e:
        _fail(f"Failed to build Jaffle Shop demo: {e}")

    if db_built:
        print(f"Generated Jaffle Shop DuckDB at {db_path}")
    else:
        print(f"Reusing existing Jaffle Shop DuckDB at {db_path}")

    existing = run_sync(storage.get_datasource(name))
    if existing is not None and not _confirm(
        f"Datasource '{name}' already exists. Overwrite?", assume_yes=args.yes
    ):
        print("Aborted.", file=sys.stderr)
        sys.exit(1)

    try:
        run_sync(storage.save_datasource(ds))
    except ValueError as e:
        _fail(str(e))
    print(f"Created datasource '{ds.name}' (duckdb).")

    if not args.ingest:
        print("Run with --ingest to also auto-generate datasets.")
        return

    try:
        demo = ingest_demo_datasets(storage=storage, datasource=ds)
    except Exception as e:
        _fail(f"Ingestion failed: {e}")
    print_ingest_result(demo.ingest, data_source=ds.name)


def _load_query_arg(value):
    """A CLI ``--query`` argument, inline or ``@/path/to/file``: JSON (text starting with ``{`` or ``[``) as its
    parsed value, else the text itself, a SLayer SQL statement the service layer converts."""
    if value.startswith("@"):
        path = value[1:]
        if not os.path.exists(path):
            _fail(f"Query file not found: {path}")
        with open(path) as f:  # NOSONAR(S8707) — reading the file the CLI user names is the feature
            text = f.read()
    else:
        text = value
    if not text.lstrip().startswith(("{", "[")):
        return text
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        _fail(f"invalid JSON for query argument: {exc}")


def _run_memory_save(args, service):
    if not args.entities and not args.query and not link_targets(args.learning):
        _fail("--entities or --query must be supplied (one or the other), unless the learning links an entity.")
    if args.entities and args.query:
        _fail("--entities and --query are mutually exclusive.")
    linked = None
    if args.entities:
        linked = [e.strip() for e in args.entities.split(",") if e.strip()]
    elif args.query:
        linked = _load_query_arg(args.query)
    response = run_sync(
        service.save_memory(
            learning=args.learning,
            linked_entities=linked,
            id=getattr(args, "id", None),
            description=getattr(args, "description", None),
        )
    )
    print(f"Saved memory {response.memory_id}.")
    if response.resolved_entities:
        print("Resolved entities: " + ", ".join(response.resolved_entities))
    for rewrite in response.rewritten_links:
        print(f"Link {rewrite.given} stored as {rewrite.canonical}.")
    for warning in unshown(response.warnings):
        print(f"Warning: {warning}")


def _run_memory_forget(args, service):
    response = run_sync(service.forget_memory(identifier=args.id))
    print(f"Forgot memory {response.deleted_id}.")


_MEMORY_DISPATCH = {
    "save": _run_memory_save,
    "forget": _run_memory_forget,
}


def _run_memory(args):
    """Dispatcher for ``slayer memory <save|forget>``. Memory retrieval
    is handled by ``slayer search``."""
    handler = _MEMORY_DISPATCH.get(args.memory_command)
    if handler is None:
        _fail("usage: slayer memory {save,forget}")
    storage = _resolve_storage(args)
    handler(args, MemoryService(storage=without_help_rows(storage),
                                statement_queries=statement_queries(SlayerQueryEngine(storage=storage))))


if __name__ == "__main__":
    main()
