"""Spec: mcp/query-tool › A JSON reply's warnings carry their sentence and no empty field.

Both flavours, with ``explain`` and ``dry_run``, every warning kind; markdown, csv and the REST door unchanged.
"""

from __future__ import annotations

import contextlib
import json
import types
from collections.abc import AsyncGenerator
from enum import Enum
from pathlib import Path
from typing import Any, Literal, Union, get_args, get_origin

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel, TypeAdapter

from slayer.api.server import create_app
from slayer.core.warnings import (
    AnySlayerWarning,
    BrokenDependentWarning,
    IgnoredArgumentWarning,
    ResponseTruncationWarning,
    SlayerWarning,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp import server as mcp_server
from slayer.storage.base import StorageBackend
from tests._list_fix_fixtures import list_engine
from tests._mcp_flavours import FLAVOURS, call, flavoured_server
from tests._slayer_sql_surfaces import thirty_rows_store

#: The assumed name of the function shaping one warning for a json reply.
SHAPER = "_json_warning"
ASSOCIATED_SQL = "SELECT customers.tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1"
ASSOCIATED_QUERY = {"population": "customers", "dimensions": ["customers.tags.value"],
                    "metrics": [{"metric": "count(customers.*)", "alias": "n"}]}
ASSOCIATED = {"sql": {"sql": ASSOCIATED_SQL}, "json": {"query": ASSOCIATED_QUERY}}
THIRTY = {"sql": {"sql": "SELECT id FROM t"}, "json": {"query": {"population": "t", "dimensions": ["t.id"]}}}
ONE_ROW = {"sql": {"sql": "SELECT id FROM t LIMIT 1"},
           "json": {"query": {"population": "t", "dimensions": ["t.id"], "limit": 1}}}
#: The engine method each flavour's ``query`` tool runs.
ENGINE_METHOD = {"sql": "execute_slayer_sql", "json": "execute"}
MODES = {"run": {}, "dry_run": {"dry_run": True}, "explain": {"explain": True}}
VARIANTS = ("sparse", "full")
#: Each text format with the start of a warning's line.
TEXT_FORMATS = [("markdown", "  - "), ("csv", "# warning: ")]
_UNION = TypeAdapter(AnySlayerWarning)


# --------------------------------------------------------------------------- #
# One instance of every warning kind
# --------------------------------------------------------------------------- #
def _kinds() -> list[type[SlayerWarning]]:
    """Every warning class of the package: the response union's members and every other subclass."""
    found: dict[str, type[SlayerWarning]] = {c.__name__: c for c in get_args(get_args(AnySlayerWarning)[0])}
    pending: list[type[SlayerWarning]] = [SlayerWarning]
    while pending:
        for sub in pending.pop().__subclasses__():
            pending.append(sub)
            if sub.__module__.startswith("slayer."):
                found[sub.__name__] = sub
    return [found[name] for name in sorted(found)]


def _value(annotation: Any, *, name: str, full: bool) -> Any:
    origin = get_origin(annotation)
    if origin is Literal:
        return get_args(annotation)[0]
    if origin in (Union, types.UnionType):
        options = [a for a in get_args(annotation) if a is not type(None)]
        optional = len(options) < len(get_args(annotation))
        return None if optional and not full else _value(options[0], name=name, full=full)
    if origin is list:
        return [_value(get_args(annotation)[0], name=name, full=full)] if full else []
    if annotation is bool:
        return False
    if annotation is int:
        return 0
    if annotation is str:
        return f"{name} text"
    if isinstance(annotation, type) and issubclass(annotation, Enum):
        return next(iter(annotation))
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return _sample(annotation, full=full)
    raise AssertionError(f"no sample value for {name}: {annotation!r}")


def _sample(cls: type[BaseModel], *, full: bool) -> Any:
    """``cls`` with zeros and falses; ``full`` fills every field, else the optional ones keep their defaults."""
    values = {name: _value(field.annotation, name=name, full=full)
              for name, field in cls.model_fields.items() if field.is_required() or (full and name != "kind")}
    return cls.model_validate(values)


def _samples(variant: str) -> list[SlayerWarning]:
    return [_sample(cls, full=variant == "full") for cls in KINDS]


KINDS = _kinds()
KIND_IDS = [cls.__name__ for cls in KINDS]
MESSAGE_KINDS = [cls for cls in KINDS if "message" in cls.model_fields]


# --------------------------------------------------------------------------- #
# Checks
# --------------------------------------------------------------------------- #
def _empty(value: Any) -> bool:
    return value is None or (isinstance(value, (str, list, dict)) and not value)


def _empty_fields(shaped: dict[str, Any]) -> list[str]:
    return sorted(key for key, value in shaped.items() if _empty(value))


def _kept(warning: SlayerWarning) -> dict[str, Any]:
    """The fields of ``warning`` a json reply keeps, its sentence aside."""
    return {k: v for k, v in warning.model_dump(mode="json").items() if k != "message" and not _empty(v)}


def _flaws(shaped: Any, warning: SlayerWarning) -> list[str]:
    """What ``shaped`` lacks of a json reply's form of ``warning``."""
    if not isinstance(shaped, dict):
        return ["not an object"]
    kept = _kept(warning)
    scalars = {k: v for k, v in kept.items() if isinstance(v, (bool, int, str))}
    checks = {
        "kind": shaped.get("kind") == warning.kind,
        "message": shaped.get("message") == warning.human_message(),
        f"empty fields {_empty_fields(shaped)}": _empty_fields(shaped) == [],
        f"fields {sorted(shaped)}": set(shaped) == {*kept, "message"},
        "scalar values": {k: shaped.get(k) for k in scalars} == scalars,
    }
    return [label for label, holds in checks.items() if not holds]


def _shaped(warning: SlayerWarning) -> Any:
    shaper = getattr(mcp_server, SHAPER, None)
    assert shaper is not None, f"slayer.mcp.server.{SHAPER} is missing"
    return shaper(warning)


def _payload(reply: str) -> Any:
    """The JSON of a ``json`` reply, after its plan header when it has one."""
    return json.loads(reply.rpartition("Query Plan:\n")[2])


def _reply_warnings(reply: str) -> list[dict[str, Any]]:
    payload = _payload(reply)
    return payload.get("warnings", []) if isinstance(payload, dict) else []


def _sentences(reply: str, *, marker: str) -> list[str]:
    """The warning sentences a text reply prints, each line starting ``marker``."""
    return [line[len(marker):] for line in reply.splitlines() if line.startswith(marker)]


def _markdown_sentences(reply: str) -> list[str]:
    return _sentences(reply.partition("\n\nWarnings:\n")[2], marker="  - ")


def _inject(monkeypatch: pytest.MonkeyPatch, *, method: str, warnings: list[SlayerWarning]) -> None:
    """Every engine response from now on carries exactly ``warnings``."""
    original = getattr(SlayerQueryEngine, method)

    async def answered(self: SlayerQueryEngine, *args: Any, **kwargs: Any) -> Any:
        result = await original(self, *args, **kwargs)
        return result.model_copy(update={"warnings": list(warnings)})

    monkeypatch.setattr(SlayerQueryEngine, method, answered)


@contextlib.asynccontextmanager
async def _served(storage: StorageBackend, *, flavour: str) -> AsyncGenerator[Any]:
    server = flavoured_server(storage, flavor=flavour)
    try:
        yield server
    finally:
        await getattr(server, "_slayer_engine").aclose()


def _observe(monkeypatch: pytest.MonkeyPatch, *, method: str) -> list[Any]:
    """Every engine response from now on, in order."""
    seen: list[Any] = []
    original = getattr(SlayerQueryEngine, method)

    async def recorded(self: SlayerQueryEngine, *args: Any, **kwargs: Any) -> Any:
        result = await original(self, *args, **kwargs)
        seen.append(result)
        return result

    monkeypatch.setattr(SlayerQueryEngine, method, recorded)
    return seen


async def _ask(storage: StorageBackend, *, flavour: str, **arguments: Any) -> str:
    async with _served(storage, flavour=flavour) as server:
        return await call(server, "query", **arguments)


def _rest_warnings(storage: StorageBackend, *, flavour: str, arguments: dict[str, Any]) -> list[dict[str, Any]]:
    path, body = ("/sql", arguments) if flavour == "sql" else ("/query", arguments["query"])
    with TestClient(create_app(storage=storage)) as client:
        response = client.post(path, json=body)
    assert response.status_code == 200, response.text
    return response.json().get("warnings", [])


@pytest.fixture
async def lists(tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with list_engine(tmp_path) as engine:
        yield engine


@pytest.fixture
async def thirty(tmp_path: Path) -> StorageBackend:
    return await thirty_rows_store(tmp_path)


# --------------------------------------------------------------------------- #
# Scenario: An associated warning
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_an_associated_warning_carries_its_sentence(lists: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch,
                                                          flavour: str, mode: str) -> None:
    arguments = {**ASSOCIATED[flavour], **MODES[mode]}
    answered = _observe(monkeypatch, method=ENGINE_METHOD[flavour])
    replied = _reply_warnings(await _ask(lists.storage, flavour=flavour, format="json", **arguments))
    (model,) = [w for w in answered[-1].warnings if w.kind == "associated"]
    printed = _markdown_sentences(await _ask(lists.storage, flavour=flavour, format="markdown", **arguments))
    (warning,) = [w for w in replied if w["kind"] == "associated"]
    assert {"kind", "metric", "dimensions", "message"} <= set(warning)
    assert "non_cell_keys" not in warning
    assert model.human_message() != ""
    assert warning["message"] == model.human_message()
    assert model.human_message() in printed
    assert {w["kind"]: _empty_fields(w) for w in replied if _empty_fields(w)} == {}
    assert [w["kind"] for w in replied if not w.get("message")] == []


# --------------------------------------------------------------------------- #
# Scenario: A truncation notice
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_a_truncation_notice_at_the_row_cap(thirty: StorageBackend, flavour: str) -> None:
    reply = await _ask(thirty, flavour=flavour, format="json", **THIRTY[flavour])
    printed = _markdown_sentences(await _ask(thirty, flavour=flavour, format="markdown", **THIRTY[flavour]))
    (notice,) = [w for w in _reply_warnings(reply) if w["kind"] == "truncated"]
    assert notice["returned_rows"] == len(_payload(reply)["data"])
    model = ResponseTruncationWarning.model_validate({k: v for k, v in notice.items() if k != "message"})
    assert notice["message"] == model.human_message()
    assert model.human_message() in printed
    assert "total_rows" not in notice
    assert "max_chars" not in notice
    assert _empty_fields(notice) == []


# --------------------------------------------------------------------------- #
# Scenario: Every warning kind
# --------------------------------------------------------------------------- #
def test_every_kind_is_sampled() -> None:
    assert len({cls.model_fields["kind"].default for cls in KINDS}) == len(KINDS)
    assert {type(w) for variant in VARIANTS for w in _samples(variant)} == set(KINDS)
    assert MESSAGE_KINDS != []


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize("cls", KINDS, ids=KIND_IDS)
def test_a_kind_shaped_for_a_json_reply(cls: type[SlayerWarning], variant: str) -> None:
    warning = _sample(cls, full=variant == "full")
    assert _flaws(_shaped(warning), warning) == []


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize("cls", MESSAGE_KINDS, ids=[cls.__name__ for cls in MESSAGE_KINDS])
def test_a_kind_with_its_own_message_replies_that_sentence(cls: type[SlayerWarning], variant: str) -> None:
    warning = _sample(cls, full=variant == "full")
    assert warning.human_message() == getattr(warning, "message")
    assert _shaped(warning)["message"] == getattr(warning, "message")


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_every_kind_in_a_json_reply(thirty: StorageBackend, flavour: str, mode: str, variant: str) -> None:
    flaws: dict[str, list[str]] = {}
    async with _served(thirty, flavour=flavour) as server:
        for warning in _samples(variant):
            with pytest.MonkeyPatch.context() as patch:
                _inject(patch, method=ENGINE_METHOD[flavour], warnings=[warning])
                reply = await call(server, "query", format="json", **ONE_ROW[flavour], **MODES[mode])
                printed = await call(server, "query", format="markdown", **ONE_ROW[flavour], **MODES[mode])
            replied = _reply_warnings(reply)
            found = _flaws(replied[0], warning) if len(replied) == 1 else [f"{len(replied)} warnings"]
            if warning.human_message() not in _markdown_sentences(printed):
                found.append("sentence not in the markdown reply")
            if found:
                flaws[type(warning).__name__] = found
    assert flaws == {}


# --------------------------------------------------------------------------- #
# Scenario: Zero and false stay
# --------------------------------------------------------------------------- #
def test_zero_and_false_stay() -> None:
    notice = _shaped(ResponseTruncationWarning(returned_rows=0, hint="h", total_rows=0))
    assert (notice["returned_rows"], notice["total_rows"]) == (0, 0)
    assert "max_chars" not in notice
    unchecked = _shaped(BrokenDependentWarning(dataset="d", data_source="s", dependent_kind="metric", name="m",
                                               field="f", checked=False))
    assert unchecked["checked"] is False


def test_an_empty_string_goes() -> None:
    shaped = _shaped(IgnoredArgumentWarning(argument="refine", reason=""))
    assert "reason" not in shaped
    assert shaped["argument"] == "refine"


@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_zero_and_false_stay_in_a_reply(thirty: StorageBackend, monkeypatch: pytest.MonkeyPatch,
                                              flavour: str) -> None:
    held = [ResponseTruncationWarning(returned_rows=0, hint="h", total_rows=0),
            BrokenDependentWarning(dataset="d", data_source="s", dependent_kind="metric", name="m", field="f",
                                   checked=False)]
    _inject(monkeypatch, method=ENGINE_METHOD[flavour], warnings=held)
    replied = {w["kind"]: w for w in _reply_warnings(
        await _ask(thirty, flavour=flavour, format="json", **ONE_ROW[flavour]))}
    assert (replied["truncated"]["returned_rows"], replied["truncated"]["total_rows"]) == (0, 0)
    assert replied["broken_dependent"]["checked"] is False
    assert "max_chars" not in replied["truncated"]


# --------------------------------------------------------------------------- #
# Scenario: Other doors are unchanged
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("flavour", FLAVOURS)
def test_rest_keeps_an_associated_warnings_fields(lists: SlayerQueryEngine, flavour: str) -> None:
    served = _rest_warnings(lists.storage, flavour=flavour, arguments=ASSOCIATED[flavour])
    (warning,) = [w for w in served if w["kind"] == "associated"]
    assert warning == _UNION.validate_python(warning).model_dump(mode="json")
    assert warning["non_cell_keys"] == []
    assert "message" not in warning


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize("flavour", FLAVOURS)
def test_rest_keeps_every_kinds_fields(thirty: StorageBackend, monkeypatch: pytest.MonkeyPatch, flavour: str,
                                       variant: str) -> None:
    samples = _samples(variant)
    _inject(monkeypatch, method=ENGINE_METHOD[flavour], warnings=samples)
    served = _rest_warnings(thirty, flavour=flavour, arguments=ONE_ROW[flavour])
    assert served == [w.model_dump(mode="json") for w in samples]


@pytest.mark.parametrize(("fmt", "marker"), TEXT_FORMATS, ids=[fmt for fmt, _ in TEXT_FORMATS])
@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_a_text_reply_prints_each_sentence_as_before(lists: SlayerQueryEngine, flavour: str, fmt: str,
                                                           marker: str) -> None:
    reply = await _ask(lists.storage, flavour=flavour, format=fmt, **ASSOCIATED[flavour])
    served = _rest_warnings(lists.storage, flavour=flavour, arguments=ASSOCIATED[flavour])
    assert served != []
    assert _sentences(reply, marker=marker) == [_UNION.validate_python(w).human_message() for w in served]


@pytest.mark.parametrize("variant", VARIANTS)
@pytest.mark.parametrize(("fmt", "marker"), TEXT_FORMATS, ids=[fmt for fmt, _ in TEXT_FORMATS])
@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_a_text_reply_prints_every_kinds_sentence(thirty: StorageBackend, monkeypatch: pytest.MonkeyPatch,
                                                        flavour: str, fmt: str, marker: str, variant: str) -> None:
    samples = _samples(variant)
    _inject(monkeypatch, method=ENGINE_METHOD[flavour], warnings=samples)
    reply = await _ask(thirty, flavour=flavour, format=fmt, dry_run=True, **ONE_ROW[flavour])
    assert _sentences(reply, marker=marker) == [w.human_message() for w in samples]
