"""The help catalog: read-only topics shipped with the package, composable by hosts, never stored."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Mapping, Sequence
from functools import lru_cache
from importlib.resources.abc import Traversable
from importlib.resources import files
from types import MappingProxyType

from pydantic import BaseModel, ConfigDict, model_validator

from slayer.core.enums import McpFlavor, strict_choice
from slayer.core.errors import SlayerError
from slayer.core.markdown import link_targets, markdown_links, section_anchors, split_anchor
from slayer.core.vocabulary import deprecated_spelling

HELP_PREFIX = "help:"
HELP_KIND = "help"
#: Built-in topics an earlier version shipped, and the topics that replaced the renamed ones.
RETIRED_TOPICS: tuple[str, ...] = ("formulas", "filters", "extending", "models", "joins")
RENAMED_TOPICS: dict[str, str] = {"models": "datasets", "joins": "relationships"}
#: Topic ids read as their replacement, with a deprecation.
RETIRED_TOPIC_IDS: Mapping[str, str] = MappingProxyType({"queries": "json_queries", "sql": "sql_queries"})
#: ``(topic, retired anchor)`` -> the anchor of the section now holding its content.
RETIRED_ANCHORS: Mapping[tuple[str, str], str] = MappingProxyType({
    ("json_queries", "queries"): "json-queries",
    ("sql_queries", "slayer-sql"): "slayer-sql-statements",
    ("sql_queries", "when-to-use-it"): "slayer-sql-statements",
    ("sql_queries", "worth-knowing"): "grouping-time-and-windows",
})
#: Host-substitutable ``{{name}}`` tokens; not ``str.format``, as the bodies hold single-brace JSON.
DEFAULT_CONTEXT: dict[str, str] = {"product": "SLayer"}

_CONTENT_DIR = "content"
_PLACEHOLDER = re.compile(r"\{\{(\w+)\}\}")
#: The topic a JSON-only topic id reads as on a ``sql`` catalog.
SQL_REFERENCE = "sql_queries"
_JSON_DESCRIPTIONS: dict[str, str] = {
    "intro": "Start here: what {{product}} is, the judgment calls queries require, and the deep-dive topics.",
    "datasets": "Read before creating or editing a dataset: fields, saved metrics, custom aggregations, semantic "
                "models, relationships, filters, query-backed datasets, keys.",
    "workflow": "Read before building a non-trivial query: method, filter literals, verifying a result, error "
                "decoder, connecting databases.",
    "aggregations": "Read when a metric needs an aggregation beyond sum/count, partition_by, a trailing window, "
                    "nesting, or empty-input semantics.",
    "transforms": "Read when a metric needs a running total, period-over-period change, time shift, lag/lead, "
                  "ranking, or a streak.",
    "time": "Read when a query filters or buckets by time: time-point forms, date_range and look-back, time zones.",
    "relationships": "Read when a query uses another dataset's fields: dotted paths, choosing the root, joined "
                     "aggregates, broadcast vs associate, anti-joins.",
    "json_queries": "Read when writing a query object: its fields, stages and their column names, set queries, "
                    "refinement, extensions, raw rows, variables, debugging.",
    "sql_queries": "Read when writing a SLayer SQL statement: FROM and paths, metrics, CTEs, EXTEND, {name} "
                   "variables and $N / ? parameters, conformance, DESCRIBE, the row cap.",
}
_SQL_DESCRIPTIONS: dict[str, str] = {
    "sql_queries": "Read when writing a statement: paths and AGG, saved metrics, time and period comparisons, "
                   "windows, PER and WITH FILL, CTEs and EXTEND, list fields, the functions outside standard SQL.",
    "datasets": "Read before creating or editing a dataset: fields, saved metrics, custom aggregations, semantic "
                "models, relationships, filters, query-backed datasets, keys.",
}
_DESCRIPTIONS: dict[McpFlavor, dict[str, str]] = {McpFlavor.JSON: _JSON_DESCRIPTIONS, McpFlavor.SQL: _SQL_DESCRIPTIONS}


class UnknownHelpTopicError(SlayerError):
    """A help reference names no topic of the catalog."""


class HelpTopic(BaseModel):
    """One help topic: its id, when to read it, and its self-contained body."""

    model_config = ConfigDict(frozen=True)

    id: str
    description: str
    body: str

    @property
    def reference(self) -> str:
        return f"{HELP_PREFIX}{self.id}"


def render(text: str, context: Mapping[str, str]) -> str:
    """``text`` with its ``{{name}}`` tokens substituted; an unknown token is refused."""
    def substitute(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in context:
            raise KeyError(f"help content references unknown placeholder '{{{{{key}}}}}'; "
                           f"known tokens: {', '.join(sorted(context))}")
        return context[key]

    return _PLACEHOLDER.sub(substitute, text)


def topic_id(reference: str) -> str:
    """The topic id of ``help:<topic>`` or of a bare topic name."""
    return reference.strip().removeprefix(HELP_PREFIX)


def current_topic_id(reference: str) -> str:
    """The topic id ``reference`` names, a retired id read as its replacement."""
    wanted = topic_id(reference)
    return RETIRED_TOPIC_IDS.get(wanted, wanted)


def current_anchor(topic: str, anchor: str) -> str:
    """The anchor of ``topic`` holding the content of ``anchor``, a retired one read as its replacement."""
    return RETIRED_ANCHORS.get((current_topic_id(topic), anchor), anchor)


class HelpCatalog(BaseModel):
    """An ordered set of help topics with unique ids, its flavour, and the context host topics render with."""

    model_config = ConfigDict(frozen=True)

    topics: tuple[HelpTopic, ...]
    context: dict[str, str] = dict(DEFAULT_CONTEXT)
    flavor: McpFlavor = McpFlavor.JSON

    @model_validator(mode="after")
    def _unique_ids(self) -> HelpCatalog:
        duplicates = sorted(i for i, n in Counter(t.id for t in self.topics).items() if n > 1)
        if duplicates:
            raise ValueError(f"duplicate help topic ids: {', '.join(duplicates)}. Namespace host topics "
                             f"(e.g. 'motley.x').")
        return self

    @model_validator(mode="after")
    def _links_resolve(self) -> HelpCatalog:
        for t in self.topics:
            for link in markdown_links(t.body):
                problem = _link_problem(link.value, kind=link.kind, topic=t, catalog=self)
                if problem is not None:
                    raise ValueError(f"help topic '{t.id}' links '{link.destination}': {problem}.")
            for old, new in retired_links(t):
                deprecated_spelling(old, new)
        return self

    @property
    def ids(self) -> list[str]:
        return [t.id for t in self.topics]

    def get(self, reference: str) -> HelpTopic | None:
        """The topic ``reference`` (``help:<topic>`` or bare, a retired id read as its replacement, a JSON-only id
        as ``sql_queries`` on a ``sql`` catalog) names, else ``None``."""
        wanted = topic_id(reference)
        exact = next((t for t in self.topics if t.id == wanted), None)
        if exact is not None:
            return exact
        current = SQL_REFERENCE if self.redirected(wanted) else RETIRED_TOPIC_IDS.get(wanted)
        return None if current is None else next((t for t in self.topics if t.id == current), None)

    def redirected(self, reference: str) -> bool:
        """Whether ``reference`` names a topic only the ``json`` set holds, read here as ``sql_queries``."""
        target = topic_id(split_anchor(reference)[0])
        wanted = current_topic_id(target)
        return (self.flavor is McpFlavor.SQL and target not in self.ids and wanted not in self.ids
                and wanted in _set_ids(McpFlavor.JSON) and wanted not in _set_ids(McpFlavor.SQL))

    def read_as(self, reference: str) -> str:
        """``reference`` as this catalog reads it: a redirected one as ``help:sql_queries``, its anchor dropped."""
        return f"{HELP_PREFIX}{SQL_REFERENCE}" if self.redirected(reference) else reference

    def require(self, reference: str) -> HelpTopic:
        found = self.get(reference)
        if found is None:
            raise UnknownHelpTopicError(f"No help topic {reference!r}; known topics: "
                                        f"{', '.join(t.reference for t in self.topics)}.")
        return found

    def compose(self, *, override: Mapping[str, HelpTopic] | None = None,
                extra: Sequence[HelpTopic] = ()) -> HelpCatalog:
        """This catalog with ``override`` replacing topics by id (order kept) and ``extra`` appended, both rendered;
        a retired id as a key is read as its replacement, with a deprecation."""
        override = dict(_current_overrides(override or {}))
        unknown = sorted(set(override) - set(self.ids))
        if unknown:
            raise ValueError(f"override targets no help topic: {', '.join(unknown)}. Known ids: {', '.join(self.ids)}.")
        mismatched = sorted(f"{key} -> {t.id}" for key, t in override.items() if t.id != key)
        if mismatched:
            raise ValueError(f"override topic id must equal its key: {', '.join(mismatched)}.")
        merged = [self._rendered(override[t.id]) if t.id in override else t for t in self.topics]
        return HelpCatalog(topics=(*merged, *(self._rendered(t) for t in extra)), context=self.context,
                           flavor=self.flavor)

    def _rendered(self, t: HelpTopic) -> HelpTopic:
        return t.model_copy(update={"description": render(t.description, self.context),
                                    "body": render(t.body, self.context)})


def _current_overrides(override: Mapping[str, HelpTopic]) -> dict[str, HelpTopic]:
    out: dict[str, HelpTopic] = {}
    for key, t in override.items():
        new = RETIRED_TOPIC_IDS.get(key)
        current = key if new is None else new
        if current in out:
            raise ValueError(f"two overrides target the help topic '{current}'; keep the one keyed '{current}'.")
        if new is None:
            out[key] = t
            continue
        deprecated_spelling(f"{HELP_PREFIX}{key}", f"{HELP_PREFIX}{new}")
        out[new] = t.model_copy(update={"id": new}) if t.id == key else t
    return out


def _current_link(destination: str) -> str:
    """Help link ``destination`` with a retired topic id or anchor read as its replacement."""
    target, anchor = split_anchor(destination)
    topic = current_topic_id(target)
    current = f"{HELP_PREFIX}{topic}"
    return current if anchor is None else f"{current}#{current_anchor(topic, anchor)}"


def retired_links(topic: HelpTopic) -> list[tuple[str, str]]:
    """``(written, current)`` of each help link of ``topic`` spelled with a retired topic id or anchor."""
    out: list[tuple[str, str]] = []
    for link in markdown_links(topic.body):
        if link.kind in ("external", "anchor") or not link.value.startswith(HELP_PREFIX):
            continue
        current = _current_link(link.value)
        if current != link.value and (link.value, current) not in out:
            out.append((link.value, current))
    return out


def _link_problem(destination: str, *, kind: str, topic: HelpTopic, catalog: HelpCatalog) -> str | None:
    """Why the link ``destination`` of ``topic`` does not resolve in ``catalog``; ``None`` when it does."""
    if kind == "external":
        return None
    if kind == "anchor":
        return None if destination[1:] in section_anchors(topic.body) else "the topic has no section of that anchor"
    target, anchor = split_anchor(destination)
    if not target.startswith(HELP_PREFIX):
        return "a help topic links only help topics, its own sections and external pages"
    linked = catalog.get(target)
    if linked is None:
        return "no help topic of that id"
    if anchor is not None and not catalog.redirected(target) \
            and current_anchor(linked.id, anchor) not in section_anchors(linked.body):
        return f"'{linked.reference}' has no section '{anchor}'"
    return None


def help_links(topic: HelpTopic, *, catalog: HelpCatalog) -> list[HelpTopic]:
    """The topics ``topic`` links, in text order."""
    out: list[HelpTopic] = []
    for target in link_targets(topic.body):
        linked = catalog.get(target) if target.startswith(HELP_PREFIX) else None
        if linked is not None and linked not in out:
            out.append(linked)
    return out


def _strip_order(stem: str) -> str:
    """``"01_queries"`` -> ``"queries"``."""
    return stem[3:] if len(stem) >= 3 and stem[:2].isdigit() and stem[2] == "_" else stem


def _entries(flavor: McpFlavor) -> list[Traversable]:
    """The topic files of ``flavor``'s built-in set, in teaching order."""
    folder = files("slayer.help") / _CONTENT_DIR / flavor.value
    return sorted((e for e in folder.iterdir() if e.name.endswith(".md")), key=lambda e: e.name)


@lru_cache(maxsize=2)
def _set_ids(flavor: McpFlavor) -> frozenset[str]:
    return frozenset(_strip_order(e.name[: -len(".md")]) for e in _entries(flavor))


@lru_cache(maxsize=16)
def _builtin(context: tuple[tuple[str, str], ...], flavor: McpFlavor) -> HelpCatalog:
    ctx = dict(context)
    topics: list[HelpTopic] = []
    for entry in _entries(flavor):
        key = _strip_order(entry.name[: -len(".md")])
        description = _DESCRIPTIONS[flavor].get(key)
        if description is None:
            raise ValueError(f"help topic {key!r} has no authored description; add one to _DESCRIPTIONS.")
        body = entry.read_text(encoding="utf-8")
        topics.append(HelpTopic(id=key, description=render(description, ctx), body=render(body, ctx)))
    return HelpCatalog(topics=tuple(topics), context=ctx, flavor=flavor)


def builtin_catalog(*, context: Mapping[str, str] | None = None,
                    flavor: McpFlavor | str = McpFlavor.JSON) -> HelpCatalog:
    """``flavor``'s built-in topics in teaching order; ``context`` overrides ``DEFAULT_CONTEXT``."""
    return _builtin(tuple(sorted({**DEFAULT_CONTEXT, **(context or {})}.items())),
                    strict_choice(McpFlavor, flavor, name="flavor"))


_default: list[HelpCatalog] = []


def default_catalog(*, flavor: McpFlavor | str | None = None) -> HelpCatalog:
    """The catalog a surface given none serves: the one a host set, if of ``flavor``, else the built-in one of
    ``flavor`` (default ``json``)."""
    wanted = McpFlavor.JSON if flavor is None else strict_choice(McpFlavor, flavor, name="flavor")
    if _default and (flavor is None or _default[0].flavor == wanted):
        return _default[0]
    return builtin_catalog(flavor=wanted)


def surface_catalog(given: HelpCatalog | None, *, flavor: McpFlavor) -> HelpCatalog:
    """The catalog a server of ``flavor`` serves: ``given``, refused when of another flavour, else the default."""
    if given is None:
        return default_catalog(flavor=flavor)
    if given.flavor != flavor:
        raise ValueError(f"a {flavor.value}-flavour server cannot serve a {given.flavor.value}-flavour help catalog; "
                         f"pass builtin_catalog(flavor={flavor.value!r}) or compose from it.")
    return given


def set_default_catalog(catalog: HelpCatalog | None) -> None:
    """Set the process default catalog; ``None`` restores the built-in one."""
    _default[:] = [] if catalog is None else [catalog]
