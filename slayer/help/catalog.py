"""The help catalog: read-only topics shipped with the package, composable by hosts, never stored."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Mapping, Sequence
from functools import lru_cache
from importlib.resources import files

from pydantic import BaseModel, ConfigDict, model_validator

from slayer.core.errors import SlayerError
from slayer.core.markdown import link_targets, markdown_links, section_anchors, split_anchor

HELP_PREFIX = "help:"
HELP_KIND = "help"
#: Built-in topics an earlier version shipped, and the topics that replaced the renamed ones.
RETIRED_TOPICS: tuple[str, ...] = ("formulas", "filters", "extending", "models", "joins")
RENAMED_TOPICS: dict[str, str] = {"models": "datasets", "joins": "relationships"}
#: Host-substitutable ``{{name}}`` tokens; not ``str.format``, as the bodies hold single-brace JSON.
DEFAULT_CONTEXT: dict[str, str] = {"product": "SLayer"}

_CONTENT_DIR = "content"
_PLACEHOLDER = re.compile(r"\{\{(\w+)\}\}")
_DESCRIPTIONS: dict[str, str] = {
    "intro": "Start here: what {{product}} is, the judgment calls queries require, and the deep-dive topics.",
    "datasets": "Read before creating or editing a dataset: fields, saved metrics, custom aggregations, semantic "
                "models and model-scoped metrics, relationships, filters, query-backed datasets, result keys.",
    "workflow": "Read before building a non-trivial query: method, filter literals, verifying a result, error "
                "decoder, connecting databases.",
    "aggregations": "Read when a metric needs an aggregation beyond sum/count, partition_by, a trailing window, "
                    "nesting, or empty-input semantics.",
    "transforms": "Read when a metric needs a running total, period-over-period change, time shift, lag/lead, "
                  "ranking, or a streak.",
    "time": "Read when a query filters or buckets by time: time-point forms, date_range and look-back, running "
            "totals from the start.",
    "relationships": "Read when a query uses another dataset's fields: dotted paths, choosing the root, joined "
                     "aggregates, broadcast vs associate, anti-joins.",
    "queries": "Read when one query object is not enough: query shapes, stages and their column names, raw rows, "
               "variables, debugging.",
    "sql": "Read before passing a SLayer SQL statement as `sql`: when to prefer it, {name} variables and $N / ? "
           "parameters, typed parameter values, conformance, DESCRIBE, the row cap.",
}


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


class HelpCatalog(BaseModel):
    """An ordered set of help topics with unique ids, and the context host topics render with."""

    model_config = ConfigDict(frozen=True)

    topics: tuple[HelpTopic, ...]
    context: dict[str, str] = dict(DEFAULT_CONTEXT)

    @model_validator(mode="after")
    def _unique_ids(self) -> HelpCatalog:
        duplicates = sorted(i for i, n in Counter(t.id for t in self.topics).items() if n > 1)
        if duplicates:
            raise ValueError(f"duplicate help topic ids: {', '.join(duplicates)}. Namespace host topics "
                             f"(e.g. 'motley.x').")
        return self

    @model_validator(mode="after")
    def _links_resolve(self) -> HelpCatalog:
        by_id = {t.id: t for t in self.topics}
        for t in self.topics:
            for link in markdown_links(t.body):
                problem = _link_problem(link.value, kind=link.kind, topic=t, topics=by_id)
                if problem is not None:
                    raise ValueError(f"help topic '{t.id}' links '{link.destination}': {problem}.")
        return self

    @property
    def ids(self) -> list[str]:
        return [t.id for t in self.topics]

    def get(self, reference: str) -> HelpTopic | None:
        """The topic ``reference`` (``help:<topic>`` or bare) names, else ``None``."""
        wanted = topic_id(reference)
        return next((t for t in self.topics if t.id == wanted), None)

    def require(self, reference: str) -> HelpTopic:
        found = self.get(reference)
        if found is None:
            raise UnknownHelpTopicError(f"No help topic {reference!r}; known topics: "
                                        f"{', '.join(t.reference for t in self.topics)}.")
        return found

    def compose(self, *, override: Mapping[str, HelpTopic] | None = None,
                extra: Sequence[HelpTopic] = ()) -> HelpCatalog:
        """This catalog with ``override`` replacing topics by id (order kept) and ``extra`` appended, both rendered."""
        override = dict(override or {})
        unknown = sorted(set(override) - set(self.ids))
        if unknown:
            raise ValueError(f"override targets no help topic: {', '.join(unknown)}. Known ids: {', '.join(self.ids)}.")
        mismatched = sorted(f"{key} -> {t.id}" for key, t in override.items() if t.id != key)
        if mismatched:
            raise ValueError(f"override topic id must equal its key: {', '.join(mismatched)}.")
        merged = [self._rendered(override[t.id]) if t.id in override else t for t in self.topics]
        return HelpCatalog(topics=(*merged, *(self._rendered(t) for t in extra)), context=self.context)

    def _rendered(self, t: HelpTopic) -> HelpTopic:
        return t.model_copy(update={"description": render(t.description, self.context),
                                    "body": render(t.body, self.context)})


def _link_problem(destination: str, *, kind: str, topic: HelpTopic, topics: Mapping[str, HelpTopic]) -> str | None:
    """Why the link ``destination`` of ``topic`` does not resolve in ``topics``; ``None`` when it does."""
    if kind == "external":
        return None
    if kind == "anchor":
        return None if destination[1:] in section_anchors(topic.body) else "the topic has no section of that anchor"
    target, anchor = split_anchor(destination)
    if not target.startswith(HELP_PREFIX):
        return "a help topic links only help topics, its own sections and external pages"
    linked = topics.get(topic_id(target))
    if linked is None:
        return "no help topic of that id"
    if anchor is not None and anchor not in section_anchors(linked.body):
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


@lru_cache(maxsize=8)
def _builtin(context: tuple[tuple[str, str], ...]) -> HelpCatalog:
    ctx = dict(context)
    topics: list[HelpTopic] = []
    for entry in sorted((files("slayer.help") / _CONTENT_DIR).iterdir(), key=lambda e: e.name):
        if not entry.name.endswith(".md"):
            continue
        key = _strip_order(entry.name[: -len(".md")])
        description = _DESCRIPTIONS.get(key)
        if description is None:
            raise ValueError(f"help topic {key!r} has no authored description; add one to _DESCRIPTIONS.")
        topics.append(HelpTopic(id=key, description=render(description, ctx),
                                body=render(entry.read_text(encoding="utf-8"), ctx)))
    return HelpCatalog(topics=tuple(topics), context=ctx)


def builtin_catalog(*, context: Mapping[str, str] | None = None) -> HelpCatalog:
    """The built-in topics in teaching order; ``context`` overrides ``DEFAULT_CONTEXT``."""
    return _builtin(tuple(sorted({**DEFAULT_CONTEXT, **(context or {})}.items())))


_default: list[HelpCatalog] = []


def default_catalog() -> HelpCatalog:
    """The catalog a surface given none serves: the built-in one unless a host set another."""
    return _default[0] if _default else builtin_catalog()


def set_default_catalog(catalog: HelpCatalog | None) -> None:
    """Set the process default catalog; ``None`` restores the built-in one."""
    _default[:] = [] if catalog is None else [catalog]
