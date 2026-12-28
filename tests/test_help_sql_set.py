"""The SQL set: ``sql_queries`` (the statement reference) and ``datasets``, its own bodies, every example running.

Spec: help/topics › Help topics are a read-only kind served from a catalog; › Surfaces serve the catalog they are
given; › The SQL set's statement reference. mcp/tool-surface › Query guidance names bare model-scoped metrics and AGG;
› Every help reference names a catalog topic. mcp/query-tool › The query tool names SQL and its help topic.
"""

from __future__ import annotations

import re
import warnings
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.deprecation import DeprecatedInputFutureWarning
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.help import HelpTopic, builtin_catalog
from slayer.storage.yaml_storage import YAMLStorage
from tests._help_fixtures import tail, topic
from tests._mcp_flavours import (
    HELP_REF, NINE_TOPICS, SQL_TOPICS, call, catalog, flavoured_server, query_object_fences, statement_fences,
)
from tests._repeated_rows import repeated, warning_text
from tests._slayer_sql_fixtures import run
from tests._sql_reference_fixtures import make_reference_engine

_STATEMENT = re.compile(r"^\s*(SELECT|WITH)\b", re.I)
_JOIN = re.compile(r"\bJOIN\b", re.I)
_HEADING = re.compile(r"^#{1,6}\s+(.*)$", re.M)
#: Construct -> a pattern one statement example of the reference must match.
CONSTRUCTS: dict[str, re.Pattern[str]] = {
    "AGG over an aggregate under a JOIN": re.compile(r"(?s)(?=.*\bJOIN\b)(?=.*\bAGG\s*\(\s*(SUM|COUNT|AVG|MIN|MAX)\s*\()",
                                                     re.I),
    "AGG of a saved metric": re.compile(r"\bAGG\s*\(\s*\w+\.\w+\s*\)", re.I),
    "date_trunc in GROUP BY with change": re.compile(r"(?s)(?=.*\bdate_trunc\s*\()(?=.*\bchange\s*\()(?=.*GROUP BY)",
                                                     re.I),
    "a keyword window=": re.compile(r"\bwindow\s*=", re.I),
    "OVER": re.compile(r"\bOVER\s*\(", re.I),
    "QUALIFY": re.compile(r"\bQUALIFY\b", re.I),
    "PER": re.compile(r"\bPER\s*\(", re.I),
    "WITH FILL": re.compile(r"\bWITH\s+FILL\b", re.I),
    "a CTE": re.compile(r"^\s*WITH\s+\w+\s+AS\s*\(", re.I),
    "METRIC": re.compile(r"\bMETRIC\s*\(", re.I),
    "EXTEND": re.compile(r"\bEXTEND\b", re.I),
    "UNNEST": re.compile(r"\bUNNEST\s*\(", re.I),
}
_PATH = re.compile(r"\b[a-z_]\w*\.[a-z_]\w*\.[a-z_]\w*\b", re.I)
#: A heading the reference must not have.
DROPPED_HEADINGS = re.compile(r"conformance|describe|setting|placeholder|postgres", re.I)


@pytest.fixture
async def engine() -> AsyncIterator[SlayerQueryEngine]:
    async for e in make_reference_engine():
        yield e


def _reference() -> str:
    return topic(catalog("sql"), "sql_queries").body


def _statements(body: str) -> list[str]:
    return [s for s in statement_fences(body) if _STATEMENT.match(s)]


def _sql_set_examples() -> list[tuple[str, str]]:
    return [(t.id, s) for t in catalog("sql").topics for s in _statements(t.body)]


# --------------------------------------------------------------------------- #
# The two sets
# --------------------------------------------------------------------------- #
class TestTheSets:
    def test_the_sql_set(self) -> None:
        assert tuple(catalog("sql").ids) == SQL_TOPICS
        assert "sql" in str(catalog("sql").flavor)

    def test_the_json_set(self) -> None:
        assert tuple(catalog("json").ids) == NINE_TOPICS

    def test_json_queries_is_in_the_json_set_only(self) -> None:
        assert "json_queries" not in catalog("sql").ids

    def test_each_set_has_its_own_sql_queries(self) -> None:
        assert topic(catalog("json"), "sql_queries").body != _reference()

    def test_each_set_has_its_own_datasets(self) -> None:
        assert topic(catalog("json"), "datasets").body != topic(catalog("sql"), "datasets").body

    @pytest.mark.parametrize("topic_id", SQL_TOPICS)
    def test_the_sql_set_holds_statements_only(self, topic_id: str) -> None:
        body = topic(catalog("sql"), topic_id).body
        assert statement_fences(body), topic_id
        assert query_object_fences(body) == [], topic_id

    @pytest.mark.parametrize("topic_id", SQL_TOPICS)
    def test_every_topic_is_rendered(self, topic_id: str) -> None:
        found = topic(catalog("sql"), topic_id)
        assert found.description.strip()
        assert "{{" not in found.body + found.description


# --------------------------------------------------------------------------- #
# Composition
# --------------------------------------------------------------------------- #
class TestComposition:
    def test_a_host_composes_a_sql_catalog(self) -> None:
        extra = HelpTopic(id="motley.x", description="Host topic.", body="Decks in {{product}}.")
        override = HelpTopic(id="datasets", description="Host datasets.", body="Host datasets for {{product}}.")
        composed = builtin_catalog(flavor="sql", context={"product": "Motley"}).compose(
            override={"datasets": override}, extra=[extra])
        assert composed.ids == ["sql_queries", "datasets", "motley.x"]
        assert topic(composed, "datasets").body == "Host datasets for Motley."
        assert composed.flavor == catalog("sql").flavor
        assert all("{{product}}" not in t.body for t in composed.topics)

    def test_a_host_composes_a_json_catalog(self) -> None:
        override = HelpTopic(id="time", description="Host time.", body="Host time.")
        composed = catalog("json").compose(override={"time": override})
        assert composed.ids == list(NINE_TOPICS)
        assert topic(composed, "time").body == "Host time."

    @pytest.mark.parametrize("key", ["time", "intro", "json_queries"])
    def test_a_sql_catalog_refuses_an_override_of_a_json_only_topic(self, key: str) -> None:
        override = HelpTopic(id=key, description="Host.", body="Host body.")
        served = catalog("sql")
        with pytest.raises(ValueError, match=key):
            served.compose(override={key: override})


# --------------------------------------------------------------------------- #
# Surfaces serve the SQL set
# --------------------------------------------------------------------------- #
class TestSurfaces:
    async def test_a_sql_server_lists_its_two_topics(self, tmp_path: Path) -> None:
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)), flavor="sql")
        try:
            listing = await call(server, "inspect", entity_type="help")
            reference = await call(server, "inspect", reference="help:sql_queries", entity_type="help")
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert "help:sql_queries" in listing
        assert "help:datasets" in listing
        assert "help:time" not in listing
        assert tail(_reference()) in reference

    async def test_a_json_server_serves_its_own_sql_queries(self, tmp_path: Path) -> None:
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)), flavor="json")
        try:
            text = await call(server, "inspect", reference="help:sql_queries", entity_type="help")
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert tail(topic(catalog("json"), "sql_queries").body) in text

    def test_a_sql_rest_app_serves_the_sql_set(self, tmp_path: Path) -> None:
        with TestClient(create_app(storage=YAMLStorage(base_dir=str(tmp_path)), flavor="sql")) as client:
            response = client.post("/inspect", json={"reference": "help:sql_queries", "entity_type": "help"})
        assert response.status_code == 200, response.text
        assert tail(_reference()) in response.json()["result"]


# --------------------------------------------------------------------------- #
# The statement reference
# --------------------------------------------------------------------------- #
class TestTheReference:
    def test_a_path_without_a_join(self) -> None:
        assert [s for s in _statements(_reference()) if _PATH.search(s) and not _JOIN.search(s)]

    @pytest.mark.parametrize("construct", sorted(CONSTRUCTS))
    def test_it_shows_each_construct(self, construct: str) -> None:
        assert [s for s in _statements(_reference()) if CONSTRUCTS[construct].search(s)], construct

    def test_no_dropped_heading(self) -> None:
        assert [h for h in _HEADING.findall(_reference()) if DROPPED_HEADINGS.search(h)] == []

    def test_it_states_the_row_default(self) -> None:
        assert re.search(r"\b20\b", _reference())

    def test_the_sql_set_links_only_its_own_topics(self) -> None:
        linked = {ref.split("#")[0] for t in catalog("sql").topics for ref in HELP_REF.findall(t.body)}
        assert linked <= set(SQL_TOPICS), sorted(linked - set(SQL_TOPICS))


# --------------------------------------------------------------------------- #
# Every example runs
# --------------------------------------------------------------------------- #
def test_the_sql_set_has_examples() -> None:
    assert {where for where, _ in _sql_set_examples()} == set(SQL_TOPICS)


@pytest.mark.parametrize(("where", "statement"), [
    pytest.param(w, s, id=f"{w}-{i}") for i, (w, s) in enumerate(_sql_set_examples())])
async def test_every_example_runs(engine: SlayerQueryEngine, where: str, statement: str) -> None:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        response = await run(engine, statement)
    assert not [w for w in caught if isinstance(w.message, DeprecatedInputFutureWarning)], (where, statement)
    found = list(response.warnings or [])
    if found:
        assert _JOIN.search(statement), (where, statement, found)
        assert len(repeated(found)) == len(found), (where, statement, found)
        assert all("AGG" in warning_text(w) for w in found), (where, statement, found)


async def test_at_most_one_example_is_warned(engine: SlayerQueryEngine) -> None:
    warned = [s for _, s in _sql_set_examples() if (await run(engine, s)).warnings]
    assert len(warned) <= 1, warned
