"""``checked_setup()``: a shared build runs under the same laws a test does.

Each test first undoes the function-scoped autouse laws, so only ``checked_setup()`` can install them.
"""

from __future__ import annotations

import contextlib
import os

import pytest
import sqlglot

from slayer.embeddings import client as embedding_client
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql import generator
from tests import _emitted_reparse_law as reparse_law
from tests import _one_relation_law as one_relation_law
from tests import _statement_render_law as render_law
from tests._checked_setup import checked_setup

FAILED = (pytest.fail.Exception, AssertionError)
VALIDATORS = ("SLAYER_VALIDATE_SCOPES", "SLAYER_VALIDATE_ZONED_READS")


@pytest.fixture
def lawless(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    monkeypatch.undo()
    for name in VALIDATORS:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def _guards() -> dict[str, object]:
    return {
        "render": getattr(generator._build_planned_stages_ast, render_law.GUARD_MARK, None),
        "reparse": getattr(SlayerQueryEngine.execute, reparse_law.GUARD_MARK, None),
        "one relation": getattr(generator.build_planned_statement, one_relation_law.GUARD_MARK, None),
    }


@pytest.mark.usefixtures("lawless")
class TestCheckedSetup:
    def test_the_embedding_channel_is_off_inside_only(self) -> None:
        original = embedding_client.is_available
        with checked_setup():
            assert embedding_client.is_available() is False
        assert embedding_client.is_available is original

    def test_the_validators_are_on_inside_only(self) -> None:
        with checked_setup():
            assert {name: os.environ.get(name) for name in VALIDATORS} == dict.fromkeys(VALIDATORS, "1")
        assert not [name for name in VALIDATORS if name in os.environ]

    def test_the_laws_are_installed_inside_only(self) -> None:
        assert _guards() == dict.fromkeys(_guards())
        with checked_setup():
            assert all(_guards().values()), _guards()
        assert _guards() == dict.fromkeys(_guards())

    def test_a_render_during_composition_raises(self) -> None:
        build = render_law.guard_builder(lambda: sqlglot.parse_one("SELECT 1 AS x").sql(), "fake builder")
        build()
        with pytest.raises(render_law.StatementRenderedDuringComposition), checked_setup():
            build()

    def test_a_swallowed_reparse_fails_at_exit(self) -> None:
        def execution() -> None:
            sql = sqlglot.parse_one("SELECT 1 AS x").sql()
            with contextlib.suppress(reparse_law.StatementReparsed):
                sqlglot.parse_one(sql)

        run = reparse_law.guard_entry(execution)
        with pytest.raises(FAILED, match="parsed SQL it rendered"), checked_setup():
            run()
        assert reparse_law.take_violations() == []

    def test_a_twin_relation_fails_at_exit(self) -> None:
        statement = sqlglot.parse_one("WITH a AS (SELECT x FROM t), b AS (SELECT x FROM t) SELECT * FROM a, b")
        with pytest.raises(FAILED, match="emitted a relation twice"), checked_setup():
            one_relation_law.check(statement, where="a shared build")
        assert one_relation_law.take_violations() == []

    def test_a_clean_block_passes(self) -> None:
        with checked_setup():
            sqlglot.parse_one("SELECT 1 AS x").sql()
