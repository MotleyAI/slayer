"""Identifier fitting masks each text once: a cached masking lexis, memoised over-limit token scans, and one mask
per emitted statement."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from sqlglot import exp

from slayer.sql import _identifier_fit as fit
from slayer.sql.dialects import get_dialect
from slayer.sql.generator import _finish_statement

LONG = "a_deeply_nested_relationship_path_alias_that_exceeds_the_postgres_limit"


@pytest.fixture
def masks(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []
    original = fit._mask_sql

    def counting(sql: str, **kwargs: Any) -> str:
        calls.append(sql)
        return original(sql, **kwargs)

    monkeypatch.setattr(fit, "_mask_sql", counting)
    return calls


def _text() -> str:
    tag = uuid.uuid4().hex
    return f'select "{LONG}_{tag}", {LONG}_bare_{tag} from t where x = \'{LONG}\' -- {tag}'


def test_masking_lexis_cached() -> None:
    d = get_dialect("postgres")
    assert d.identifier_masking_lexis is d.identifier_masking_lexis
    assert get_dialect("postgres").identifier_masking_lexis is d.identifier_masking_lexis
    assert d.identifier_masking_lexis.identifier_quote == ('"', '"')


def test_overlimit_tokens_masks_once(masks: list[str]) -> None:
    text = _text()
    tokens = fit.overlimit_tokens(text, limit=63, quote_styles=[('"', '"')])
    assert len(masks) == 1
    assert len(tokens) == 2
    assert LONG not in tokens


def test_overlimit_tokens_masks_once_for_every_quote_style(masks: list[str]) -> None:
    fit.overlimit_tokens(_text(), limit=63)
    assert len(masks) == 1


def test_overlimit_tokens_repeat_served_from_memo(masks: list[str]) -> None:
    text = _text()
    first = fit.overlimit_tokens(text, limit=63, quote_styles=[('"', '"')])
    first.append("mutated")
    second = fit.overlimit_tokens(text, limit=63, quote_styles=[('"', '"')])
    third = fit.overlimit_tokens(text, limit=63, quote_styles=(('"', '"'),))
    assert len(masks) == 1
    assert "mutated" not in second
    assert second == third
    assert second is not third


def test_emitted_statement_masked_once(masks: list[str]) -> None:
    statement = exp.select(exp.alias_(exp.column("amount", table="t"), LONG, quoted=True)).from_("t")
    sql = _finish_statement(statement, dialect="postgres", aliases=(LONG,))
    assert f'AS "{get_dialect("postgres").fit_alias(LONG)}"' in sql
    assert LONG not in sql
    assert len(masks) == 1


@pytest.mark.parametrize(("dialect", "mangled"), [("bigquery", "`orders___status`"), ("tsql", "[orders___status]")])
def test_dot_mangled_statement_masked_once(masks: list[str], dialect: str, mangled: str) -> None:
    statement = exp.select(exp.alias_(exp.column("amount", table="t"), "orders.status", quoted=True)).from_("t")
    sql = _finish_statement(statement, dialect=dialect, aliases=("orders.status",))
    assert mangled in sql
    assert len(masks) == 1


@pytest.mark.parametrize(("dialect", "literal"), [("bigquery", "'`a.b`'"), ("tsql", "'[a.b]'")])
def test_dot_mangling_leaves_literals_alone(dialect: str, literal: str) -> None:
    sql = get_dialect(dialect).fit_emitted(get_dialect(dialect).masked(f"SELECT 1 WHERE x = {literal}")).sql
    assert literal in sql
