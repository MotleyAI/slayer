"""Docs steps a newcomer run found missing from the team tutorial and the README Quickstart."""

from __future__ import annotations

from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
_TUTORIAL = (_ROOT / "docs" / "examples" / "connect-team-agents.md").read_text(encoding="utf-8")
_README = (_ROOT / "README.md").read_text(encoding="utf-8")


def test_the_tutorial_creates_a_read_only_role() -> None:
    assert "CREATE ROLE slayer_ro LOGIN" in _TUTORIAL
    assert "ALTER ROLE slayer_ro SET default_transaction_read_only = on;" in _TUTORIAL


def test_the_tutorial_starts_in_a_repo_and_installs_the_skill() -> None:
    assert 'git init analytics-layer && cd analytics-layer' in _TUTORIAL
    assert "/plugin install slayer@slayer" in _TUTORIAL


def test_the_tutorial_serves_on_a_named_host_and_checks_health() -> None:
    assert "slayer serve --read-only-storage --storage ./slayer_data --host <private-address>" in _TUTORIAL
    assert "/health" in _TUTORIAL


def test_the_quickstart_names_the_schema_flags() -> None:
    assert "--schema sales,crm" in _README and "--all-schemas" in _README
