"""Inline regex flags per flavour (spec: queries/regex)."""

from __future__ import annotations

import pytest

from slayer.core.regex_pattern import parse_regex
from slayer.sql.dialects.patterns import JAVA, PCRE, POSTGRES, REDSHIFT_PCRE, RegexFlavour, emit_regex


@pytest.mark.parametrize(("flavour", "sensitive", "insensitive"), [
    (JAVA, "(?s)^a", "(?si)^a"),
    (PCRE, "(?s-i)^a", "(?si)^a"),
    (REDSHIFT_PCRE, "(?s-im)^a", "(?si-m)^a"),
    (POSTGRES, "^a", "^a"),
])
def test_inline_flags(flavour: RegexFlavour, sensitive: str, insensitive: str) -> None:
    pattern = parse_regex("^a")
    assert emit_regex(pattern, flavour) == sensitive
    assert emit_regex(pattern, flavour, case_insensitive=True) == insensitive
