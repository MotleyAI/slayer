"""``x in y`` / ``x not in y`` / ``x = ANY(y)`` as marked ``contains`` calls: parsing and text writers.

Spec: queries/expression-grammar › An unparenthesised IN right-hand side tests list membership.
"""

from __future__ import annotations

import re
from typing import Any

import pytest

from slayer.core.ossie_conformance import read_filter
from slayer.core.syntax import (
    BoolOp,
    Cmp,
    Literal,
    Placeholder,
    Ref,
    ScalarCall,
    TupleLit,
    UnaryOp,
    canonical_metric_text,
    legacy_result_name_seed,
    nonossie_spellings,
    onto_path,
    parse_bound_expr,
    parse_expr,
    quote_blind_metric_text,
    root_relative,
    statement_text,
)

SPELLING = "IN <list>"


def _membership(node: Any) -> ScalarCall:
    """The marked ``contains`` call of ``node`` (under one ``not`` when negated)."""
    call = node.operand if isinstance(node, UnaryOp) and node.op == "not" else node
    assert isinstance(call, ScalarCall), node
    assert call.name == "contains", node
    return call


def _marked(node: Any) -> bool:
    return bool(_membership(node).list_membership)


class TestParsing:
    def test_in_is_contains(self) -> None:
        parsed = parse_expr("x in y")
        assert parsed == parse_expr("contains(y, x)")
        assert _marked(parsed)

    def test_not_in_is_not_contains(self) -> None:
        parsed = parse_expr("x not in y")
        assert parsed == parse_expr("not contains(y, x)")
        assert _marked(parsed)

    def test_keywords_are_case_insensitive(self) -> None:
        assert parse_expr("x IN y") == parse_expr("contains(y, x)")
        assert parse_expr("x NOT IN y") == parse_expr("not contains(y, x)")

    def test_any_is_marked(self) -> None:
        parsed = parse_expr("x = ANY(y)")
        assert parsed == parse_expr("contains(y, x)")
        assert _marked(parsed)

    def test_plain_contains_is_unmarked(self) -> None:
        assert not _marked(parse_expr("contains(y, x)"))

    def test_marker_is_not_identity(self) -> None:
        assert hash(parse_expr("x in y")) == hash(parse_expr("contains(y, x)"))

    @pytest.mark.parametrize("text", ["x in y", "x not in y"])
    def test_records_the_spelling(self, text: str) -> None:
        assert nonossie_spellings(text) == (SPELLING,)

    def test_any_keeps_its_spelling(self) -> None:
        assert nonossie_spellings("x = ANY(y)") == ("= ANY(…)",)

    def test_a_call_on_the_right(self) -> None:
        parsed = parse_expr("x in f(y)")
        assert parsed == parse_expr("contains(f(y), x)")
        assert _marked(parsed)

    def test_concatenation_on_the_right(self) -> None:
        assert parse_expr("x in y || z") == parse_expr("contains(y || z, x)")

    def test_precedence_against_and(self) -> None:
        parsed = parse_expr("x in y and z")
        assert parsed == BoolOp(op="and", operands=(parse_expr("contains(y, x)"), Ref(name="z")))
        assert isinstance(parsed, BoolOp)
        assert _marked(parsed.operands[0])

    def test_a_collected_list(self) -> None:
        text = "'cancelled' not in collect(orders.status, partition_by=customers.id)"
        assert parse_expr(text) == parse_expr("not contains(collect(orders.status, partition_by=customers.id), 'cancelled')")


class TestValueListsUnchanged:
    @pytest.mark.parametrize(("text", "right"), [
        ("x in ('a', 'b')", TupleLit(elements=(Literal(value="a"), Literal(value="b")))),
        ("x in ['a']", TupleLit(elements=(Literal(value="a"),))),
        ("x in 'a'", Literal(value="a")),
    ])
    def test_literal_forms(self, text: str, right: Any) -> None:
        assert parse_expr(text) == Cmp(op="in", left=Ref(name="x"), right=right)

    @pytest.mark.parametrize("text", ["x in {v}", "x in ({v})"])
    def test_placeholder_forms(self, text: str) -> None:
        parsed = parse_expr(text)
        assert isinstance(parsed, Cmp), parsed
        assert parsed.op == "in", parsed
        assert isinstance(parsed.right, Placeholder), parsed

    def test_list_items(self) -> None:
        assert parse_expr("x in (['a'], ['b', 'c'])") == parse_expr("x = ['a'] or x = ['b', 'c']")

    @pytest.mark.parametrize("text", ["x in ('a', 'b')", "x in {v}"])
    def test_no_new_spelling(self, text: str) -> None:
        assert SPELLING not in nonossie_spellings(text)


class TestParenthesisedRefusals:
    @pytest.mark.parametrize(("text", "hint"), [
        ("'go' in (skills)", "'go' in skills"),
        ("'go' not in (skills)", "'go' not in skills"),
        ("'go' in (team || name)", "'go' in team || name"),
        ("x in (y + z)", "x in y + z"),
    ])
    def test_one_item_points_to_in(self, text: str, hint: str) -> None:
        with pytest.raises(ValueError) as info:
            parse_expr(text)
        assert hint in str(info.value).lower(), info.value

    def test_several_items_keep_the_literal_message(self) -> None:
        with pytest.raises(ValueError, match="must be a literal") as info:
            parse_expr("'go' in (team, name)")
        assert "'go' in team" not in str(info.value).lower()


def _texts(node: Any) -> dict[str, str]:
    return {"canonical": canonical_metric_text(node), "statement": statement_text(node),
            "identity": quote_blind_metric_text(node)}


class TestTextWriters:
    @pytest.mark.parametrize(("text", "written"), [
        ("x in y", "x in y"),
        ("x IN y", "x in y"),
        ("x not in y", "not x in y"),
        ("x = ANY(y)", "x in y"),
        ("not x = ANY(y)", "not x in y"),
    ])
    def test_written_as_in(self, text: str, written: str) -> None:
        assert set(_texts(parse_expr(text)).values()) == {written}

    @pytest.mark.parametrize("text", ["x in y", "x not in y", "x = ANY(y)"])
    @pytest.mark.parametrize("writer", [canonical_metric_text, statement_text, quote_blind_metric_text])
    def test_reads_back_marked(self, text: str, writer: Any) -> None:
        parsed = parse_expr(text)
        again = parse_expr(writer(parsed))
        assert again == parsed
        assert _marked(again)

    @pytest.mark.parametrize("text", [
        "x in y and z",
        "x || 'a' in y",
        "x in y || z",
        "x + 1 in y",
        "(x in y) = true",
        "'cancelled' not in collect(orders.status, partition_by=customers.id)",
        "case when x in y then 1 else 0 end",
    ])
    def test_round_trips_in_context(self, text: str) -> None:
        parsed = parse_expr(text)
        assert parse_expr(canonical_metric_text(parsed)) == parsed
        assert parse_expr(statement_text(parsed)) == parsed

    @pytest.mark.parametrize(("text", "seed"), [
        ("x in y", "contains(y, x)"),
        ("x not in y", "not contains(y, x)"),
        ("x = ANY(y)", "contains(y, x)"),
    ])
    def test_legacy_seed_is_contains(self, text: str, seed: str) -> None:
        assert legacy_result_name_seed(parse_expr(text)) == seed
        assert legacy_result_name_seed(parse_expr(text)) == legacy_result_name_seed(parse_expr(seed))

    @pytest.mark.parametrize(("text", "written", "seed"), [
        ("x = ANY(['a', 'b'])", "x = ANY(['a', 'b'])", "contains(['a', 'b'], x)"),
        ("x = ANY([])", "x = ANY([])", "contains([], x)"),
        ("x = ANY([y])", "x = ANY([y])", "contains([y], x)"),
        ("x = ANY({v})", "x = ANY({v})", "contains({v}, x)"),
        ("x = ANY('abc')", "x = ANY('abc')", "contains('abc', x)"),
        ("x = ANY((y or z))", "x = ANY((y or z))", "contains(y or z, x)"),
    ])
    def test_value_list_shaped_right_side_keeps_any(self, text: str, written: str, seed: str) -> None:
        """``in`` would read these right-hand sides as a value list."""
        parsed = parse_expr(text)
        assert canonical_metric_text(parsed) == written
        again = parse_expr(statement_text(parsed))
        assert again == parsed
        assert _marked(again)
        assert legacy_result_name_seed(again) == seed

    def test_plain_contains_stays_contains(self) -> None:
        assert set(_texts(parse_expr("contains(y, x)")).values()) == {"contains(y, x)"}


class TestRewritesKeepTheMarker:
    def test_root_relative(self) -> None:
        rewritten = root_relative(parse_expr("'go' in contractors.skills"), "contractors")
        assert canonical_metric_text(rewritten) == "'go' in skills"
        assert _marked(rewritten)

    def test_onto_path(self) -> None:
        rewritten = onto_path(parse_expr("'go' not in skills"), ["contractors"])
        assert canonical_metric_text(rewritten) == "not 'go' in contractors.skills"
        assert _marked(rewritten)

    def test_placeholder_binding(self) -> None:
        bound = parse_bound_expr("{v} in skills", {"v": "go"})
        assert _marked(bound)

    def test_derived_field_text(self) -> None:
        """A derived field's canonical text keeps ``in`` and so its list-only meaning."""
        text = canonical_metric_text(root_relative(parse_expr("'go' = ANY(contractors.skills)"), "contractors"))
        assert text == "'go' in skills"
        assert _marked(parse_expr(text))


class TestOssie:
    @pytest.mark.parametrize("text", ["'go' in skills", "'go' not in skills"])
    def test_strict_check_names_the_spelling(self, text: str) -> None:
        problem = read_filter(text).problem
        assert problem is not None
        assert re.search(re.escape(SPELLING), problem), problem

    def test_value_list_is_ossie(self) -> None:
        assert read_filter("team in ('A', 'B')").problem is None
