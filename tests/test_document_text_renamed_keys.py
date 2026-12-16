"""``renamed_keys`` respells only the keys it is told to, keeping every other byte of the text."""

from __future__ import annotations

import json
from typing import Any

from slayer.core.document_text import renamed_keys


def _root_a_to_b(path: tuple[Any, ...], key: str) -> str | None:
    return "b" if path == () and key == "a" else None


def test_a_plain_key_is_respelled_in_place_with_its_comments() -> None:
    text = "# head\nz: 1  # keep\na:   # list\n- x: 1\n- x: 2\nq: 'str'\n"
    assert renamed_keys(text, _root_a_to_b) == "# head\nz: 1  # keep\nb:   # list\n- x: 1\n- x: 2\nq: 'str'\n"


def test_a_quoted_key_keeps_its_quotes() -> None:
    assert renamed_keys('"a": 1\nz: 2\n', _root_a_to_b) == '"b": 1\nz: 2\n'
    assert renamed_keys("'a': 1\n", _root_a_to_b) == "'b': 1\n"


def test_a_nested_key_is_respelled_by_its_path() -> None:
    def item_x_to_y(path: tuple[Any, ...], key: str) -> str | None:
        return "y" if len(path) == 2 and path[0] == "items" and key == "x" else None

    text = "items:\n  - x: 1\n    w: {x: 3}\n  - x: 2\n"
    assert renamed_keys(text, item_x_to_y) == "items:\n  - y: 1\n    w: {x: 3}\n  - y: 2\n"


def test_a_key_whose_new_spelling_is_taken_stays() -> None:
    assert renamed_keys("a: 1\nb: 2\n", _root_a_to_b) == "a: 1\nb: 2\n"


def test_json_keeps_its_indent_and_order() -> None:
    text = json.dumps({"z": 1, "a": [1, 2], "q": "s"}, indent=2) + "\n"
    assert renamed_keys(text, _root_a_to_b) == json.dumps({"z": 1, "b": [1, 2], "q": "s"}, indent=2) + "\n"
