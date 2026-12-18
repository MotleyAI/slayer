"""The Ossie validity check composed of its per-dataset, per-relationship, per-metric and name pieces reports the
same errors, in the same order, as the whole-document check it replaces."""

from __future__ import annotations

import json

from typing import Any

import pytest

from slayer.core.semantic_model import OSSIE_VERSION, ossie_validity_errors
from slayer.storage.document_mapping import validity_errors
from tests._validity_corpus import GOLDEN, cases

_FIELDS = [{"name": "f", "expression": {"nonportable_dialects": [{"dialect": "ANSI_SQL", "expression": "f"}]}}]


def _doc(dataset: dict[Any, Any]) -> dict[str, Any]:
    return {"version": OSSIE_VERSION, "name": "m", "datasets": [dataset]}


def test_the_composed_check_reports_the_recorded_errors_in_order() -> None:
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    got = {name: ossie_validity_errors(doc) for name, doc in cases()}
    assert set(got) == set(golden)
    assert {n: e for n, e in got.items() if e != golden[n]} == {}


def test_a_repeated_check_reports_the_same_errors() -> None:
    for name, doc in cases():
        assert ossie_validity_errors(doc) == ossie_validity_errors(json.loads(json.dumps(doc))), name


@pytest.mark.parametrize("check", [ossie_validity_errors, validity_errors])
def test_a_key_that_is_not_a_string_is_reported_not_raised(check: Any) -> None:
    errors = check(_doc({"name": "d", "source": "t", 1: "x"}))  # a YAML file may hold one
    assert any("Keys should be strings" in e for e in errors), errors


@pytest.mark.parametrize("check", [ossie_validity_errors, validity_errors])
def test_a_tuple_is_not_validated_as_its_list_twin(check: Any) -> None:
    assert not check(_doc({"name": "d", "source": "t", "fields": _FIELDS}))
    errors = check(_doc({"name": "d", "source": "t", "fields": tuple(_FIELDS)}))
    assert any("valid list" in e for e in errors), errors
