"""The Ossie validity check composed of its per-dataset, per-relationship, per-metric and name pieces reports the
same errors, in the same order, as the whole-document check it replaces."""

from __future__ import annotations

import json

from slayer.core.semantic_model import ossie_validity_errors
from tests._validity_corpus import GOLDEN, cases


def test_the_composed_check_reports_the_recorded_errors_in_order() -> None:
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    got = {name: ossie_validity_errors(doc) for name, doc in cases()}
    assert set(got) == set(golden)
    assert {n: e for n, e in got.items() if e != golden[n]} == {}


def test_a_repeated_check_reports_the_same_errors() -> None:
    for name, doc in cases():
        assert ossie_validity_errors(doc) == ossie_validity_errors(json.loads(json.dumps(doc))), name
