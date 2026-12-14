"""Each built-in aggregation has one description, so a new built-in cannot ship without one."""

from slayer.core.enums import BUILTIN_AGGREGATION_DESCRIPTIONS, BUILTIN_AGGREGATIONS


def test_every_builtin_aggregation_is_described() -> None:
    assert set(BUILTIN_AGGREGATION_DESCRIPTIONS) == set(BUILTIN_AGGREGATIONS)


def test_descriptions_are_one_sentence() -> None:
    for name, text in BUILTIN_AGGREGATION_DESCRIPTIONS.items():
        assert text.endswith("."), name
        assert "\n" not in text, name
