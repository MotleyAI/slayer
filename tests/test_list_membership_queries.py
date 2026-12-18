"""``x in y`` / ``x not in y`` / ``x = ANY(y)`` executed on ``contractors``: list-only ``contains``.

Spec: queries/list-functions › List-membership spellings take only lists; queries/expression-grammar › An
unparenthesised IN right-hand side tests list membership.
"""

from __future__ import annotations

import re
from typing import Any

import pytest

import slayer.lang
from slayer.core.enums import DataType
from slayer.core.errors import ListTypeError, OssieQueryError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import convert
from tests._dev2120_fixtures import contractors_engine
from tests._dev2137_fixtures import all_datasets, contractors_dataset, list_engine, metric, num, query
from tests._dev2217_fixtures import STRICT

MEMBERSHIP = {"Ann": True, "Bob": False, "Cid": False, "Dee": None, "Eve": True}


@pytest.fixture(scope="module")
async def engine():
    async with list_engine() as e:
        yield e


async def _values(engine: SlayerQueryEngine, expr: str) -> dict[str, Any]:
    resp = await engine.execute(query(dimensions=["contractors.name", {"field": expr, "alias": "v"}]))
    return {r["contractors.name"]: None if r["v"] is None else bool(r["v"]) for r in resp.data}


async def _names(engine: SlayerQueryEngine, filter_: str, **body: Any) -> set[str]:
    resp = await engine.execute(query(dimensions=["contractors.name"], filters=[filter_], **body))
    return {r["contractors.name"] for r in resp.data}


async def _ids(engine: SlayerQueryEngine, filter_: str) -> set[int]:
    resp = await engine.execute({"population": "contractors", "dimensions": ["contractors.id"], "filter": [filter_]})
    return {int(r["contractors.id"]) for r in resp.data}


async def _count(engine: SlayerQueryEngine, filter_: str) -> float | None:
    resp = await engine.execute(query(metrics=[metric("count(contractors.*)", "n")], filters=[filter_]))
    return num(resp.data[0]["n"])


class TestMembership:
    @pytest.mark.parametrize("expr", ["'go' IN contractors.skills", "'go' in contractors.skills",
                                      "'go' = ANY(contractors.skills)"])
    async def test_values(self, engine, expr: str) -> None:
        assert await _values(engine, expr) == MEMBERSHIP

    async def test_not_in_values(self, engine) -> None:
        assert await _values(engine, "'go' NOT IN contractors.skills") == await _values(
            engine, "NOT contains(contractors.skills, 'go')")

    @pytest.mark.parametrize(("spelled", "contains"), [
        ("'go' IN contractors.skills", "contains(contractors.skills, 'go')"),
        ("'go' NOT IN contractors.skills", "NOT contains(contractors.skills, 'go')"),
        ("'go' = ANY(contractors.skills)", "contains(contractors.skills, 'go')"),
        ("'go' IN contractors.skills AND contractors.team = 'A'", "contains(contractors.skills, 'go') AND contractors.team = 'A'"),
    ])
    async def test_filters_equal_contains(self, engine, spelled: str, contains: str) -> None:
        assert await _names(engine, spelled) == await _names(engine, contains)

    async def test_absence_count(self, engine) -> None:
        assert await _count(engine, "'go' NOT IN contractors.skills") == 2
        assert await _names(engine, "'go' NOT IN contractors.skills") == {"Bob", "Cid"}

    async def test_not_in_an_empty_collected_list(self, engine) -> None:
        """Contractor 4 has no assignments: its collected list is empty, so it holds no 1."""
        collected = "collect(assignments.id, partition_by=contractors.id)"
        spelled = await _ids(engine, f"1 not in {collected}")
        assert spelled == await _ids(engine, f"not contains({collected}, 1)")
        assert spelled == {2, 3, 4, 5}

    async def test_numeric_list_coerces_like_contains(self, engine) -> None:
        assert await _names(engine, "'5' IN contractors.scores") == await _names(engine, "contains(contractors.scores, '5')")


class TestValueListsUnchanged:
    @pytest.mark.parametrize(("value_list", "spelled_out"), [
        ("contractors.team IN ('A', 'B')", "contractors.team = 'A' OR contractors.team = 'B'"),
        ("contractors.skills IN (['go'], ['sql', 'go'])", "contractors.skills = ['go'] OR contractors.skills = ['sql', 'go']"),
    ])
    async def test_literal_lists(self, engine, value_list: str, spelled_out: str) -> None:
        assert await _names(engine, value_list) == await _names(engine, spelled_out)

    async def test_placeholder_list(self, engine) -> None:
        got = await _names(engine, "contractors.team IN ({teams})", variables={"teams": ["A"]})
        assert got == {"Ann", "Bob"}


def _assert_list_refusal(error: ListTypeError, *, spelling: str, operand: str) -> None:
    msg = str(error)
    assert re.search(spelling, msg, re.IGNORECASE), msg
    assert "contains(" in msg, msg
    assert re.search(r"\bin \(\s*'", msg, re.IGNORECASE), msg
    assert operand in msg, msg


class TestNonListRefused:
    @pytest.mark.parametrize(("filter_", "spelling", "operand"), [
        ("'A' IN contractors.team", r"\bin\b", "team"),
        ("'A' NOT IN contractors.team", r"\bnot in\b|\bin\b", "team"),
        ("'A' = ANY(contractors.team)", r"=\s*any", "team"),
        ("1 IN contractors.id", r"\bin\b", "id"),
        ("'go' IN NULL", r"\bin\b", "NULL"),
    ])
    async def test_filter(self, engine, filter_: str, spelling: str, operand: str) -> None:
        with pytest.raises(ListTypeError) as info:
            await _names(engine, filter_)
        _assert_list_refusal(info.value, spelling=spelling, operand=operand)

    async def test_not_in_is_named_as_written(self, engine) -> None:
        with pytest.raises(ListTypeError) as info:
            await _names(engine, "'A' NOT IN contractors.team")
        assert "'A' NOT IN contractors.team" in str(info.value), info.value

    async def test_dimension(self, engine) -> None:
        with pytest.raises(ListTypeError) as info:
            await _values(engine, "'A' IN contractors.team")
        _assert_list_refusal(info.value, spelling=r"\bin\b", operand="team")

    async def test_substring_contains_unchanged(self, engine) -> None:
        assert await _names(engine, "contains(contractors.team, 'A')") == {"Ann", "Bob"}


async def test_sqlite_refuses_like_contains() -> None:
    async with contractors_engine("sqlite") as e:
        with pytest.raises(ListTypeError) as spelled:
            await _names(e, "'go' IN contractors.skills")
        with pytest.raises(ListTypeError) as plain:
            await _names(e, "contains(contractors.skills, 'go')")
    assert str(spelled.value) == str(plain.value)


class TestStrictConformance:
    async def test_in_is_refused(self, engine) -> None:
        body = {"dimensions": ["contractors.name"], "filters": ["'go' IN contractors.skills"]}
        with pytest.raises(OssieQueryError) as info:
            await engine.execute(body, conformance=STRICT)
        assert info.value.code == "E_INVALID_QUERY", info.value
        assert "IN <list>" in str(info.value), info.value

    async def test_control_is_admitted(self, engine) -> None:
        body = {"dimensions": ["contractors.name"], "filters": ["contractors.team = 'A'"]}
        resp = await engine.execute(body, conformance=STRICT)
        assert {r[resp.columns[0]] for r in resp.data} == {"Ann", "Bob"}


def _with_field(name: str, expression: str) -> list[SlayerDataset]:
    base = contractors_dataset()
    field = DatasetField(name=name, datatype=DataType.BOOLEAN, expression=expression)
    contractors = base.model_copy(update={"fields": [*base.fields, field]})
    return [contractors, *(d for d in all_datasets() if d.name != "contractors")]


class TestStoredDefinitions:
    @pytest.mark.parametrize("population", ["contractors", "assignments"])
    async def test_derived_field_means_contains(self, population: str) -> None:
        dims = ["assignments.id"] if population == "assignments" else ["contractors.id"]
        body = {"population": population, "dimensions": [*dims, "contractors.knows_go"]}
        async with list_engine(datasets=_with_field("knows_go", "'go' in skills")) as e:
            spelled = (await e.execute(body)).data
        async with list_engine(datasets=_with_field("knows_go", "contains(skills, 'go')")) as e:
            plain = (await e.execute(body)).data
        assert spelled == plain
        assert spelled

    async def test_derived_field_over_text_is_refused(self) -> None:
        async with list_engine() as e:
            bad = _with_field("on_a", "'A' = ANY(team)")[0]

            async def save_and_read() -> None:
                """Refused at save where list typing runs then, else when a query reads it."""
                await e.save_dataset(bad)
                await e.execute({"population": "contractors", "dimensions": ["contractors.id", "contractors.on_a"]})

            with pytest.raises(ListTypeError) as info:
                await save_and_read()
        _assert_list_refusal(info.value, spelling=r"=\s*any", operand="team")


class TestSlayerSql:
    @pytest.mark.parametrize(("where", "names", "printed"), [
        ("'go' IN contractors.skills", {"Ann", "Eve"}, r"'go' in contractors\.skills"),
        ("'go' NOT IN contractors.skills", {"Bob", "Cid"}, r"not 'go' in contractors\.skills"),
    ])
    async def test_runs_prints_and_reruns(self, engine, where: str, names: set[str], printed: str) -> None:
        statement = f"SELECT contractors.name FROM contractors WHERE {where}"
        first = await engine.execute_slayer_sql(statement)
        assert {r["name"] for r in first.data} == names
        conversion = await convert(engine, statement, conformance="slayer", data_source=None)
        assert len(conversion.queries) == 1
        text = slayer.lang.to_slayer_sql(conversion.queries[0])
        assert re.search(printed, text, re.IGNORECASE), text
        assert "contains(" not in text, text
        again = await engine.execute_slayer_sql(text)
        assert again.data == first.data
