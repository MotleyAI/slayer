"""Spec: lang/measures › An ordinary aggregate over rows a join may have repeated is warned (native_names changes no
value)."""

from __future__ import annotations

from typing import Any

from slayer.engine.query_engine import SlayerQueryEngine
from tests._repeated_rows import SELF_JOIN_ON, warning_text
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, run, scott_fixtures
from tests._slayer_sql_surfaces import deprecations

backend, scott = scott_fixtures()

SETTING = "native_names"
BY_JOB = (f"SELECT e.job, sum(m.sal) AS n FROM scott_model.emp e JOIN scott_model.emp m ON {SELF_JOIN_ON} "
          "GROUP BY 1 ORDER BY 1")


def _of_the_setting(warnings: Any) -> list[Any]:
    return [w for w in deprecations(warnings) if SETTING in warning_text(w)]


@MODULE_LOOP
async def test_native_names_changes_no_value(scott: SlayerQueryEngine, backend: str) -> None:
    rows = [("ANALYST", 5950), ("CLERK", 11300), ("MANAGER", 15000), ("SALESMAN", 11400)]
    plain = await run(scott, BY_JOB)
    flagged = await run(scott, f"{BY_JOB} WITH ({SETTING} = TRUE)")
    assert_rows(plain, rows, backend=backend)
    assert_rows(flagged, rows, backend=backend)
    assert _of_the_setting(plain.warnings) == []
    assert len(_of_the_setting(flagged.warnings)) == 1, [warning_text(w) for w in flagged.warnings]
